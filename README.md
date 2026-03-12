import os
import sqlite3
import logging
from datetime import datetime
from decimal import Decimal
from typing import Optional, Tuple
import asyncio
import aiohttp

from telegram import Update
from telegram.ext import (
    Application,
    CommandHandler,
    ConversationHandler,
    MessageHandler,
    ContextTypes,
    filters,
)
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    level=logging.INFO,
)
logger = logging.getLogger(__name__)

TELEGRAM_TOKEN = os.getenv("TELEGRAM_TOKEN")
DATABASE_PATH = os.getenv("DATABASE_PATH", "polymarket.db")
POLYMARKET_API = "https://clob.polymarket.com"

# Conversation states
ADDING_WALLET = 1
CONFIRMING_WALLET = 2


class PolymarketAPI:
    def __init__(self):
        self.base_url = POLYMARKET_API
        self.session = None

    async def get_session(self):
        if self.session is None:
            self.session = aiohttp.ClientSession()
        return self.session

    async def close(self):
        if self.session:
            await self.session.close()

    async def get_user_trades(self, wallet_address: str) -> list:
        """Fetch all trades for a wallet from Polymarket API"""
        try:
            session = await self.get_session()
            url = f"{self.base_url}/user/{wallet_address}/trades"
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                if resp.status == 200:
                    return await resp.json()
                return []
        except Exception as e:
            logger.error(f"Error fetching trades for {wallet_address}: {e}")
            return []

    async def get_market_info(self, market_id: str) -> dict:
        """Fetch market information"""
        try:
            session = await self.get_session()
            url = f"{self.base_url}/markets/{market_id}"
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                if resp.status == 200:
                    return await resp.json()
                return {}
        except Exception as e:
            logger.error(f"Error fetching market {market_id}: {e}")
            return {}


class DatabaseManager:
    def __init__(self, db_path: str = DATABASE_PATH):
        self.db_path = db_path
        self.init_db()

    def init_db(self):
        """Initialize database if not exists"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()

        cursor.execute(
            """
            CREATE TABLE IF NOT EXISTS wallets (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER NOT NULL,
                wallet_address TEXT NOT NULL UNIQUE,
                added_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """
        )

        cursor.execute(
            """
            CREATE TABLE IF NOT EXISTS trades (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                wallet_address TEXT NOT NULL,
                market_id TEXT NOT NULL,
                token_id TEXT,
                outcome_id TEXT,
                spent REAL NOT NULL,
                received REAL NOT NULL,
                trade_type TEXT,
                timestamp TIMESTAMP,
                FOREIGN KEY (wallet_address) REFERENCES wallets(wallet_address)
            )
        """
        )

        cursor.execute(
            """
            CREATE TABLE IF NOT EXISTS metrics (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                wallet_address TEXT NOT NULL,
                win_rate REAL DEFAULT 0,
                roi REAL DEFAULT 0,
                total_trades INTEGER DEFAULT 0,
                winning_trades INTEGER DEFAULT 0,
                total_invested REAL DEFAULT 0,
                total_returned REAL DEFAULT 0,
                calculated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (wallet_address) REFERENCES wallets(wallet_address)
            )
        """
        )

        conn.commit()
        conn.close()

    def add_wallet(self, user_id: int, wallet_address: str) -> Tuple[bool, str]:
        """Add a wallet for tracking"""
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            cursor.execute(
                "INSERT INTO wallets (user_id, wallet_address) VALUES (?, ?)",
                (user_id, wallet_address.lower()),
            )
            conn.commit()
            conn.close()
            return True, f"Wallet {wallet_address[:6]}... added successfully!"
        except sqlite3.IntegrityError:
            return False, "This wallet is already being tracked."
        except Exception as e:
            logger.error(f"Error adding wallet: {e}")
            return False, f"Error: {str(e)}"

    def get_user_wallets(self, user_id: int) -> list:
        """Get all wallets for a user"""
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            cursor.execute(
                "SELECT id, wallet_address, added_at FROM wallets WHERE user_id = ? ORDER BY added_at DESC",
                (user_id,),
            )
            wallets = cursor.fetchall()
            conn.close()
            return wallets
        except Exception as e:
            logger.error(f"Error fetching wallets: {e}")
            return []

    def remove_wallet(self, user_id: int, wallet_address: str) -> Tuple[bool, str]:
        """Remove a wallet from tracking"""
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            cursor.execute(
                "DELETE FROM wallets WHERE user_id = ? AND wallet_address = ?",
                (user_id, wallet_address.lower()),
            )
            if cursor.rowcount == 0:
                conn.close()
                return False, "Wallet not found."
            conn.commit()
            conn.close()
            return True, f"Wallet {wallet_address[:6]}... removed successfully!"
        except Exception as e:
            logger.error(f"Error removing wallet: {e}")
            return False, f"Error: {str(e)}"

    def save_trades(self, wallet_address: str, trades: list) -> int:
        """Save trades to database"""
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()

            for trade in trades:
                cursor.execute(
                    """
                    INSERT OR IGNORE INTO trades 
                    (wallet_address, market_id, token_id, outcome_id, spent, received, trade_type, timestamp)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                    (
                        wallet_address.lower(),
                        trade.get("market_id", ""),
                        trade.get("token_id", ""),
                        trade.get("outcome_id", ""),
                        float(trade.get("spent", 0)),
                        float(trade.get("received", 0)),
                        trade.get("trade_type", "unknown"),
                        trade.get("timestamp", datetime.utcnow().isoformat()),
                    ),
                )

            conn.commit()
            saved = cursor.rowcount
            conn.close()
            return saved
        except Exception as e:
            logger.error(f"Error saving trades: {e}")
            return 0

    def calculate_metrics(self, wallet_address: str) -> dict:
        """Calculate win rate and ROI for a wallet"""
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()

            cursor.execute(
                "SELECT SUM(spent), SUM(received), COUNT(*) FROM trades WHERE wallet_address = ?",
                (wallet_address.lower(),),
            )
            result = cursor.fetchone()

            if not result or result[0] is None:
                metrics = {
                    "total_invested": 0,
                    "total_returned": 0,
                    "total_trades": 0,
                    "winning_trades": 0,
                    "win_rate": 0,
                    "roi": 0,
                }
            else:
                total_invested = float(result[0])
                total_returned = float(result[1])
                total_trades = int(result[2])

                # Count winning trades (where received > spent)
                cursor.execute(
                    "SELECT COUNT(*) FROM trades WHERE wallet_address = ? AND received > spent",
                    (wallet_address.lower(),),
                )
                winning_trades = int(cursor.fetchone()[0])

                win_rate = (winning_trades / total_trades * 100) if total_trades > 0 else 0
                roi = (
                    ((total_returned - total_invested) / total_invested * 100)
                    if total_invested > 0
                    else 0
                )

                metrics = {
                    "total_invested": total_invested,
                    "total_returned": total_returned,
                    "total_trades": total_trades,
                    "winning_trades": winning_trades,
                    "win_rate": win_rate,
                    "roi": roi,
                }

                # Save metrics
                cursor.execute(
                    """
                    INSERT INTO metrics 
                    (wallet_address, win_rate, roi, total_trades, winning_trades, total_invested, total_returned)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                    (
                        wallet_address.lower(),
                        win_rate,
                        roi,
                        total_trades,
                        winning_trades,
                        total_invested,
                        total_returned,
                    ),
                )
                conn.commit()

            conn.close()
            return metrics
        except Exception as e:
            logger.error(f"Error calculating metrics: {e}")
            return {
                "total_invested": 0,
                "total_returned": 0,
                "total_trades": 0,
                "winning_trades": 0,
                "win_rate": 0,
                "roi": 0,
            }

    def get_wallet_stats(self, wallet_address: str) -> dict:
        """Get latest stats for a wallet"""
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            cursor.execute(
                """
                SELECT win_rate, roi, total_trades, winning_trades, total_invested, total_returned, calculated_at
                FROM metrics WHERE wallet_address = ? ORDER BY calculated_at DESC LIMIT 1
            """,
                (wallet_address.lower(),),
            )
            result = cursor.fetchone()
            conn.close()

            if result:
                return {
                    "win_rate": result[0],
                    "roi": result[1],
                    "total_trades": result[2],
                    "winning_trades": result[3],
                    "total_invested": result[4],
                    "total_returned": result[5],
                    "calculated_at": result[6],
                }
            return None
        except Exception as e:
            logger.error(f"Error fetching wallet stats: {e}")
            return None


class PolymarketBot:
    def __init__(self):
        self.db = DatabaseManager()
        self.api = PolymarketAPI()
        self.application = None

    async def start(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        """Start command"""
        welcome_message = """
🎯 **Polymarket Wallet Tracker**

Track your Polymarket trading performance with real-time stats.

**Commands:**
/add_wallet - Add a wallet to track
/list_wallets - View your tracked wallets
/wallet_stats - Get performance metrics
/remove_wallet - Stop tracking a wallet
/help - Show this message
        """
        await update.message.reply_text(welcome_message, parse_mode="Markdown")

    async def add_wallet_start(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> int:
        """Start wallet addition process"""
        await update.message.reply_text(
            "📝 Enter the wallet address you want to track (0x...):"
        )
        return ADDING_WALLET

    async def add_wallet_handler(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> int:
        """Handle wallet input"""
        wallet = update.message.text.strip()

        if not wallet.startswith("0x") or len(wallet) != 42:
            await update.message.reply_text(
                "❌ Invalid wallet address. Must start with 0x and be 42 characters long."
            )
            return ADDING_WALLET

        context.user_data["wallet"] = wallet
        await update.message.reply_text(
            f"⏳ Confirm adding wallet: `{wallet}`?\n\nType `yes` to confirm or `cancel` to stop.",
            parse_mode="Markdown",
        )
        return CONFIRMING_WALLET

    async def confirm_wallet(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> int:
        """Confirm wallet addition"""
        response = update.message.text.strip().lower()

        if response == "cancel":
            await update.message.reply_text("❌ Wallet addition cancelled.")
            return -1

        if response != "yes":
            await update.message.reply_text("Please type `yes` to confirm or `cancel`.",
                parse_mode="Markdown")
            return CONFIRMING_WALLET

        wallet = context.user_data.get("wallet")
        user_id = update.effective_user.id

        success, message = self.db.add_wallet(user_id, wallet)

        if success:
            await update.message.reply_text(f"✅ {message}")
            # Fetch initial trades
            await update.message.reply_text("🔄 Fetching wallet data...")
            trades = await self.api.get_user_trades(wallet)
            if trades:
                self.db.save_trades(wallet, trades)
                metrics = self.db.calculate_metrics(wallet)
                await update.message.reply_text(
                    f"📊 Initial data loaded. Win Rate: {metrics['win_rate']:.1f}% | ROI: {metrics['roi']:.1f}%"
                )
            else:
                await update.message.reply_text(
                    "ℹ️ No trades found yet for this wallet."
                )
        else:
            await update.message.reply_text(f"❌ {message}")

        return -1

    async def list_wallets(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        """List user's tracked wallets"""
        user_id = update.effective_user.id
        wallets = self.db.get_user_wallets(user_id)

        if not wallets:
            await update.message.reply_text("📭 No wallets tracked. Use /add_wallet to add one.")
            return

        message = "📋 **Your Tracked Wallets:**\n\n"
        for idx, (wallet_id, address, added_at) in enumerate(wallets, 1):
            stats = self.db.get_wallet_stats(address)
            if stats:
                message += f"{idx}. `{address[:6]}...{address[-4:]}`\n"
                message += f"   Win Rate: {stats['win_rate']:.1f}% | ROI: {stats['roi']:.1f}%\n"
                message += f"   Trades: {stats['total_trades']} | Added: {added_at[:10]}\n\n"
            else:
                message += f"{idx}. `{address[:6]}...{address[-4:]}`\n"
                message += f"   No data yet | Added: {added_at[:10]}\n\n"

        await update.message.reply_text(message, parse_mode="Markdown")

    async def wallet_stats(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        """Get detailed wallet statistics"""
        user_id = update.effective_user.id
        wallets = self.db.get_user_wallets(user_id)

        if not wallets:
            await update.message.reply_text("📭 No wallets tracked.")
            return

        message = "📈 **Wallet Performance Stats:**\n\n"

        for wallet_id, address, _ in wallets:
            # Refresh data
            await update.message.reply_text(f"🔄 Updating {address[:6]}...")
            trades = await self.api.get_user_trades(address)
            if trades:
                self.db.save_trades(address, trades)

            stats = self.db.get_wallet_stats(address)

            if stats:
                profit_loss = stats["total_returned"] - stats["total_invested"]
                color = "📈" if profit_loss >= 0 else "📉"

                message += f"**{color} {address[:6]}...{address[-4:]}**\n"
                message += f"├ Win Rate: `{stats['win_rate']:.1f}%` ({stats['winning_trades']}/{stats['total_trades']})\n"
                message += f"├ ROI: `{stats['roi']:.2f}%`\n"
                message += f"├ Invested: `${stats['total_invested']:.2f}`\n"
                message += f"├ Returned: `${stats['total_returned']:.2f}`\n"
                message += f"└ P/L: `${profit_loss:.2f}`\n\n"
            else:
                message += f"**{address[:6]}...{address[-4:]}**\n└ No stats available yet\n\n"

        await update.message.reply_text(message, parse_mode="Markdown")

    async def remove_wallet_start(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        """Start wallet removal"""
        user_id = update.effective_user.id
        wallets = self.db.get_user_wallets(user_id)

        if not wallets:
            await update.message.reply_text("📭 No wallets to remove.")
            return

        message = "Which wallet to remove?\n\n"
        for idx, (_, address, _) in enumerate(wallets, 1):
            message += f"{idx}. {address[:6]}...{address[-4:]}\n"
        message += "\nReply with the wallet address:"

        await update.message.reply_text(message)
        context.user_data["removing_wallet"] = True

    async def help_command(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        """Help command"""
        await self.start(update, context)

    async def setup(self) -> None:
        """Setup the bot"""
        self.application = Application.builder().token(TELEGRAM_TOKEN).build()

        # Add handlers
        self.application.add_handler(CommandHandler("start", self.start))
        self.application.add_handler(CommandHandler("help", self.help_command))
        self.application.add_handler(CommandHandler("list_wallets", self.list_wallets))
        self.application.add_handler(CommandHandler("wallet_stats", self.wallet_stats))
        self.application.add_handler(CommandHandler("remove_wallet", self.remove_wallet_start))

        # Add wallet conversation handler
        conv_handler = ConversationHandler(
            entry_points=[CommandHandler("add_wallet", self.add_wallet_start)],
            states={
                ADDING_WALLET: [
                    MessageHandler(filters.TEXT & ~filters.COMMAND, self.add_wallet_handler)
                ],
                CONFIRMING_WALLET: [
                    MessageHandler(filters.TEXT & ~filters.COMMAND, self.confirm_wallet)
                ],
            },
            fallbacks=[CommandHandler("cancel", self.start)],
        )
        self.application.add_handler(conv_handler)

        # Message handler for wallet removal
        self.application.add_handler(
            MessageHandler(
                filters.TEXT & ~filters.COMMAND,
                self.handle_wallet_removal,
            )
        )

    async def handle_wallet_removal(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        """Handle wallet removal response"""
        if not context.user_data.get("removing_wallet"):
            return

        user_id = update.effective_user.id
        wallet_input = update.message.text.strip()

        # Check if it's a valid wallet format
        if wallet_input.startswith("0x") and len(wallet_input) == 42:
            success, message = self.db.remove_wallet(user_id, wallet_input)
            await update.message.reply_text(f"{'✅' if success else '❌'} {message}")
        else:
            await update.message.reply_text(
                "❌ Invalid wallet address format. Please try again with /remove_wallet"
            )

        context.user_data["removing_wallet"] = False

    async def run(self) -> None:
        """Run the bot"""
        await self.setup()
        await self.application.run_polling(allowed_updates=Update.ALL_TYPES)


async def main() -> None:
    """Main entry point"""
    bot = PolymarketBot()
    await bot.run()


if __name__ == "__main__":
    asyncio.run(main())# Polymarket-Telegram-Bot