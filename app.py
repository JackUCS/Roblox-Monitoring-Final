import discord
from discord.ext import commands, tasks
import aiohttp
import asyncio
import os
import re
import mysql.connector
import datetime
import logging

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger('StealthMonitor')

try:
    TOKEN = os.environ["TOKEN"]
    GLOBAL_WEBHOOK = os.environ.get("WEBHOOK_URL")
    MYSQL_HOST = os.environ["MYSQLHOST"]
    MYSQL_USER = os.environ["MYSQLUSER"]
    MYSQL_PASS = os.environ["MYSQLPASSWORD"]
    MYSQL_DB = os.environ["MYSQLDATABASE"]
    MYSQL_PORT = int(os.environ.get("MYSQLPORT", 3306))
    logger.info("Environment variables loaded successfully.")
except KeyError as e:
    logger.critical(f"System boot failed: Missing Environment Variable {e}")
    exit(1)

DB_CONFIG = {
    "host": MYSQL_HOST,
    "user": MYSQL_USER,
    "password": MYSQL_PASS,
    "database": MYSQL_DB,
    "port": MYSQL_PORT
}

MONITORED_GUILD_IDS = [
    1498087352159961133,
    1487047638498152520,
    1392247947776753739,
    1351428961787314248,
    1297681379596701706,
    1204246156444442624,
    816829062840320000,
    415246288779608064
]

MONITORED_CHANNEL_IDS = [442709710408515605]

item_cache = {}
user_roblox_cache = {}

DEMAND_LABELS = {-1: "No Demand", 0: "None", 1: "Low", 2: "Normal", 3: "High", 4: "Amazing", 5: "Incredible"}
DEMAND_EMOJIS = {-1: "❓", 0: "⬛", 1: "🔴", 2: "🟡", 3: "🟢", 4: "🔵", 5: "💎"}

def db_get_profile(discord_id: int):
    try:
        conn = mysql.connector.connect(**DB_CONFIG)
        cur = conn.cursor(dictionary=True)
        cur.execute("SELECT roblox_id, username, confidence FROM roblox_profiles WHERE discord_id = %s", (discord_id,))
        row = cur.fetchone()
        cur.close()
        conn.close()
        if row:
            return {"roblox_id": row["roblox_id"], "username": row["username"], "confidence": row["confidence"]}
    except Exception as e:
        logger.warning(f"DB profile fetch error: {e}")
    return None

async def update_item_cache():
    global item_cache
    logger.info("Initializing item cache refresh...")
    try:
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            "Accept": "application/json"
        }
        async with aiohttp.ClientSession(headers=headers) as session:
            async with session.get("https://www.rolimons.com/itemapi/itemdetails") as resp:
                if resp.status == 200:
                    data = await resp.json(content_type=None)
                    raw_items = data.get("items", {})
                    new_cache = {}
                    for iid, details in raw_items.items():
                        name_lower = details[0].lower().strip()
                        acronym = str(details[1]).lower().strip() if details[1] and str(details[1]) != "-1" else None
                        demand_val = details[5] if len(details) > 5 else -1
                        new_cache[name_lower] = (iid, details[0], demand_val)
                        if acronym:
                            new_cache[acronym] = (iid, details[0], demand_val)
                    item_cache = new_cache
                    logger.info(f"Successfully synced {len(item_cache)} item keywords.")
                else:
                    logger.error(f"Rolimons API returned status: {resp.status}")
    except Exception as e:
        logger.error(f"Failed to refresh item cache: {e}")

class StealthBot(commands.Bot):
    def __init__(self):
        super().__init__(command_prefix=".", self_bot=True, chunk_guilds_at_startup=False)

    async def setup_hook(self):
        logger.info("Setting up background loops and initial cache...")
        await update_item_cache()
        self.cache_loop.start()  # REMOVED: self.post_ad_task.start()

    @tasks.loop(hours=1)
    async def cache_loop(self):
        await update_item_cache()

    # REMOVED: Entire post_ad_task method

    async def on_message(self, message):
        if message.author.id == self.user.id:
            if message.content == ".stats":
                stats = f"📊 **Bot Stats**\n• Cached profiles: {len(user_roblox_cache)}\n• Item cache entries: {len(item_cache)}\n• Passive Roblox scraping: disabled"
                await message.channel.send(stats)
            return

        if not message.guild:
            return

        should_monitor = False
        if message.guild.id in MONITORED_GUILD_IDS:
            should_monitor = True
        elif message.channel.id in MONITORED_CHANNEL_IDS:
            should_monitor = True

        if should_monitor:
            try:
                connection = mysql.connector.connect(**DB_CONFIG)
                cursor = connection.cursor(dictionary=True)
                cursor.execute("SELECT keyword, user_id, webhook_url FROM monitoring")
                monitor_rows = cursor.fetchall()
                cursor.close()
                connection.close()

                content_lower = message.content.lower()
                for row in monitor_rows:
                    keyword = row['keyword']
                    if keyword.lower() in content_lower:
                        webhook_to_use = row['webhook_url'] if (row['webhook_url'] and "discord.com" in row['webhook_url']) else GLOBAL_WEBHOOK
                        if webhook_to_use:
                            await self.dispatch_relay(message, keyword, row['user_id'], webhook_to_use)
            except Exception as e:
                logger.error(f"Database/Relay logic failure: {e}")

    async def dispatch_relay(self, message, kw, owner_id, hook_url):
        kw_lower = kw.lower()
        item_match = item_cache.get(kw_lower)
        if not item_match:
            item_match = next((v for k, v in item_cache.items() if kw_lower in k or k in kw_lower), (None, "Unknown Item", -1))

        user_data = user_roblox_cache.get(message.author.id)

        if not user_data:
            db_profile = db_get_profile(message.author.id)
            if db_profile:
                user_data = db_profile
                user_roblox_cache[message.author.id] = db_profile

        if user_data and user_data["roblox_id"]:
            profile_str = f" | 👤 **[{user_data['username']}](https://www.rolimons.com/player/{user_data['roblox_id']})**"
        else:
            profile_str = " | 👤 Unknown"

        item_img = None
        if item_match[0]:
            try:
                thumb_api = f"https://thumbnails.roblox.com/v1/assets?assetIds={item_match[0]}&size=420x420&format=Png&isCircular=false"
                async with aiohttp.ClientSession() as s:
                    async with s.get(thumb_api) as r:
                        if r.status == 200:
                            img_json = await r.json()
                            if img_json.get("data"):
                                item_img = img_json["data"][0].get("imageUrl")
            except:
                pass

        roli_item_url = f"https://www.rolimons.com/item/{item_match[0]}" if item_match[0] else None

        embed_payload = {
            "content": f"<@{owner_id}>",
            "embeds": [{
                "title": f"🚨 Keyword Match: `{kw}`",
                "description": f"**Detected Item:** {item_match[1]}\n\n{message.content}",
                "color": 0x2b2d31,
                "image": {"url": item_img} if item_img else {},
                "author": {
                    "name": f"Sender: {message.author}",
                    "icon_url": str(message.author.avatar.url) if message.author.avatar else None
                },
                "fields": [
                    {"name": "🔗 Links", "value": f"**[Jump to Message]({message.jump_url})**" + (f" | 📈 **[Rolimons]({roli_item_url})**" if roli_item_url else "") + profile_str, "inline": False},
                    {"name": "📊 Demand", "value": f"{DEMAND_EMOJIS.get(item_match[2], '❓')} {DEMAND_LABELS.get(item_match[2], 'Unknown')}", "inline": True},
                    {"name": "🏰 Server", "value": f"`{message.guild.name}`", "inline": True},
                    {"name": "💬 Channel", "value": f"#{message.channel.name}", "inline": True}
                ],
                "footer": {"text": f"Scanned at {datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"}
            }]
        }

        async with aiohttp.ClientSession() as session:
            async with session.post(hook_url, json=embed_payload) as response:
                if response.status not in [200, 204]:
                    logger.warning(f"Webhook delivery failed with status {response.status}")

if __name__ == "__main__":
    bot_instance = StealthBot()
    bot_instance.run(TOKEN)