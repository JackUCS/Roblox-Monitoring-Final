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

CONFIDENCE_THRESHOLD = 2
PROFILE_SCAN_CHANNEL_ID = 442709710408515605

item_cache = {}
user_roblox_cache = {}
history_scanned_users = set()
scrape_progress = {"current": 0, "total": 0, "found": 0, "running": False}

DEMAND_LABELS = {-1: "No Demand", 0: "None", 1: "Low", 2: "Normal", 3: "High", 4: "Amazing", 5: "Incredible"}
DEMAND_EMOJIS = {-1: "❓", 0: "⬛", 1: "🔴", 2: "🟡", 3: "🟢", 4: "🔵", 5: "💎"}

URL_PATTERNS = [
    (r'rolimons\.com/player/(\d+)', 3, True),
    (r'roblox\.com/users/(\d+)/profile', 3, True),
    (r'roblox\.com/users/(\d+)/trade', 3, True),
    (r'roblox\.com/users/(\d+)', 3, True),
]

TEXT_PATTERNS = [
    (r'\bsend\s+(?:trades?\s+)?(?:to|over)\s*:?\s*([a-zA-Z0-9_]{3,20})\b', 2, False),
    (r'\bsend\s+(?:me\s+)?(?:trades?\s+)?(?:to\s+)?@?\s*([a-zA-Z0-9_]{3,20})\b', 2, False),
    (r'\bdm\s+(?:me\s+)?(?:@|to\s+)?([a-zA-Z0-9_]{3,20})\b', 2, False),
    (r'\bdm\s+(?:offers?\s+)?(?:to\s+)?([a-zA-Z0-9_]{3,20})\b', 2, False),
    (r'\badd\s+(?:me\s+)?(?:on\s+roblox\s+)?(?:@|my\s+user\s+(?:is\s+)?)?([a-zA-Z0-9_]{3,20})\b', 2, False),
    (r'\bmy\s+(?:user|username|ign|acc(?:ount)?)\s+(?:is\s+)?:?\s*([a-zA-Z0-9_]{3,20})\b', 2, False),
    (r'\b(?:user|username|ign)\s+(?:is\s+)?:?\s*([a-zA-Z0-9_]{3,20})\b', 2, False),
    (r'\bsend\s+(?:here|there)\s*:?\s*([a-zA-Z0-9_]{3,20})\b', 1, False),
    (r'\btrading\s+(?:with\s+)?([a-zA-Z0-9_]{3,20})\b', 1, False),
    (r'\boffer(?:s|ing)?\s+to\s+([a-zA-Z0-9_]{3,20})\b', 1, False),
    (r'\bto\s*:\s*([a-zA-Z0-9_]{3,20})\b', 1, False),
]

USERNAME_BLACKLIST = {
    "me", "with", "him", "her", "now", "them", "to", "for", "the", "and", "but",
    "into", "trades", "offers", "send", "dm", "trade", "link", "user", "ign",
    "item", "items", "robux", "value", "deal", "upgrades", "downgrades",
    "looking", "have", "want", "buying", "selling", "fast", "cheap", "negotiate",
    "here", "there", "over", "your", "their", "all", "any", "some", "this",
    "that", "what", "when", "where", "which", "from", "just", "how", "not",
    "new", "good", "bad", "my", "account", "acc", "username", "user",
    "offer", "offers", "offering", "trading", "dual", "spec", "fedora",
    "proofs", "check", "before", "xanwood", "gcwhp",
    "out", "miss", "these", "you", "stuff", "lounge", "getting", "his",
    "pls", "king", "dice", "roli", "meee", "theirs", "directly", "ibet",
    "jeez", "smalls", "img"
}

FALSE_POSITIVE_WORDS = [
    'out', 'miss', 'these', 'you', 'stuff', 'lounge', 'getting', 'his',
    'pls', 'king', 'dice', 'roli', 'meee', 'theirs', 'directly', 'ibet',
    'jeez', 'smalls', 'offer', 'offers', 'offering', 'trading', 'dual',
    'spec', 'fedora', 'check', 'before', 'img', 'xanwood', 'gcwhp'
]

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

def db_save_profile(discord_id: int, roblox_id: int, username: str, confidence: int):
    try:
        conn = mysql.connector.connect(**DB_CONFIG)
        cur = conn.cursor()
        cur.execute("""
            INSERT INTO roblox_profiles (discord_id, roblox_id, username, confidence)
            VALUES (%s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                roblox_id = IF(VALUES(confidence) >= confidence, VALUES(roblox_id), roblox_id),
                username = IF(VALUES(confidence) >= confidence, VALUES(username), username),
                confidence = GREATEST(confidence, VALUES(confidence)),
                updated_at = CURRENT_TIMESTAMP
        """, (discord_id, roblox_id, username, confidence))
        conn.commit()
        cur.close()
        conn.close()
    except Exception as e:
        logger.warning(f"DB profile save error: {e}")

def ensure_profile_table():
    try:
        conn = mysql.connector.connect(**DB_CONFIG)
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS roblox_profiles (
                discord_id BIGINT PRIMARY KEY,
                roblox_id BIGINT,
                username VARCHAR(50),
                confidence INT DEFAULT 0,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
            )
        """)
        conn.commit()
        cur.close()
        conn.close()
        logger.info("roblox_profiles table ready.")
    except Exception as e:
        logger.error(f"Failed to ensure profile table: {e}")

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

async def lookup_roblox_username(username: str):
    if username.lower() in USERNAME_BLACKLIST or len(username) < 3:
        return None
    if not re.match(r'^[a-zA-Z][a-zA-Z0-9_]{2,19}$', username):
        return None
    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(
                "https://users.roblox.com/v1/usernames/users",
                json={"usernames": [username], "excludeBannedUsers": False}
            ) as resp:
                if resp.status == 200:
                    json_data = await resp.json()
                    if json_data.get("data") and len(json_data["data"]) > 0:
                        u = json_data["data"][0]
                        return {"roblox_id": u["id"], "username": u["name"]}
    except Exception as e:
        logger.warning(f"Error looking up username '{username}': {e}")
    return None

async def lookup_roblox_id(rid: int):
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"https://users.roblox.com/v1/users/{rid}") as resp:
                if resp.status == 200:
                    data = await resp.json()
                    return {"roblox_id": data["id"], "username": data["name"]}
    except Exception as e:
        logger.warning(f"Error looking up Roblox ID {rid}: {e}")
    return None

async def extract_trading_usernames(content: str):
    if 'roblox.com/users/' in content.lower() or 'rolimons.com/player/' in content.lower():
        return []
    content_low = content.lower()
    found_usernames = []
    for pattern, weight, is_id in TEXT_PATTERNS:
        matches = re.finditer(pattern, content_low)
        for match in matches:
            username = match.group(1).strip()
            username_lower = username.lower()
            if username_lower in USERNAME_BLACKLIST:
                continue
            if username_lower in item_cache:
                continue
            if username.islower() and username.isalpha() and len(username) <= 6:
                continue
            if re.match(r'^[a-zA-Z][a-zA-Z0-9_]{2,19}$', username):
                found_usernames.append((username, weight))
    return found_usernames

async def scan_message_for_roblox(did: int, content: str):
    current = user_roblox_cache.get(did)
    if not current:
        db_profile = db_get_profile(did)
        current = db_profile if db_profile else {"roblox_id": None, "username": None, "confidence": 0}

    content_low = content.lower()

    for pattern, weight, is_id in URL_PATTERNS:
        match = re.search(pattern, content_low)
        if not match:
            continue
        captured = match.group(1).strip()
        if not captured:
            continue
        info = await lookup_roblox_id(int(captured))
        if info:
            current = {"roblox_id": info["roblox_id"], "username": info["username"], "confidence": weight}
            user_roblox_cache[did] = current
            db_save_profile(did, info["roblox_id"], info["username"], weight)
            logger.info(f"URL match: {info['username']} (ID: {info['roblox_id']}) for Discord {did}")
            return current

    potential_usernames = await extract_trading_usernames(content)
    for username, weight in potential_usernames:
        info = await lookup_roblox_username(username)
        if info:
            if current["roblox_id"] == info["roblox_id"]:
                current["confidence"] += weight
            elif current["confidence"] < weight:
                current = {"roblox_id": info["roblox_id"], "username": info["username"], "confidence": weight}
            logger.info(f"Text match: {info['username']} (Confidence: {current['confidence']}) for Discord {did}")
            user_roblox_cache[did] = current
            if current["confidence"] >= CONFIDENCE_THRESHOLD:
                db_save_profile(did, current["roblox_id"], current["username"], current["confidence"])
            return current if current["confidence"] >= CONFIDENCE_THRESHOLD else None

    user_roblox_cache[did] = current
    return current if current.get("confidence", 0) >= CONFIDENCE_THRESHOLD else None

class StealthBot(commands.Bot):
    def __init__(self):
        super().__init__(command_prefix=".", self_bot=True, chunk_guilds_at_startup=False)

    async def setup_hook(self):
        logger.info("Setting up background loops and initial cache...")
        ensure_profile_table()
        await update_item_cache()
        self.cache_loop.start()  # REMOVED: self.post_ad_task.start()

    @tasks.loop(hours=1)
    async def cache_loop(self):
        await update_item_cache()

    # REMOVED: Entire post_ad_task method

    async def scrape_trading_phrases(self, limit=1000000):
        global scrape_progress
        channel = self.get_channel(PROFILE_SCAN_CHANNEL_ID)
        if not channel:
            logger.error("Scrape Error: Target channel not found.")
            return
        scrape_progress = {"current": 0, "total": limit, "found": 0, "running": True}
        logger.info(f"Starting Trading Phrase Scrape (Target: {limit} messages).")
        processed_count = 0
        usernames_found = 0
        retry_count = 0
        max_retries = 10
        while processed_count < limit and retry_count < max_retries:
            try:
                async for msg in channel.history(limit=limit):
                    try:
                        processed_count += 1
                        scrape_progress["current"] = processed_count
                        scrape_progress["found"] = usernames_found
                        if processed_count % 500 == 0:
                            logger.info(f"Scrape Progress: {processed_count}/{limit} (Found {usernames_found})")
                            await asyncio.sleep(10)
                        content_low = msg.content.lower()
                        url_found = False
                        for pattern, weight, is_id in URL_PATTERNS:
                            match = re.search(pattern, content_low)
                            if not match:
                                continue
                            captured = match.group(1).strip()
                            if not captured:
                                continue
                            info = await lookup_roblox_id(int(captured))
                            if info:
                                db_save_profile(msg.author.id, info["roblox_id"], info["username"], weight)
                                if msg.author.id not in user_roblox_cache:
                                    user_roblox_cache[msg.author.id] = {"roblox_id": info["roblox_id"], "username": info["username"], "confidence": weight}
                                usernames_found += 1
                                url_found = True
                                break
                        if not url_found:
                            potential_usernames = await extract_trading_usernames(msg.content)
                            for username, weight in potential_usernames:
                                try:
                                    info = await lookup_roblox_username(username)
                                    if info:
                                        usernames_found += 1
                                        scrape_progress["found"] = usernames_found
                                        db_save_profile(msg.author.id, info["roblox_id"], info["username"], weight)
                                        if msg.author.id not in user_roblox_cache:
                                            user_roblox_cache[msg.author.id] = {"roblox_id": info["roblox_id"], "username": info["username"], "confidence": weight}
                                    await asyncio.sleep(0.1)
                                except Exception as e:
                                    logger.warning(f"Error processing username '{username}': {e}")
                                    continue
                    except Exception as e:
                        logger.warning(f"Error processing message {processed_count}: {e}")
                        await asyncio.sleep(1)
                        continue
                break
            except Exception as e:
                retry_count += 1
                wait_time = 30 * retry_count
                logger.warning(f"Scrape interrupted at {processed_count} (Retry {retry_count}/{max_retries}): {e}")
                await asyncio.sleep(wait_time)
        scrape_progress["running"] = False
        logger.info(f"Scrape Complete: {processed_count} messages, {usernames_found} usernames found")

    async def scan_history_for_user(self, did: int, channel):
        try:
            logger.info(f"Scanning #{channel.name} history for user {did}...")
            async for msg in channel.history(limit=800):
                if msg.author.id != did:
                    continue
                content_low = msg.content.lower()
                for pattern, weight, is_id in URL_PATTERNS:
                    match = re.search(pattern, content_low)
                    if not match:
                        continue
                    captured = match.group(1).strip()
                    if not captured:
                        continue
                    info = await lookup_roblox_id(int(captured))
                    if info:
                        result = {"roblox_id": info["roblox_id"], "username": info["username"], "confidence": weight}
                        user_roblox_cache[did] = result
                        db_save_profile(did, info["roblox_id"], info["username"], weight)
                        logger.info(f"History URL match: {info['username']} for Discord {did}")
                        return result
                result = await scan_message_for_roblox(did, msg.content)
                if result and result["confidence"] >= CONFIDENCE_THRESHOLD:
                    return result
        except Exception as e:
            logger.error(f"History scan error in #{channel.name}: {e}")
        return None

    async def on_message(self, message):
        if message.author.id == self.user.id:
            if message.content == ".sync":
                await message.edit(content="⚙️ Running Trading Phrase Scrape (1,000,000 messages)...")
                await self.scrape_trading_phrases(1000000)
                await message.channel.send("✅ Trading Phrase Scrape Complete.")
            elif message.content == ".stats":
                stats = f"📊 **Bot Stats**\n• Cached users: {len(user_roblox_cache)}\n• Item cache entries: {len(item_cache)}\n• Scanned users: {len(history_scanned_users)}"
                await message.channel.send(stats)
            elif message.content == ".progress":
                if scrape_progress["running"]:
                    current = scrape_progress["current"]
                    total = scrape_progress["total"]
                    found = scrape_progress["found"]
                    percent = (current / total) * 100 if total > 0 else 0
                    progress_msg = f"📈 **Scrape Progress**\n• `{current:,}/{total:,}` messages ({percent:.1f}%)\n• `{found}` usernames found\n• Status: Running..."
                else:
                    progress_msg = "📈 **Scrape Progress**\n• No scrape currently running\n• Use `.sync` to start one"
                await message.channel.send(progress_msg)
            elif message.content.startswith(".cleanup"):
                args = message.content.split()
                if len(args) > 1:
                    word_to_remove = args[1].lower()
                    await message.edit(content=f"🧹 Removing '{word_to_remove}' from database...")
                    try:
                        conn = mysql.connector.connect(**DB_CONFIG)
                        cur = conn.cursor()
                        cur.execute("SELECT COUNT(*) FROM roblox_profiles WHERE LOWER(username) = %s", (word_to_remove,))
                        count = cur.fetchone()[0]
                        cur.execute("DELETE FROM roblox_profiles WHERE LOWER(username) = %s", (word_to_remove,))
                        conn.commit()
                        cur.close()
                        conn.close()
                        user_roblox_cache.clear()
                        await message.channel.send(f"🧹 Removed `{word_to_remove}` — {count} record(s) deleted.")
                    except Exception as e:
                        await message.channel.send(f"❌ Cleanup failed: {e}")
                else:
                    await message.edit(content="🧹 Starting safe database cleanup...")
                    try:
                        conn = mysql.connector.connect(**DB_CONFIG)
                        cur = conn.cursor()
                        cur.execute("SELECT COUNT(*) FROM roblox_profiles")
                        before_count = cur.fetchone()[0]
                        total_removed = 0
                        for word in FALSE_POSITIVE_WORDS:
                            cur.execute("DELETE FROM roblox_profiles WHERE LOWER(username) = %s AND confidence <= 2", (word,))
                            total_removed += cur.rowcount
                        cur.execute("DELETE FROM roblox_profiles WHERE username REGEXP '^[a-z]{1,5}$' AND confidence <= 2")
                        total_removed += cur.rowcount
                        conn.commit()
                        cur.execute("SELECT COUNT(*) FROM roblox_profiles")
                        after_count = cur.fetchone()[0]
                        cur.close()
                        conn.close()
                        user_roblox_cache.clear()
                        await message.channel.send(f"🧹 **Safe Cleanup Complete!**\n• Removed {total_removed} records\n• Before: {before_count} profiles\n• After: {after_count} profiles\n• Only removed confidence ≤ 2 false positives")
                    except Exception as e:
                        await message.channel.send(f"❌ Cleanup failed: {e}")
            elif message.content == ".cleanupall":
                await message.edit(content="⚠️ Deep cleaning (removing ALL confidence 1 profiles)...")
                try:
                    conn = mysql.connector.connect(**DB_CONFIG)
                    cur = conn.cursor()
                    cur.execute("SELECT COUNT(*) FROM roblox_profiles")
                    before_count = cur.fetchone()[0]
                    total_removed = 0
                    for word in FALSE_POSITIVE_WORDS:
                        cur.execute("DELETE FROM roblox_profiles WHERE LOWER(username) = %s AND confidence <= 2", (word,))
                        total_removed += cur.rowcount
                    cur.execute("DELETE FROM roblox_profiles WHERE username REGEXP '^[a-z]{1,5}$' AND confidence <= 2")
                    total_removed += cur.rowcount
                    cur.execute("SELECT COUNT(*) FROM roblox_profiles WHERE confidence = 1")
                    conf1_count = cur.fetchone()[0]
                    cur.execute("DELETE FROM roblox_profiles WHERE confidence = 1")
                    total_removed += cur.rowcount
                    conn.commit()
                    cur.execute("SELECT COUNT(*) FROM roblox_profiles")
                    after_count = cur.fetchone()[0]
                    cur.close()
                    conn.close()
                    user_roblox_cache.clear()
                    await message.channel.send(f"⚠️ **Deep Cleanup Complete!**\n• Removed {total_removed} total records\n• Including {conf1_count} confidence-1 profiles\n• Before: {before_count} profiles\n• After: {after_count} profiles")
                except Exception as e:
                    await message.channel.send(f"❌ Deep cleanup failed: {e}")
            return

        if not message.guild:
            return

        should_monitor = False
        if message.guild.id in MONITORED_GUILD_IDS:
            should_monitor = True
        elif message.channel.id in MONITORED_CHANNEL_IDS:
            should_monitor = True

        if should_monitor:
            if message.channel.id == 442709710408515605:
                await scan_message_for_roblox(message.author.id, message.content)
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

        if not user_data or user_data["confidence"] < CONFIDENCE_THRESHOLD:
            db_profile = db_get_profile(message.author.id)
            if db_profile and db_profile["confidence"] >= CONFIDENCE_THRESHOLD:
                user_data = db_profile
                user_roblox_cache[message.author.id] = db_profile

        if not user_data or user_data["confidence"] < CONFIDENCE_THRESHOLD:
            if message.channel.id != PROFILE_SCAN_CHANNEL_ID:
                user_data = await self.scan_history_for_user(message.author.id, message.channel)

        if not user_data or user_data["confidence"] < CONFIDENCE_THRESHOLD:
            if message.author.id not in history_scanned_users:
                profile_channel = self.get_channel(PROFILE_SCAN_CHANNEL_ID)
                if profile_channel:
                    user_data = await self.scan_history_for_user(message.author.id, profile_channel)
                history_scanned_users.add(message.author.id)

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