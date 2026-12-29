import asyncio, hashlib, html, logging, os, re, secrets, sqlite3, time, unicodedata
from types import SimpleNamespace
from urllib.parse import quote
from dotenv import load_dotenv
from telethon import TelegramClient, events, Button, utils
from telethon.sessions import StringSession
from telethon.errors import FloodWaitError, InviteRequestSentError, UserAlreadyParticipantError
from telethon.tl.functions.channels import JoinChannelRequest
from telethon.tl.functions.messages import CheckChatInviteRequest, ImportChatInviteRequest
from telethon.tl.types import Channel, ChatInviteAlready, PeerUser

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
BOT_NAME = os.getenv("BOT_NAME", "LF Buyer Detector")
SELLER = os.getenv("SELLER_USERNAME", "").strip().lstrip("@")   # who buyers DM for keys
limit_notified = {}

# plan: (price PHP, days, max keywords, max alerts per day); None = unlimited
PLANS = {
    "trial": (0, 1, 5, 50),   # free, once per new user
    "go": (27, 3, 15, 150),
    "plus": (59, 7, 25, 300),
    "pro": (189, 15, 50, 500),
    "vip": (219, 30, None, None),
}
# max groups each client can add
GROUP_LIMITS = {"trial": 2, "go": 5, "plus": 10, "pro": 20, "vip": 30}
JOIN_DELAY = 60  # seconds between joins, to lower the risk of Telegram limits
join_lock = asyncio.Lock()
last_join = 0.0
BUY_RE = re.compile(r"(?<!\w)(lf|wtb|iso|looking for|want to buy|in search of|buying|need|how much|hm|"
                    r"who sells|who has|anyone selling|hanap|naghahanap|pabili|bibili|magkano|meron ba|"
                    r"sino may|sinong may)(?!\w)", re.I)
# used only in "all" mode, to skip obvious seller ads
SELL_RE = re.compile(r"(?<!\w)(wts|selling|for sale|onhand|on hand|restock|price ?list)(?!\w)", re.I)

DB_URL = os.getenv("DATABASE_URL")
if os.getenv("RENDER") and not DB_URL:
    raise SystemExit("Set DATABASE_URL: Render free wipes local files.")
SCHEMA = [
    "CREATE TABLE IF NOT EXISTS users(id BIGINT PRIMARY KEY, plan TEXT, expires DOUBLE PRECISION, paused INTEGER DEFAULT 0)",
    "CREATE TABLE IF NOT EXISTS licenses(key TEXT PRIMARY KEY, plan TEXT, used_by BIGINT)",
    "CREATE TABLE IF NOT EXISTS keywords(user_id BIGINT, word TEXT, UNIQUE(user_id, word))",
    "CREATE TABLE IF NOT EXISTS ignored(user_id BIGINT, buyer_id BIGINT, UNIQUE(user_id, buyer_id))",
    "CREATE TABLE IF NOT EXISTS groups(user_id BIGINT, chat_id BIGINT, title TEXT, ref TEXT, UNIQUE(user_id, chat_id))",
    "CREATE TABLE IF NOT EXISTS leads(user_id BIGINT, buyer_id BIGINT, hash TEXT, text TEXT, "
    "matched TEXT, source TEXT, link TEXT, created DOUBLE PRECISION)",
]

def connect():
    if DB_URL:
        import psycopg
        from psycopg.rows import dict_row
        return psycopg.connect(DB_URL, autocommit=True, row_factory=dict_row, prepare_threshold=None)
    con = sqlite3.connect(os.path.join(os.getenv("DATA_DIR", "."), "lfbot.db"), isolation_level=None)
    con.row_factory = sqlite3.Row
    return con

db = connect()

def q(sql, *args):
    global db
    if DB_URL:
        sql = sql.replace("?", "%s")
        import psycopg
        if db.closed or db.broken:
            db = connect()
        try:
            cur = db.execute(sql, args)
        except psycopg.OperationalError:   # dropped connection: reconnect once
            db = connect()
            cur = db.execute(sql, args)
        return cur.fetchall() if cur.description else []
    return db.execute(sql, args).fetchall()

for statement in SCHEMA:
    q(statement)
for column in ("name", "username"):   # upgrade older databases
    try:
        q(f"ALTER TABLE leads ADD COLUMN {column} TEXT")
    except Exception:
        pass   # column already exists
try:
    q("ALTER TABLE users ADD COLUMN matching TEXT DEFAULT 'exact'")
except Exception:
    pass
try:
    q("ALTER TABLE users ADD COLUMN reply TEXT")
except Exception:
    pass
try:
    q("ALTER TABLE users ADD COLUMN mode TEXT DEFAULT 'smart'")
except Exception:
    pass
try:
    q("ALTER TABLE users ADD COLUMN reminded INTEGER DEFAULT 0")
except Exception:
    pass

# Demand Radar: products to count. name: spellings. Edit this list to fit your sellers.
TREND_PRODUCTS = {
    "CapCut": ["capcut"], "Spotify": ["spotify", "spoti"], "Netflix": ["netflix", "nf"],
    "Canva": ["canva"], "ChatGPT": ["chatgpt", "gpt"], "YouTube": ["youtube", "yt"],
    "Disney+": ["disney", "disney+"], "Viu": ["viu"], "Prime": ["prime"], "HBO": ["hbo", "max"],
    "Rent": ["rent", "for rent", "rental"], "Roblox": ["roblox", "robux"],
    "Mobile Legends": ["ml", "mlbb", "mobile legends"], "Load": ["load"],
    "Editing": ["edit", "editor", "editing"], "Layout": ["layout"], "Logo": ["logo"],
    "Telegram Premium": ["tg prem", "telegram premium", "tg premium"],
    "Discord Nitro": ["nitro"], "Grammarly": ["grammarly"], "Quizlet": ["quizlet"],
}
TREND_PLANS = ("go", "plus", "pro", "vip")
counted = {}   # (chat, buyer, post) -> time, so reposts aren't counted twice

q("CREATE TABLE IF NOT EXISTS trends(chat_id BIGINT, product TEXT, hour BIGINT, n INTEGER, "
  "UNIQUE(chat_id, product, hour))")

def count_demand(chat_id, buyer_id, digest, text):
    if not q("SELECT 1 AS x FROM groups WHERE chat_id=? LIMIT 1", chat_id):
        return
    now = time.time()
    key = (chat_id, buyer_id, digest)
    if now - counted.get(key, 0) < 86400:
        return
    if len(counted) > 5000:
        counted.clear()
    counted[key] = now
    for product, spellings in TREND_PRODUCTS.items():
        if matches(text, spellings):
            q("INSERT INTO trends VALUES(?,?,?,1) ON CONFLICT(chat_id, product, hour) "
              "DO UPDATE SET n=trends.n+1", chat_id, product, int(now // 3600))

def trends_text(uid, plan):
    """Top requested products in this user's own groups, last 24 hours."""
    mine = q("SELECT chat_id FROM groups WHERE user_id=? ORDER BY title, chat_id LIMIT ?",
             uid, GROUP_LIMITS[plan])
    totals, hours = {}, {}
    since = int(time.time() // 3600) - 23
    for g in mine:
        for r in q("SELECT product, hour, n FROM trends WHERE chat_id=? AND hour>=?", g["chat_id"], since):
            totals[r["product"]] = totals.get(r["product"], 0) + r["n"]
            hours[r["hour"]] = hours.get(r["hour"], 0) + r["n"]
    if not totals:
        return "No data yet. Add groups with /addgroup and check back later."
    top = sorted(totals.items(), key=lambda x: (-x[1], x[0]))[:10 if plan == "vip" else 5]
    lines = [f"{'🔥' if i == 1 else '📈'} {i}. <b>{p}</b>: {n} request{'s' if n != 1 else ''}"
             for i, (p, n) in enumerate(top, 1)]
    out = "Last 24 hours in your groups\n\n" + "\n".join(lines)
    if plan == "vip":
        busiest = max(hours, key=hours.get)
        out += "\n\n⏰ Busiest hour: " + time.strftime("%I %p", time.localtime(busiest * 3600)).lstrip("0")
    return out

def has_word(text, word):
    return re.search(rf"(?<!\w){re.escape(word)}(?!\w)", text, re.I) is not None

def keyword_hit(text, keyword, match):
    """exact: the phrase as typed. broad: every word of it, anywhere, in any order."""
    if match == "broad":
        parts = [p for p in re.split(r"[\s,;/|]+", keyword) if p]
        return bool(parts) and all(has_word(text, p) for p in parts)
    return has_word(text, keyword)

def matches(text, words, mode="smart", match="exact"):
    """Keywords found in a buyer post; empty list if it isn't a buyer post."""
    if not BUY_RE.search(text) and (mode != "all" or SELL_RE.search(text)):
        return []
    return [w for w in words if keyword_hit(text, w, match)]

def active_user(uid):
    r = q("SELECT * FROM users WHERE id=? AND expires>?", uid, time.time())
    return r[0] if r else None

q("CREATE TABLE IF NOT EXISTS freetrials(user_id BIGINT PRIMARY KEY)")

def claim_free_trial(uid):
    """True if this is a brand-new user who hasn't had the free trial."""
    if q("SELECT 1 AS x FROM users WHERE id=?", uid):
        return False
    if not q("INSERT INTO freetrials VALUES(?) ON CONFLICT DO NOTHING RETURNING user_id", uid):
        return False
    q("INSERT INTO users(id,plan,expires,paused,reminded) VALUES(?,?,?,0,0) ON CONFLICT(id) DO NOTHING",
      uid, "trial", time.time() + PLANS["trial"][1] * 86400)
    return True

q("CREATE TABLE IF NOT EXISTS names(user_id BIGINT PRIMARY KEY, name TEXT)")

async def remember_name(event):
    """Save who this is, so /subs can show a username instead of a number."""
    try:
        sender = await event.get_sender()
        username = getattr(sender, "username", None)
        name = f"@{username}" if username else utils.get_display_name(sender)
        if name:
            q("INSERT INTO names VALUES(?,?) ON CONFLICT(user_id) DO UPDATE SET name=excluded.name",
              event.sender_id, name)
    except Exception:
        logging.exception("Could not save name")

async def fill_names(client):
    """Ask Telegram for the names of active subscribers we don't have yet."""
    for r in q("SELECT u.id FROM users u LEFT JOIN names n ON n.user_id=u.id "
               "WHERE u.expires>? AND n.name IS NULL", time.time()):
        try:
            person = await client.get_entity(PeerUser(r["id"]))
            username = getattr(person, "username", None)
            name = f"@{username}" if username else utils.get_display_name(person)
            if name:
                q("INSERT INTO names VALUES(?,?) ON CONFLICT(user_id) DO UPDATE SET name=excluded.name",
                  r["id"], name)
        except Exception:
            logging.warning("Could not look up %s", r["id"])

def subscriber_pages():
    """Active subscribers, soonest to expire first, split to fit Telegram messages."""
    now = time.time()
    rows = q("SELECT u.id, u.plan, u.expires, u.paused, n.name FROM users u "
             "LEFT JOIN names n ON n.user_id=u.id WHERE u.expires>? ORDER BY u.expires", now)
    lines = []
    for i, r in enumerate(rows, 1):
        hours, minutes = divmod(int((r["expires"] - now) // 60), 60)
        who = html.escape(r["name"]) if r["name"] else "No name yet"
        lines.append(f"<b>{i}.</b> {who} (<code>{r['id']}</code>)\n"
                     f"     {r['plan'].upper()} • {hours}h {minutes}m left{' • paused' if r['paused'] else ''}")
    return len(rows), ["\n".join(lines[i:i + 25]) for i in range(0, len(lines), 25)]

async def announce(client, text):
    """Send a message to everyone who has used the bot. Returns (sent, failed)."""
    ids = [r["id"] for r in q("SELECT id FROM users UNION SELECT user_id FROM names")]
    msg = card("ANNOUNCEMENT", html.escape(text))
    sent = failed = 0
    for uid in ids:
        for attempt in (1, 2):
            try:
                await client.send_message(uid, msg, parse_mode="html", link_preview=False)
                sent += 1
            except FloodWaitError as err:
                if attempt == 1:
                    await asyncio.sleep(err.seconds)
                    continue
                failed += 1
            except Exception:   # blocked the bot, deleted account, etc.
                logging.warning("Announcement not delivered to %s", uid)
                failed += 1
            break
        await asyncio.sleep(0.1)   # stay under Telegram's send limit
    return sent, failed

def keyword_list(uid):
    return [r["word"] for r in q("SELECT word FROM keywords WHERE user_id=? ORDER BY word", uid)]

def fill_reply(template, keyword):
    """Put the matched product into the seller's saved message."""
    product = re.sub(r"^(lf|wtb|iso)\s+", "", keyword, flags=re.I)
    return template.replace("{product}", product)

def activate(uid, key):
    # one statement claims the key, so it can't be used twice
    lic = q("UPDATE licenses SET used_by=? WHERE key=? AND used_by IS NULL RETURNING plan", uid, key)
    if not lic:
        return None
    plan = lic[0]["plan"]
    old = q("SELECT expires FROM users WHERE id=? AND plan=?", uid, plan)
    start = max(time.time(), old[0]["expires"] if old else 0)   # same plan stacks
    q("INSERT INTO users(id,plan,expires,paused) VALUES(?,?,?,0) ON CONFLICT(id) DO UPDATE "
      "SET plan=excluded.plan, expires=excluded.expires, paused=0, reminded=0", uid, plan, start + PLANS[plan][1] * 86400)
    return plan

def parse_group(text):
    """('invite', hash) or ('public', username) from a t.me link or @name; None if invalid."""
    text = text.strip()
    m = re.fullmatch(r"(?:https?://)?t\.me/(?:\+|joinchat/)([\w-]+)/?", text)
    if m:
        return "invite", m.group(1)
    m = re.fullmatch(r"(?:@|(?:https?://)?t\.me/)([A-Za-z]\w{3,31})/?", text)
    return ("public", m.group(1).lower()) if m else None

async def join_group(listener, kind, value):
    """Join (or find) the group with the listener account and return it."""
    global last_join
    async with join_lock:
        if kind == "invite":
            info = await listener(CheckChatInviteRequest(value))
            if isinstance(info, ChatInviteAlready):
                return info.chat
        else:
            chat = await listener.get_entity(value)
            if not isinstance(chat, Channel):
                raise ValueError("That is not a group or channel.")
            if not chat.left:
                return chat
        await asyncio.sleep(max(0, last_join + JOIN_DELAY - time.time()))
        last_join = time.time()
        if kind == "invite":
            return (await listener(ImportChatInviteRequest(value))).chats[0]
        await listener(JoinChannelRequest(chat))
        return chat

async def add_group(event, listener, user, arg):
    uid, limit = user["id"], GROUP_LIMITS[user["plan"]]
    parsed = parse_group(arg)
    if not parsed:
        return await say(event, "ADD A GROUP", "Use: /addgroup @groupname\nor /addgroup https://t.me/+invitecode")
    count = lambda: q("SELECT COUNT(*) c FROM groups WHERE user_id=?", uid)[0]["c"]
    if count() >= limit:
        return await say(event, "GROUP LIMIT", f"Your plan allows {limit} groups. Use /removegroup first, "
                         "or upgrade for more.", upgrade_buttons(user["plan"]))
    await say(event, "ADDING GROUP", "⏳ This can take a few minutes.")
    try:
        chat = await join_group(listener, *parsed)
    except InviteRequestSentError:
        return await say(event, "REQUEST SENT", "After a group admin approves it, send /addgroup again.")
    except UserAlreadyParticipantError:
        return await say(event, "ALREADY JOINED", "Send /addgroup again.")
    except FloodWaitError as err:
        return await say(event, "PLEASE WAIT", f"Telegram is limiting joins. Try again in {err.seconds // 60 + 1} minutes.")
    except Exception:
        logging.exception("Join failed")
        return await say(event, "COULD NOT JOIN", "❌ Check that the link is correct and still valid.")
    if count() >= limit:
        return await say(event, "GROUP LIMIT", f"Your plan allows {limit} groups.")
    q("INSERT INTO groups VALUES(?,?,?,?) ON CONFLICT(user_id, chat_id) DO UPDATE SET title=excluded.title, ref=excluded.ref", uid, utils.get_peer_id(chat), chat.title, arg.strip())
    await say(event, "NOW SCANNING", f"📡 {html.escape(chat.title)}")

LINE = "✦ ━━━━━━━━━━━━ ✦"

def card(title, body=""):
    return f"⭐ <b>{title}</b> ⭐\n{LINE}" + (f"\n{body}" if body else "")

async def say(event, title, body="", buttons=None):
    await event.reply(card(title, body), parse_mode="html", link_preview=False, buttons=buttons)

def upgrade_buttons(plan=None, label="👑 Get VIP"):
    """A button to DM the seller; nothing for VIP users or if no seller is set."""
    if not SELLER or plan == "vip":
        return None
    return [[Button.url(label, f"https://t.me/{SELLER}")]]

def menu_buttons(plan=None):
    rows = [[Button.inline("📊 My Status", b"m:status"), Button.inline("🚨 Recent Buyers", b"m:recent")],
            [Button.inline("🔎 Keywords", b"m:keywords"), Button.inline("📡 Groups", b"m:groups")],
            [Button.inline("📈 Demand Radar", b"m:trends"), Button.inline("💎 View Plans", b"m:plans")]]
    if plan is None:
        rows.insert(0, [Button.inline("🎁 Start Free Trial", b"m:freetrial")])
    return rows + (upgrade_buttons(plan) or [])

async def show_menu(event):
    user = active_user(event.sender_id)
    plan = user["plan"] if user else None
    await event.reply(HELP, parse_mode="html", buttons=menu_buttons(plan))

VIP_PERKS = ("👑 <b>VIP UNLOCKS</b>\n✅ Unlimited keywords\n✅ Unlimited alerts\n"
             "✅ Up to 30 groups\n✅ 30 full days")

HELP = card(html.escape(BOT_NAME.upper()), """<i>Find buyers before your competitors do.</i>

🔑 <b>ACCOUNT</b>
/freetrial • 24 hours free for new users
/activate KEY • use a license key
/status • plan and alerts left
/plans • prices

📡 <b>GROUPS</b>
/addgroup link • scan a group
/groups • your groups
/removegroup number • stop scanning

🔎 <b>KEYWORDS</b>
/add word, word • add keywords
/keywords • your keywords
/remove 1, 2, 3 • delete keywords by number
/reply your message • ready-made answer to buyers
/match • exact or broad keywords
/mode • smart or all posts

🔔 <b>ALERTS</b>
/recent • last 10 buyers
/trends • what buyers want most (Go and up)
/pause • stop alerts
/resume • restart alerts""")

async def command(event, admins, listener):
    if not event.is_private:
        return
    uid = event.sender_id
    parts = event.raw_text.strip().split(maxsplit=1)   # keeps line breaks in the rest
    cmd = parts[0].lower().split("@")[0]
    arg = parts[1].strip() if len(parts) > 1 else ""

    if cmd in ("/start", "/help"):
        return await show_menu(event)
    if cmd == "/plans":
        lines = [f"🌟 <b>{d} DAY {n.upper()}</b> • {f'₱{p}' if p else 'FREE (/freetrial)'}\n     {k or 'Unlimited'} keywords • "
                 f"{a or 'Unlimited'} alerts/day • {GROUP_LIMITS[n]} groups"
                 for n, (p, d, k, a) in PLANS.items()]
        return await say(event, "PLANS", "\n\n".join(lines) + "\n\n📈 Demand Radar: Go and above\n\n" + VIP_PERKS, upgrade_buttons())
    if cmd == "/subs" and uid in admins:
        await fill_names(event.client)
        total, pages = subscriber_pages()
        for page in pages or ["No active subscribers."]:
            await say(event, f"SUBSCRIBERS ({total})", page)
        return
    if cmd == "/announcement" and uid in admins:
        if not arg:
            return await say(event, "ANNOUNCEMENT", "Use: /announcement your message")
        if len(arg) > 3000:
            return await say(event, "TOO LONG", "Keep it under 3000 characters.")
        await say(event, "SENDING", "⏳ Please wait.")
        sent, failed = await announce(event.client, arg)
        return await say(event, "ANNOUNCEMENT SENT", f"✅ Delivered: {sent}\n❌ Not delivered: {failed}")
    if cmd == "/genkey" and uid in admins:
        if arg not in PLANS:
            return await say(event, "CREATE A KEY", "Use: /genkey " + "|".join(PLANS))
        key = "LF-" + secrets.token_hex(8).upper()
        q("INSERT INTO licenses(key,plan) VALUES(?,?)", key, arg)
        return await say(event, "NEW LICENSE KEY",
                         f"🔑 <code>{key}</code>\n📦 Plan: <b>{arg.upper()}</b>\n\n<i>Tap the key to copy it.</i>")
    if cmd == "/freetrial":
        if not claim_free_trial(uid):
            return await say(event, "FREE TRIAL", "The free trial is for new users, once only.",
                             upgrade_buttons(label="🔑 Get a key"))
        return await say(event, "FREE TRIAL STARTED",
                         "🎁 You have <b>24 hours</b>!\n\n1️⃣ /addgroup @groupname\n"
                         "2️⃣ /add your product\n3️⃣ Watch for alerts 🚨", menu_buttons("trial"))
    if cmd == "/activate":
        plan = activate(uid, arg)
        if not plan:
            return await say(event, "KEY NOT ACCEPTED", "❌ That key is invalid or already used.")
        badge = "👑" if plan == "vip" else "✅"
        return await say(event, "PLAN ACTIVATED",
                         f"{badge} Welcome to <b>{plan.upper()}</b>!\n\n<b>Catch your first buyer:</b>\n"
                         "1️⃣ /addgroup @groupname\n2️⃣ /add your product\n3️⃣ Watch for alerts 🚨",
                         menu_buttons(plan))

    user = active_user(uid)
    if not user:
        return await say(event, "NO ACTIVE PLAN", "🎁 New here? Send /freetrial\n🔒 Or use /activate KEY. See /plans.",
                         upgrade_buttons(label="🔑 Get a key"))
    _, _, max_kw, max_alerts = PLANS[user["plan"]]
    words = keyword_list(uid)
    mine = q("SELECT * FROM groups WHERE user_id=? ORDER BY title, chat_id", uid)
    e = html.escape

    if cmd == "/addgroup":
        await add_group(event, listener, user, arg)
    elif cmd == "/groups":
        body = "\n".join(f"{i}. 📡 {e(g['title'])}" for i, g in enumerate(mine, 1))
        await say(event, f"YOUR GROUPS ({len(mine)}/{GROUP_LIMITS[user['plan']]})",
                  body or "No groups yet. Use /addgroup.")
    elif cmd == "/removegroup":
        if not (arg.isdigit() and 0 < int(arg) <= len(mine)):
            return await say(event, "REMOVE A GROUP", "Use: /removegroup NUMBER (see /groups)")
        gone = mine[int(arg) - 1]
        q("DELETE FROM groups WHERE user_id=? AND chat_id=?", uid, gone["chat_id"])
        await say(event, "GROUP REMOVED", f"🗑 {e(gone['title'])}")
    elif cmd == "/add":
        new = list(dict.fromkeys(w.strip().lower() for w in arg.split(",") if w.strip()))
        new = [w for w in new if w not in words and len(w) <= 50]
        if max_kw is not None:
            new = new[:max(0, max_kw - len(words))]
        for w in new:
            q("INSERT INTO keywords VALUES(?,?) ON CONFLICT DO NOTHING", uid, w)
        if new:
            await say(event, "KEYWORDS ADDED", "\n".join(f"✅ {e(w)}" for w in new))
        else:
            await say(event, "NOTHING ADDED", "Empty, already added, or your plan limit is reached.",
                      upgrade_buttons(user["plan"]))
    elif cmd == "/remove":
        picked, unknown = [], []
        for item in (x.strip().lower() for x in arg.split(",")):
            if item.isdigit() and 0 < int(item) <= len(words):
                picked.append(words[int(item) - 1])
            elif item in words:
                picked.append(item)
            elif item:
                unknown.append(item)
        picked = list(dict.fromkeys(picked))
        if not picked:
            return await say(event, "REMOVE KEYWORDS",
                             "Use: /remove 1, 2, 3\nSee the numbers with /keywords.")
        for word in picked:
            q("DELETE FROM keywords WHERE user_id=? AND word=?", uid, word)
        body = "\n".join(f"🗑 {e(w)}" for w in picked)
        if unknown:
            body += "\n\n⚠️ Not found: " + e(", ".join(unknown))
        await say(event, "KEYWORDS REMOVED", body)
    elif cmd == "/keywords":
        shown = words[:max_kw]
        await say(event, f"YOUR KEYWORDS ({len(shown)}/{max_kw or '∞'})",
                  ("\n".join(f"{i}. 🔎 {e(w)}" for i, w in enumerate(shown, 1))
                   + "\n\nRemove several: /remove 1, 2, 3") if shown else "No keywords yet. Use /add.")
    elif cmd in ("/pause", "/resume"):
        q("UPDATE users SET paused=? WHERE id=?", int(cmd == "/pause"), uid)
        if cmd == "/pause":
            await say(event, "ALERTS PAUSED", "⏸ Use /resume to turn them on.")
        else:
            await say(event, "ALERTS RESUMED", "▶️ You're scanning again.")
    elif cmd == "/status":
        used = q("SELECT COUNT(*) AS c FROM leads WHERE user_id=? AND created>?",
                 uid, time.time() - 86400)[0]["c"]
        left = "Unlimited" if max_alerts is None else f"{max(0, max_alerts - used)} of {max_alerts}"
        minutes = int((user["expires"] - time.time()) // 60)
        days, rest = divmod(minutes, 1440)
        ends = time.strftime("%b %d, %I:%M %p", time.localtime(user["expires"]))
        await say(event, "YOUR STATUS",
                  f"💎 Plan: <b>{user['plan'].upper()}</b>\n"
                  f"⏳ Time left: <b>{days}d {rest // 60}h {rest % 60}m</b>\n"
                  f"📅 Ends: {ends}\n\n"
                  f"🚨 Alerts left: <b>{left}</b>\n"
                  f"📨 Used in last 24h: {used}\n"
                  f"🔎 Keywords: {len(words)}/{max_kw or '∞'}\n"
                  f"📡 Groups: {len(mine)}/{GROUP_LIMITS[user['plan']]}\n\n"
                  f"{'⏸ Alerts are paused' if user['paused'] else '🟢 Alerts are on'}"
                  + ("" if user["plan"] == "vip" else "\n\n" + VIP_PERKS), upgrade_buttons(user["plan"]))
    elif cmd == "/reply":
        if arg.lower() == "off":
            q("UPDATE users SET reply=NULL WHERE id=?", uid)
            return await say(event, "QUICK REPLY OFF", "Alerts won't include a ready message.")
        if len(arg) > 300:
            return await say(event, "TOO LONG", "Keep your quick reply under 300 characters.")
        if arg:
            q("UPDATE users SET reply=? WHERE id=?", arg, uid)
            return await say(event, "QUICK REPLY SAVED",
                             f"<code>{e(arg)}</code>\n\nIt will appear on your next alerts.")
        current = f"<code>{e(user['reply'])}</code>" if user["reply"] else "Not set yet."
        await say(event, "QUICK REPLY",
                  f"{current}\n\nSave one like this:\n<code>/reply Hi! I have {{product}} available. Interested?</code>\n\n"
                  "{product} becomes what the buyer asked for.\nTurn off with /reply off")
    elif cmd == "/match":
        current = arg.lower()
        if current in ("exact", "broad"):
            q("UPDATE users SET matching=? WHERE id=?", current, uid)
        else:
            current = user["matching"] or "exact"
        await say(event, "KEYWORD MATCHING",
                  f"Current: <b>{current.upper()}</b>\n\n"
                  "🎯 /match exact • the phrase as you typed it\n"
                  "<i>lf capcut → \"lf capcut i buy now\"</i>\n\n"
                  "🌐 /match broad • all your words, in any order\n"
                  "<i>lf capcut → \"lf, tiktok, capcut\"</i>")
    elif cmd == "/mode":
        if arg.lower() in ("smart", "all"):
            q("UPDATE users SET mode=? WHERE id=?", arg.lower(), uid)
            current = arg.lower()
        else:
            current = user["mode"] or "smart"
        await say(event, "DETECTION MODE",
                  f"Current: <b>{current.upper()}</b>\n\n"
                  "🎯 /mode smart • posts that sound like a buyer (LF, hanap, pabili, hm and more)\n"
                  "🌐 /mode all • any post with your keyword, skipping obvious seller ads")
    elif cmd == "/trends":
        if user["plan"] not in TREND_PLANS:
            return await say(event, "DEMAND RADAR",
                             "🔒 See what buyers want most. Available on <b>3 Day Go</b> and above.",
                             upgrade_buttons(user["plan"], "🔓 Upgrade"))
        await say(event, "DEMAND RADAR", trends_text(uid, user["plan"]))
    elif cmd == "/recent":
        rows = q("SELECT * FROM leads WHERE user_id=? ORDER BY created DESC LIMIT 10", uid)
        out = []
        for i, r in enumerate(rows, 1):
            who = f"@{e(r['username'])}" if r["username"] else e(r["name"] or "Unknown") + " (no username)"
            where = f'<a href="{e(r["link"])}">View post</a>' if r["link"] else e(r["source"])
            out.append(f"<b>{i}.</b> 👤 {who}\n💬 <i>{e(r['text'][:100])}</i>\n"
                       f"🏷 {e(r['matched'])} • {where}")
        await say(event, "RECENT BUYERS", "\n\n".join(out) or "No leads yet.")
    else:
        await show_menu(event)

async def on_post(event, bot):
    text = unicodedata.normalize("NFKC", event.raw_text or "")   # reads fancy fonts
    if event.is_private or event.out or not text:
        return
    if not q("SELECT 1 AS x FROM groups WHERE chat_id=? LIMIT 1", event.chat_id):
        return
    sender, chat = await event.get_sender(), await event.get_chat()
    if sender is None or getattr(sender, "bot", False):
        return
    buyer_id = event.sender_id
    name = utils.get_display_name(sender) or "Unknown"
    username = getattr(sender, "username", None)
    source = utils.get_display_name(chat) or "Unknown group"
    if getattr(chat, "username", None):
        link = f"https://t.me/{chat.username}/{event.id}"
    elif event.is_channel:   # private supergroup: link works for members only
        link = f"https://t.me/c/{chat.id}/{event.id}"
    else:
        link = None
    digest = hashlib.sha256(" ".join(text.lower().split()).encode()).hexdigest()

    try:
        count_demand(event.chat_id, buyer_id, digest, text)
    except Exception:
        logging.exception("Could not count demand")

    for user in q("SELECT * FROM users WHERE expires>? AND paused=0", time.time()):
        uid = user["id"]
        allowed = q("SELECT chat_id FROM groups WHERE user_id=? ORDER BY title, chat_id LIMIT ?",
                    uid, GROUP_LIMITS[user["plan"]])
        if event.chat_id not in [g["chat_id"] for g in allowed]:
            continue
        _, _, max_kw, max_alerts = PLANS[user["plan"]]
        words = keyword_list(uid)[:max_kw]
        found = matches(text, words, user["mode"] or "smart", user["matching"] or "exact")
        if not found:
            continue
        if q("SELECT 1 FROM ignored WHERE user_id=? AND buyer_id=?", uid, buyer_id):
            continue
        day = time.time() - 86400
        if q("SELECT 1 FROM leads WHERE user_id=? AND buyer_id=? AND hash=? AND created>?",
             uid, buyer_id, digest, day):
            continue
        sent = q("SELECT COUNT(*) c FROM leads WHERE user_id=? AND created>?", uid, day)[0]["c"]
        if max_alerts is not None and sent >= max_alerts:
            if time.time() - limit_notified.get(uid, 0) > 86400:
                limit_notified[uid] = time.time()
                try:
                    await bot.send_message(uid, card("DAILY LIMIT REACHED",
                        f"A new buyer matching <b>{html.escape(', '.join(found))}</b> just posted, "
                        f"but you've used all {max_alerts} alerts.\n\n" + VIP_PERKS),
                        parse_mode="html", buttons=upgrade_buttons(user["plan"]))
                except Exception:
                    logging.exception("Could not notify %s", uid)
            continue
        matched = ", ".join(found)
        q("INSERT INTO leads(user_id,buyer_id,hash,text,matched,source,link,created,name,username) "
          "VALUES(?,?,?,?,?,?,?,?,?,?)",
          uid, buyer_id, digest, text[:500], matched, source, link, time.time(), name, username)

        e = html.escape
        title = "BUYER FOUND" if BUY_RE.search(text) else "KEYWORD FOUND"
        who = e(name) + (f" (@{e(username)})" if username else "")
        msg = (f"🚨 <b>{title}</b> • {e(matched)}\n\n💬 <i>\"{e(text[:500])}\"</i>\n\n"
               f"📍 <b>Source:</b> {e(source)}\n👤 <b>Buyer:</b> {who}\n"
               f"🕐 <b>Posted:</b> {event.date.astimezone():%I:%M %p}")
        ready = fill_reply(user["reply"], found[0]) if user["reply"] else None
        if ready:
            msg += f"\n\n✍️ <b>Quick reply</b> (tap to copy)\n<code>{e(ready)}</code>"
        row = []
        if link:
            row.append(Button.url("📩 View Buyer Post", link))
        if username:
            prefill = f"?text={quote(ready)}" if ready else ""
            row.append(Button.url("💬 Contact Buyer", f"https://t.me/{username}{prefill}"))
        if user["plan"] == "vip":
            msg = "👑 <b>VIP ALERT</b>\n" + msg
        elif max_alerts is not None:
            msg += f"\n\n⚡ {max(0, max_alerts - sent - 1)} alerts left today"
        buttons = ([row] if row else []) + [[Button.inline("🚫 Ignore Future Messages", f"ig:{buyer_id}")]]
        try:
            await bot.send_message(uid, msg, buttons=buttons, parse_mode="html", link_preview=False)
        except FloodWaitError as err:
            await asyncio.sleep(err.seconds)
        except Exception:
            logging.exception("Could not alert %s", uid)

async def send_reminders(bot):
    now = time.time()
    for user in q("SELECT * FROM users WHERE expires>?", now - 86400):
        uid, plan, stage = user["id"], user["plan"], user["reminded"] or 0
        left = user["expires"] - now
        if left <= 0 and stage < 2:
            new_stage, title = 2, "YOUR PLAN HAS ENDED"
        elif 0 < left <= 3 * 3600 and stage < 1:
            new_stage, title = 1, "YOUR PLAN ENDS SOON"
        else:
            continue
        since = user["expires"] - PLANS[plan][1] * 86400
        found = q("SELECT COUNT(*) AS c FROM leads WHERE user_id=? AND created>?", uid, since)[0]["c"]
        body = f"💎 Plan: <b>{plan.upper()}</b>\n"
        if found:
            body += f"🚨 Buyer alerts you received: <b>{found}</b>\n"
        body += "⏳ Alerts have stopped." if new_stage == 2 else "⏳ Less than 3 hours left."
        if plan != "vip":
            body += "\n\n" + VIP_PERKS
        q("UPDATE users SET reminded=? WHERE id=?", new_stage, uid)
        try:
            await bot.send_message(uid, card(title, body), parse_mode="html",
                                   buttons=upgrade_buttons(plan) or upgrade_buttons(label="🔁 Renew VIP"))
        except Exception:
            logging.exception("Could not remind %s", uid)

async def reminder_loop(bot):
    while True:
        try:
            await send_reminders(bot)
            q("DELETE FROM trends WHERE hour<?", int(time.time() // 3600) - 168)
        except Exception:
            logging.exception("Reminder check failed")
        await asyncio.sleep(300)

async def ping(reader, writer):
    """Tiny web page so Render sees an open port and the pinger gets an answer."""
    try:
        await asyncio.wait_for(reader.readline(), 10)
        writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK")
        await writer.drain()
    except Exception:
        pass
    finally:
        writer.close()

async def main():
    api_id, api_hash = int(os.environ["API_ID"]), os.environ["API_HASH"]
    admins = {int(x) for x in os.getenv("ADMIN_IDS", "").split(",") if x.strip()}
    saved = "".join(os.getenv("SESSION_STRING", "").split())
    if os.getenv("PORT"):
        await asyncio.start_server(ping, "0.0.0.0", int(os.environ["PORT"]))
    if os.getenv("RENDER"):
        if not saved:
            raise SystemExit("Set SESSION_STRING (run login.py on your own device).")
        # let the old copy shut down first: two copies on one login can revoke it
        await asyncio.sleep(120)
    bot = TelegramClient(StringSession() if saved else "bot_session", api_id, api_hash)
    listener = TelegramClient(StringSession(saved) if saved else "listener_session", api_id, api_hash)
    await bot.start(bot_token=os.environ["BOT_TOKEN"])
    if saved:
        await listener.connect()
        if not await listener.is_user_authorized():
            raise SystemExit("SESSION_STRING is no longer valid. Run login.py again.")
        await listener.get_dialogs()   # load the joined groups
    else:
        await listener.start()   # first run asks for phone and code

    @bot.on(events.NewMessage(incoming=True, pattern=r"^/"))
    async def _cmd(event):
        if event.is_private:
            await remember_name(event)
        await command(event, admins, listener)

    @bot.on(events.CallbackQuery(pattern=rb"^ig:(-?\d+)$"))
    async def _ignore(event):
        q("INSERT INTO ignored VALUES(?,?) ON CONFLICT DO NOTHING", event.sender_id, int(event.pattern_match.group(1)))
        await event.answer("You won't get alerts from this buyer again.", alert=True)

    @bot.on(events.CallbackQuery(pattern=rb"^m:(status|recent|keywords|groups|plans|trends|freetrial)$"))
    async def _menu(event):
        await event.answer()
        cmd = "/" + event.pattern_match.group(1).decode()
        tap = SimpleNamespace(is_private=event.is_private, sender_id=event.sender_id,
                              raw_text=cmd, reply=event.respond)
        await command(tap, admins, listener)

    reminders = asyncio.create_task(reminder_loop(bot))

    @listener.on(events.NewMessage(incoming=True))
    async def _post(event):
        await on_post(event, bot)

    logging.info("Running")
    await asyncio.gather(bot.run_until_disconnected(), listener.run_until_disconnected())

if __name__ == "__main__":
    asyncio.run(main())
