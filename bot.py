import asyncio, hashlib, html, logging, os, re, secrets, sqlite3, time
from dotenv import load_dotenv
from telethon import TelegramClient, events, Button, utils
from telethon.sessions import StringSession
from telethon.errors import FloodWaitError, InviteRequestSentError, UserAlreadyParticipantError
from telethon.tl.functions.channels import JoinChannelRequest
from telethon.tl.functions.messages import CheckChatInviteRequest, ImportChatInviteRequest
from telethon.tl.types import Channel, ChatInviteAlready

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
BOT_NAME = os.getenv("BOT_NAME", "LF Buyer Detector")

# plan: (price PHP, days, max keywords, max alerts per day); None = unlimited
PLANS = {
    "trial": (15, 1, 5, 50),
    "go": (30, 3, 15, 150),
    "plus": (95, 7, 25, 300),
    "pro": (239, 15, 50, 500),
    "vip": (339, 30, None, None),
}
# max groups each client can add
GROUP_LIMITS = {"trial": 2, "go": 5, "plus": 10, "pro": 20, "vip": 30}
JOIN_DELAY = 60  # seconds between joins, to lower the risk of Telegram limits
join_lock = asyncio.Lock()
last_join = 0.0
BUY_RE = re.compile(r"(?<!\w)(lf|wtb|iso|looking for|want to buy|in search of)(?!\w)", re.I)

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

def matches(text, words):
    """Keywords found in a buyer post; empty list if it isn't a buyer post."""
    if not BUY_RE.search(text):
        return []
    return [w for w in words if re.search(rf"(?<!\w){re.escape(w)}(?!\w)", text, re.I)]

def active_user(uid):
    r = q("SELECT * FROM users WHERE id=? AND expires>?", uid, time.time())
    return r[0] if r else None

def activate(uid, key):
    # one statement claims the key, so it can't be used twice
    lic = q("UPDATE licenses SET used_by=? WHERE key=? AND used_by IS NULL RETURNING plan", uid, key)
    if not lic:
        return None
    plan = lic[0]["plan"]
    old = q("SELECT expires FROM users WHERE id=? AND plan=?", uid, plan)
    start = max(time.time(), old[0]["expires"] if old else 0)   # same plan stacks
    q("INSERT INTO users(id,plan,expires,paused) VALUES(?,?,?,0) ON CONFLICT(id) DO UPDATE "
      "SET plan=excluded.plan, expires=excluded.expires, paused=0", uid, plan, start + PLANS[plan][1] * 86400)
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
        return await event.reply("Use: /addgroup @groupname or /addgroup https://t.me/+invitecode")
    count = lambda: q("SELECT COUNT(*) c FROM groups WHERE user_id=?", uid)[0]["c"]
    if count() >= limit:
        return await event.reply(f"Your plan allows {limit} groups. Use /removegroup first.")
    await event.reply("Adding the group. This can take a few minutes.")
    try:
        chat = await join_group(listener, *parsed)
    except InviteRequestSentError:
        return await event.reply("Join request sent. After a group admin approves it, send /addgroup again.")
    except UserAlreadyParticipantError:
        return await event.reply("Already joined. Send /addgroup again.")
    except FloodWaitError as err:
        return await event.reply(f"Telegram is limiting joins. Try again in {err.seconds // 60 + 1} minutes.")
    except Exception:
        logging.exception("Join failed")
        return await event.reply("Could not join. Check that the link is correct and still valid.")
    if count() >= limit:
        return await event.reply(f"Your plan allows {limit} groups.")
    q("INSERT INTO groups VALUES(?,?,?,?) ON CONFLICT(user_id, chat_id) DO UPDATE SET title=excluded.title, ref=excluded.ref", uid, utils.get_peer_id(chat), chat.title, arg.strip())
    await event.reply(f"Now scanning: {chat.title}")

HELP = f"""<b>{html.escape(BOT_NAME)}</b>
/activate KEY - use a license key
/add word, word - add keywords
/remove word - remove a keyword
/keywords - list keywords
/addgroup link - scan a group
/removegroup number - stop scanning it
/groups - list your groups
/recent - last 10 buyer leads
/pause /resume - stop or restart alerts
/status - your plan
/plans - prices"""

async def command(event, admins, listener):
    if not event.is_private:
        return
    uid = event.sender_id
    cmd, _, arg = event.raw_text.strip().partition(" ")
    cmd, arg = cmd.lower().split("@")[0], arg.strip()

    if cmd in ("/start", "/help"):
        return await event.reply(HELP, parse_mode="html")
    if cmd == "/plans":
        lines = [f"{n.upper()}: ₱{p} | {d} day(s) | {k or 'Unlimited'} keywords | {a or 'Unlimited'} alerts/day"
                 for n, (p, d, k, a) in PLANS.items()]
        return await event.reply("\n".join(lines))
    if cmd == "/genkey" and uid in admins:
        if arg not in PLANS:
            return await event.reply("Use: /genkey " + "|".join(PLANS))
        key = "LF-" + secrets.token_hex(8).upper()
        q("INSERT INTO licenses(key,plan) VALUES(?,?)", key, arg)
        return await event.reply(f"<code>{key}</code> ({arg})", parse_mode="html")
    if cmd == "/activate":
        plan = activate(uid, arg)
        return await event.reply(f"Activated: {plan.upper()}" if plan else "Invalid or used key.")

    user = active_user(uid)
    if not user:
        return await event.reply("No active plan. Use /activate KEY or see /plans.")
    max_kw = PLANS[user["plan"]][2]
    words = [r["word"] for r in q("SELECT word FROM keywords WHERE user_id=?", uid)]

    mine = q("SELECT * FROM groups WHERE user_id=? ORDER BY title, chat_id", uid)

    if cmd == "/addgroup":
        await add_group(event, listener, user, arg)
    elif cmd == "/groups":
        await event.reply("\n".join(f"{i}. {g['title']}" for i, g in enumerate(mine, 1))
                          or "No groups yet. Use /addgroup.")
    elif cmd == "/removegroup":
        if not (arg.isdigit() and 0 < int(arg) <= len(mine)):
            return await event.reply("Use: /removegroup NUMBER (see /groups)")
        q("DELETE FROM groups WHERE user_id=? AND chat_id=?", uid, mine[int(arg) - 1]["chat_id"])
        await event.reply("Removed.")
    elif cmd == "/add":
        new = list(dict.fromkeys(w.strip().lower() for w in arg.split(",") if w.strip()))
        new = [w for w in new if w not in words and len(w) <= 50]
        if max_kw is not None:
            new = new[:max(0, max_kw - len(words))]
        for w in new:
            q("INSERT INTO keywords VALUES(?,?) ON CONFLICT DO NOTHING", uid, w)
        await event.reply("Added: " + ", ".join(new) if new else "Nothing added (empty, duplicate, or plan limit).")
    elif cmd == "/remove":
        q("DELETE FROM keywords WHERE user_id=? AND word=?", uid, arg.lower())
        await event.reply("Removed.")
    elif cmd == "/keywords":
        await event.reply(", ".join(words[:max_kw]) or "No keywords yet. Use /add.")
    elif cmd in ("/pause", "/resume"):
        q("UPDATE users SET paused=? WHERE id=?", int(cmd == "/pause"), uid)
        await event.reply("Alerts paused." if cmd == "/pause" else "Alerts resumed.")
    elif cmd == "/status":
        left = (user["expires"] - time.time()) / 3600
        await event.reply(f"Plan: {user['plan'].upper()}\nHours left: {left:.0f}\n"
                          f"Alerts: {'paused' if user['paused'] else 'on'}")
    elif cmd == "/recent":
        rows = q("SELECT * FROM leads WHERE user_id=? ORDER BY created DESC LIMIT 10", uid)
        out = "\n\n".join(f"{r['matched']}: {r['text'][:100]}\n{r['link'] or r['source']}" for r in rows)
        await event.reply(out or "No leads yet.", link_preview=False)
    else:
        await event.reply(HELP, parse_mode="html")

async def on_post(event, bot):
    text = event.raw_text or ""
    if event.is_private or event.out or not BUY_RE.search(text):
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

    for user in q("SELECT * FROM users WHERE expires>? AND paused=0", time.time()):
        uid = user["id"]
        allowed = q("SELECT chat_id FROM groups WHERE user_id=? ORDER BY title, chat_id LIMIT ?",
                    uid, GROUP_LIMITS[user["plan"]])
        if event.chat_id not in [g["chat_id"] for g in allowed]:
            continue
        _, _, max_kw, max_alerts = PLANS[user["plan"]]
        words = [r["word"] for r in q("SELECT word FROM keywords WHERE user_id=?", uid)][:max_kw]
        found = matches(text, words)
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
            continue
        matched = ", ".join(found)
        q("INSERT INTO leads VALUES(?,?,?,?,?,?,?,?)",
          uid, buyer_id, digest, text[:500], matched, source, link, time.time())

        e = html.escape
        who = e(name) + (f" (@{e(username)})" if username else "")
        msg = (f"🚨 <b>BUYER FOUND</b> • {e(matched)}\n\n💬 <i>\"{e(text[:500])}\"</i>\n\n"
               f"📍 <b>Source:</b> {e(source)}\n👤 <b>Buyer:</b> {who}\n"
               f"🕐 <b>Posted:</b> {event.date.astimezone():%I:%M %p}")
        row = []
        if link:
            row.append(Button.url("📩 View Buyer Post", link))
        if username:
            row.append(Button.url("💬 Contact Buyer", f"https://t.me/{username}"))
        buttons = ([row] if row else []) + [[Button.inline("🚫 Ignore Future Messages", f"ig:{buyer_id}")]]
        try:
            await bot.send_message(uid, msg, buttons=buttons, parse_mode="html", link_preview=False)
        except FloodWaitError as err:
            await asyncio.sleep(err.seconds)
        except Exception:
            logging.exception("Could not alert %s", uid)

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
        await command(event, admins, listener)

    @bot.on(events.CallbackQuery(pattern=rb"^ig:(-?\d+)$"))
    async def _ignore(event):
        q("INSERT INTO ignored VALUES(?,?) ON CONFLICT DO NOTHING", event.sender_id, int(event.pattern_match.group(1)))
        await event.answer("You won't get alerts from this buyer again.", alert=True)

    @listener.on(events.NewMessage(incoming=True))
    async def _post(event):
        await on_post(event, bot)

    logging.info("Running")
    await asyncio.gather(bot.run_until_disconnected(), listener.run_until_disconnected())

if __name__ == "__main__":
    asyncio.run(main())
