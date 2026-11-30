"""
DOREMON Swiggy bot  (python-telegram-bot 21 + asyncpg/Neon + mst_userbot.py)

ENV: BOT_TOKEN, DATABASE_URL, ADMIN_IDS (comma), API_ID, API_HASH, SESSION_STRINGS, PORT
Files: doremon_bot.py + mst_userbot.py (dono ek hi folder me)  ->  python doremon_bot.py

Order flow:
  Customer: New Order -> cart link -> address link -> qty  => admin ko card jata hai
  Admin: optional Palace Charge/Negotiation features are OFF by default and admin-controlled.
  Admin: Accept -> MST userbot Swiggy bill + QR banata hai -> customer ko QR
  Customer: Paid -> MST verify -> tracking link -> 1 ghante baad auto-deliver (open ticket na ho to)
Tables ke naam dm_ se shuru hote hain, purani tables se takraoge nahi.
"""
import asyncio
import csv
import io
import logging
import os
import re
from datetime import datetime
from zoneinfo import ZoneInfo

import asyncpg
from aiohttp import web
from telegram import InlineKeyboardButton as Btn, InlineKeyboardMarkup as Mk, ReplyKeyboardMarkup, Update
from telegram.error import BadRequest
from telegram.ext import Application, CallbackQueryHandler, CommandHandler, ContextTypes, MessageHandler, filters

import mst_userbot as mst
import mst_queue as queue

logging.basicConfig(level=logging.INFO)
# Telegram Bot API URLs contain the bot token in their path; never log HTTP request URLs.
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)
log = logging.getLogger("doremon")

BOT_TOKEN = os.environ["BOT_TOKEN"]
DATABASE_URL = os.environ["DATABASE_URL"]
ADMIN_IDS = {int(x) for x in os.environ.get("ADMIN_IDS", "").replace(" ", "").split(",") if x}
PORT = int(os.environ.get("PORT", "10000"))
IST = ZoneInfo("Asia/Kolkata")
MAX_NEGOTIATIONS = 3
AUTO_DELIVER_MIN = 60
FEATURES = {
    "doremon_enabled": True,
    "mst_enabled": True,
    "mst_mode": "automatic",
    "feature_palace_charge": False,
    "feature_negotiation": False,
    "feature_customer_regenerate_qr": False,
}
MST_MAX_CONCURRENCY = 0  # 0 = use all available authorized accounts
MST_TIMING_LIMITS = {
    "STEP_TIMEOUT": (10, 120),
    "VERIFY_TIMEOUT": (60, 900),
    "VERIFY_RETRY": (15, 120),
    "HOLD_MAX": (300, 3600),
}

db: asyncpg.Pool = None
STATE = {}           # customer ka chalu step
ADMIN_PENDING = {}   # admin ka agla text kis kaam ke liye hai
TASKS = set()
VERIFYING = set()
EXPIRY_CHECKING = set()
QR_PAYMENT_SECONDS = 300

SCHEMA = """
CREATE TABLE IF NOT EXISTS dm_users(id BIGINT PRIMARY KEY, name TEXT, joined TIMESTAMPTZ DEFAULT now());
CREATE TABLE IF NOT EXISTS dm_orders(
 id SERIAL PRIMARY KEY, user_id BIGINT, cart_link TEXT, addr_link TEXT, qty INT DEFAULT 1,
 screenshot_file_id TEXT, screenshot_is_document BOOLEAN DEFAULT FALSE,
 pending_qr_file_id TEXT, pending_qr_amount FLOAT8,
 pending_account_id TEXT, pending_bill_text TEXT, mst_account_id TEXT, mst_qr_message_id BIGINT,
 mst_bill_message_id BIGINT, mst_stage TEXT, mst_stage_at TIMESTAMPTZ,
 priority INT DEFAULT 0, status TEXT DEFAULT 'new', price FLOAT8, charge FLOAT8 DEFAULT 0,
 offer FLOAT8, quote_state TEXT DEFAULT 'none', neg_count INT DEFAULT 0, track TEXT, note TEXT,
 assigned TEXT, mst_order_id TEXT, created_at TIMESTAMPTZ DEFAULT now(), activated_at TIMESTAMPTZ, done_at TIMESTAMPTZ);
CREATE TABLE IF NOT EXISTS dm_events(id SERIAL PRIMARY KEY, order_id INT, ts TIMESTAMPTZ DEFAULT now(), text TEXT);
CREATE TABLE IF NOT EXISTS dm_tickets(id SERIAL PRIMARY KEY, user_id BIGINT, status TEXT DEFAULT 'open', created_at TIMESTAMPTZ DEFAULT now());
CREATE TABLE IF NOT EXISTS dm_reviews(user_id BIGINT PRIMARY KEY, stars INT, ts TIMESTAMPTZ DEFAULT now());
CREATE TABLE IF NOT EXISTS dm_settings(key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS dm_payment_attempts(
 id BIGSERIAL PRIMARY KEY, order_id BIGINT NOT NULL, user_id BIGINT NOT NULL,
 mst_account_id TEXT, status TEXT NOT NULL DEFAULT 'pending'
   CHECK(status IN ('sending','pending','paid','unpaid','review')),
 qr_sent_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 expires_at TIMESTAMPTZ NOT NULL,
 resolved_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS dm_payment_attempts_due_idx
 ON dm_payment_attempts(status, expires_at);
CREATE TABLE IF NOT EXISTS dm_customer_qr_guard(
 user_id BIGINT PRIMARY KEY, unpaid_count INT NOT NULL DEFAULT 0,
 ban_count INT NOT NULL DEFAULT 0, banned_until TIMESTAMPTZ,
 updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS dm_mst_account_qr_guard(
 account_id TEXT PRIMARY KEY, unpaid_count INT NOT NULL DEFAULT 0,
 ban_count INT NOT NULL DEFAULT 0, banned_until TIMESTAMPTZ,
 is_paused BOOLEAN NOT NULL DEFAULT FALSE, paused_at TIMESTAMPTZ,
 updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
ALTER TABLE dm_mst_account_qr_guard ADD COLUMN IF NOT EXISTS ban_count INT NOT NULL DEFAULT 0;
ALTER TABLE dm_mst_account_qr_guard ADD COLUMN IF NOT EXISTS banned_until TIMESTAMPTZ;
ALTER TABLE dm_orders ADD COLUMN IF NOT EXISTS screenshot_file_id TEXT;
ALTER TABLE dm_orders ADD COLUMN IF NOT EXISTS screenshot_is_document BOOLEAN DEFAULT FALSE;
ALTER TABLE dm_orders ADD COLUMN IF NOT EXISTS pending_qr_file_id TEXT;
ALTER TABLE dm_orders ADD COLUMN IF NOT EXISTS pending_qr_amount FLOAT8;
ALTER TABLE dm_orders ADD COLUMN IF NOT EXISTS pending_account_id TEXT;
ALTER TABLE dm_orders ADD COLUMN IF NOT EXISTS pending_bill_text TEXT;
ALTER TABLE dm_orders ADD COLUMN IF NOT EXISTS mst_account_id TEXT;
ALTER TABLE dm_orders ADD COLUMN IF NOT EXISTS mst_qr_message_id BIGINT;
ALTER TABLE dm_orders ADD COLUMN IF NOT EXISTS mst_bill_message_id BIGINT;
ALTER TABLE dm_orders ADD COLUMN IF NOT EXISTS mst_stage TEXT;
ALTER TABLE dm_orders ADD COLUMN IF NOT EXISTS mst_stage_at TIMESTAMPTZ;
"""

MENU = [
    ["🛒 New Order", "📦 My Orders"],
    ["💬 Support", "ℹ️ Help"],
]
KB = ReplyKeyboardMarkup(MENU, resize_keyboard=True, is_persistent=True)
ACTION = {
    "🛒 New Order": "new", "📦 My Orders": "mine",
    "💬 Support": "support", "ℹ️ Help": "help",
}
STATUS = {
    "new": "🟡 Pending", "processing": "⏳ Processing", "awaiting_mst_approval": "🛂 MST Approval", "awaiting_payment": "💳 Payment", "review": "⚠️ Manual Review",
    "active": "🟢 Active", "completed": "✅ Completed", "rejected": "❌ Rejected",
}


# ---------------- helpers ----------------
def num(x):
    return "-" if x is None else f"{x:g}"


def when(dt):
    return dt.astimezone(IST).strftime("%d-%b %H:%M")


def link(text, *hosts):
    for u in re.findall(r"https?://\S+", text or ""):
        if any(h in u for h in hosts):
            return u
    return None


def spawn(coro):
    async def run():
        try:
            await coro
        except Exception:
            log.exception("background task failed")
    t = asyncio.create_task(run())
    TASKS.add(t)
    t.add_done_callback(TASKS.discard)


def card(o):
    head = "🆕 New order" if o["status"] == "new" else "📋 Order"
    return (
        f"{head}\n"
        f"📦 Order #{o['id']}  {STATUS.get(o['status'], o['status'])}\n"
        f"👤 {o['user_id']}\n"
        f"📍 {o['addr_link']}\n"
        f"🛒 {o['cart_link']}\n"
        f"⭐ Priority: {o['priority']}\n"
        f"💰 MST amount: ₹{num(o['price'])}\n"
        f"📷 Screenshot: {'received' if o['screenshot_file_id'] else 'missing'}\n"
        f"🚚 {o['track'] or '-'}\n"
        f"📝 {o['note'] or '-'}\n"
        f"🕒 {when(o['created_at'])}"
    )


def admin_kb(o):
    i = o["id"]

    def b(t, a, *x):
        return Btn(t, callback_data=":".join(["a", a, str(i), *map(str, x)]))
    rows = []
    if o["status"] == "new":
        rows += [[b("✅ Accept", "acc"), b("❌ Reject", "rej")]]
        if FEATURES["feature_palace_charge"]:
            rows.append([b("💰 Set Charge", "chg")])
    elif o["status"] == "awaiting_mst_approval":
        rows += [[b("✅ Approve bill & generate QR", "mstapprove"), b("❌ Reject MST QR", "mstreject")]]
    elif o["status"] in ("awaiting_payment", "active"):
        rows.append([b("❌ Reject", "rej")])
    elif o["status"] == "review":
        rows.append([b("🛑 Cancel MST order", "rej")])
    rows += [
        [b("📝 Note", "note"), b("💬 Message user", "msg")],
        [b("🔼 Priority", "pri"), b("📜 History", "his")],
        [b("✏️ Edit", "edit"), b("👤 Assign", "asg")],
        [b("📍 Request address", "rqa"), b("🛒 Request new cart", "rqc")],
        [b("🗑 Delete", "del")],
    ]
    return Mk(rows)


def pay_kb(oid):
    row = [Btn("✅ Paid", callback_data=f"u:paid:{oid}")]
    if FEATURES["feature_customer_regenerate_qr"]:
        row.append(Btn("🔄 New QR", callback_data=f"u:newqr:{oid}"))
    return Mk([row, [Btn("❌ Cancel order", callback_data=f"u:cancel:{oid}")]])


async def order(oid):
    return await db.fetchrow("SELECT * FROM dm_orders WHERE id=$1", oid)


async def event(oid, text):
    await db.execute("INSERT INTO dm_events(order_id,text) VALUES($1,$2)", oid, text)


async def setting(key, default=None):
    v = await db.fetchval("SELECT value FROM dm_settings WHERE key=$1", key)
    return v if v is not None else default


async def customer_ban_until(uid):
    return await db.fetchval(
        "SELECT banned_until FROM dm_customer_qr_guard WHERE user_id=$1 AND banned_until > now()", uid
    )


async def register_qr_attempt(oid, uid, account_id):
    return await db.fetchval(
        """INSERT INTO dm_payment_attempts(order_id,user_id,mst_account_id,status,expires_at)
           VALUES($1,$2,$3,'sending',now()+interval '10 minutes') RETURNING id""",
        int(oid), int(uid), str(account_id or "unknown")
    )


async def activate_qr_attempt(attempt_id):
    await db.execute(
        "UPDATE dm_payment_attempts SET status='pending',qr_sent_at=now(),expires_at=now()+($2 * interval '1 second') WHERE id=$1 AND status='sending'",
        int(attempt_id), QR_PAYMENT_SECONDS
    )


async def review_qr_attempt(attempt_id):
    await db.execute(
        "UPDATE dm_payment_attempts SET status='review',resolved_at=now() WHERE id=$1 AND status='sending'",
        int(attempt_id)
    )


async def settle_unpaid_qr(attempt_id):
    """Atomically count one expired unpaid QR for customer and MST account."""
    async with db.acquire() as conn:
        async with conn.transaction():
            a = await conn.fetchrow(
                """UPDATE dm_payment_attempts SET status='unpaid',resolved_at=now()
                   WHERE id=$1 AND status='pending' AND expires_at<=now()
                   RETURNING user_id,mst_account_id,order_id""", int(attempt_id)
            )
            if not a:
                return None
            customer = await conn.fetchrow(
                """INSERT INTO dm_customer_qr_guard(user_id,unpaid_count)
                   VALUES($1,1) ON CONFLICT(user_id) DO UPDATE
                   SET unpaid_count=dm_customer_qr_guard.unpaid_count+1,updated_at=now()
                   RETURNING unpaid_count,ban_count""", a["user_id"]
            )
            banned_until = None
            if customer["unpaid_count"] >= 3:
                banned_until = await conn.fetchval(
                    """UPDATE dm_customer_qr_guard
                       SET unpaid_count=0,ban_count=ban_count+1,
                           banned_until=now()+make_interval(mins => (15 * power(2,ban_count))::int),
                           updated_at=now()
                       WHERE user_id=$1 RETURNING banned_until""", a["user_id"]
                )
            account_paused = False
            account_ban = None
            account_id = a["mst_account_id"]
            if account_id and account_id != "unknown":
                ar = await conn.fetchrow(
                    """INSERT INTO dm_mst_account_qr_guard(account_id,unpaid_count)
                       VALUES($1,1) ON CONFLICT(account_id) DO UPDATE
                       SET unpaid_count=dm_mst_account_qr_guard.unpaid_count+1,updated_at=now()
                       RETURNING unpaid_count,is_paused,ban_count""", account_id
                )
                if ar["unpaid_count"] >= 3 and not ar["is_paused"]:
                    account_ban = await conn.fetchrow(
                        """UPDATE dm_mst_account_qr_guard
                           SET is_paused=TRUE,paused_at=now(),
                               banned_until=now()+make_interval(mins => (15 * power(2,ban_count))::int),
                               ban_count=ban_count+1,unpaid_count=0,updated_at=now()
                           WHERE account_id=$1
                           RETURNING banned_until,ban_count,
                             GREATEST(1,CEIL(EXTRACT(EPOCH FROM (banned_until-now()))/60)::int) AS ban_minutes""", account_id
                    )
                    account_paused = True
            else:
                account_ban = None
            return {"user_id": a["user_id"], "order_id": a["order_id"],
                    "unpaid_count": customer["unpaid_count"], "banned_until": banned_until,
                    "account_id": account_id, "account_paused": account_paused,
                    "account_banned_until": account_ban["banned_until"] if account_ban else None,
                    "account_ban_count": account_ban["ban_count"] if account_ban else None,
                    "account_ban_minutes": account_ban["ban_minutes"] if account_ban else None}


async def verify_expired_qr(bot, attempt_id, oid):
    """Ask MST for the real outcome before counting an expired QR as unpaid."""
    try:
        result = await mst.confirm_payment(str(oid))
        if result.get("ok"):
            await db.execute("UPDATE dm_payment_attempts SET status='paid',resolved_at=now() WHERE order_id=$1 AND status IN ('sending','pending')", oid)
            await db.execute("UPDATE dm_orders SET status='active',track=$2,activated_at=now() WHERE id=$1 AND status='awaiting_payment'", oid, result.get("tracking_link"))
            o = await order(oid)
            if o:
                await event(oid, "MST auto-verification succeeded after the 5-minute customer payment window")
                await bot.send_message(o["user_id"], f"✅ Payment verified automatically! Order #{oid}\n🚚 Tracking: {result.get('tracking_link')}", disable_web_page_preview=True)
                await notify_admins(bot, "🟢 Payment auto-verified\n" + card(o), admin_kb(o))
            return
        if result.get("error") == "expired":
            attempt = await db.fetchval(
                """UPDATE dm_payment_attempts SET expires_at=LEAST(expires_at,now())
                   WHERE id=$1 AND status='pending' RETURNING id""", int(attempt_id)
            )
            outcome = await settle_unpaid_qr(attempt) if attempt else None
            if outcome:
                uid = outcome["user_id"]
                if outcome["account_paused"]:
                    await mst.block_account(outcome["account_id"])
                    # Close the expired unpaid MST order so the account can be safely restored after its ban.
                    try:
                        await mst.cancel_order(str(oid))
                    except Exception:
                        log.exception("Could not close expired MST order %s during account ban", oid)
                    ban_mins = outcome["account_ban_minutes"]
                    await notify_admins(bot, f"🚫 MST account {outcome['account_id']} temporarily banned for {ban_mins} minutes after 3 confirmed unpaid QR sessions (ban level {outcome['account_ban_count']}). It will be restored automatically.")
                if outcome["banned_until"]:
                    await bot.send_message(uid, "⛔ 3 unpaid QR attempts ho gaye. Temporary ban active hai; repeat violations par duration double hoti hai.")
                    await notify_admins(bot, f"⛔ Customer {uid} temporarily banned after 3 unpaid QR sessions.")
                else:
                    await bot.send_message(uid, f"⚠️ Unpaid QR warning {outcome['unpaid_count']}/3. MST confirmed that the QR expired without payment.")
                    await notify_admins(bot, f"⚠️ Unpaid QR | User {uid} | Order #{oid} | Customer {outcome['unpaid_count']}/3 | MST {outcome['account_id']}")
            return
        await db.execute("UPDATE dm_payment_attempts SET status='review',resolved_at=now() WHERE id=$1 AND status='pending'", int(attempt_id))
        await notify_admins(bot, f"⚠️ Order #{oid}: MST payment outcome ambiguous after QR expiry. Attempt quarantined; no automatic new QR.")
    except Exception as e:
        await db.execute("UPDATE dm_payment_attempts SET status='review',resolved_at=now() WHERE id=$1 AND status='pending'", int(attempt_id))
        await notify_admins(bot, f"⚠️ Order #{oid}: QR expiry verification failed; manual review required, no automatic retry: {e}")
    finally:
        VERIFYING.discard(oid)
        EXPIRY_CHECKING.discard(oid)


async def qr_expiry_worker(bot):
    while True:
        try:
            rows = await db.fetch(
                """SELECT id,order_id FROM dm_payment_attempts
                   WHERE status='pending' AND expires_at<=now()
                   ORDER BY expires_at LIMIT 50"""
            )
            for row in rows:
                oid = int(row["order_id"])
                if oid in VERIFYING or oid in EXPIRY_CHECKING:
                    continue
                EXPIRY_CHECKING.add(oid)
                VERIFYING.add(oid)
                spawn(verify_expired_qr(bot, int(row["id"]), oid))
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("QR expiry worker error")
        await asyncio.sleep(5)


async def mst_account_ban_worker(bot):
    """Automatically restore MST accounts when their escalating temporary ban expires."""
    while True:
        try:
            rows = await db.fetch(
                """SELECT account_id,banned_until,ban_count FROM dm_mst_account_qr_guard
                   WHERE is_paused=TRUE AND banned_until IS NOT NULL AND banned_until<=now()
                   ORDER BY banned_until LIMIT 20"""
            )
            for row in rows:
                account_id = row["account_id"]
                try:
                    await mst.unblock_account(account_id)
                    await db.execute(
                        """UPDATE dm_mst_account_qr_guard
                           SET is_paused=FALSE,unpaid_count=0,banned_until=NULL,paused_at=NULL,updated_at=now()
                           WHERE account_id=$1 AND is_paused=TRUE AND banned_until<=now()""",
                        account_id
                    )
                    await notify_admins(bot, f"✅ MST account {account_id} ka temporary ban expire ho gaya; account pool me restore kar diya.")
                except Exception as e:
                    log.warning("MST account %s auto-unpause pending: %s", account_id, e)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("MST temporary-ban worker error")
        await asyncio.sleep(15)


async def put_setting(key, value):
    await db.execute("INSERT INTO dm_settings(key,value) VALUES($1,$2) ON CONFLICT(key) DO UPDATE SET value=$2", key, value)


async def rating():
    r = await db.fetchrow("SELECT COALESCE(AVG(stars),0) a, COUNT(*) n FROM dm_reviews")
    return float(r["a"]), r["n"]


async def notify_admins(bot, text, kb=None):
    for a in ADMIN_IDS:
        try:
            await bot.send_message(a, text, reply_markup=kb, disable_web_page_preview=True)
        except Exception:
            log.warning("admin %s ko message nahi gaya", a)

async def notify_admin_order(bot, o):
    photo_id = o["screenshot_file_id"]
    for admin_id in ADMIN_IDS:
        try:
            if o["screenshot_is_document"]:
                await bot.send_document(admin_id, photo_id, caption=card(o), reply_markup=admin_kb(o))
            else:
                await bot.send_photo(admin_id, photo_id, caption=card(o), reply_markup=admin_kb(o))
        except Exception:
            log.exception("Could not deliver order screenshot to admin %s", admin_id)



async def refresh(q, oid):
    o = await order(oid)
    if not o:
        return
    try:
        await q.edit_message_text(card(o), reply_markup=admin_kb(o), disable_web_page_preview=True)
    except BadRequest:
        pass


# ---------------- customer: start + menu ----------------
async def start(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    u = update.effective_user
    await db.execute("INSERT INTO dm_users(id,name) VALUES($1,$2) ON CONFLICT DO NOTHING", u.id, u.full_name)
    avg, n = await rating()
    await update.message.reply_text(
        f"👋 Swiggy Palace me swagat hai!\n⭐ {avg:.1f}/5  ({n} reviews)\n\nNiche se option chuno 👇", reply_markup=KB)


async def menu_action(update, ctx, act):
    m = update.message
    uid = m.from_user.id
    if act == "new":
        if not FEATURES["doremon_enabled"]:
            return await m.reply_text("⏸️ Order service abhi temporarily paused hai.")
        banned = await customer_ban_until(uid)
        if banned:
            mins = max(1, int((banned - datetime.now(banned.tzinfo)).total_seconds() // 60))
            return await m.reply_text(f"⛔ Temporary ban active hai. Lagbhag {mins} minute baad naya order try karein.")
    if act == "cancel":
        STATE.pop(uid, None)
        ADMIN_PENDING.pop(uid, None)
        return await m.reply_text("❌ Cancel ho gaya. Menu se naya option chuno.", reply_markup=KB)
    STATE.pop(uid, None)
    ADMIN_PENDING.pop(uid, None)
    if act == "new":
        STATE[uid] = {"s": "cart"}
        return await m.reply_text("🛒 Apna *Swiggy Group Cart link* bhejo\n(https://swig.gy/gc/...)", parse_mode="Markdown")
    if act in ("mine", "hist"):
        sts = ("new", "processing", "awaiting_payment", "active") if act == "mine" else ("completed", "rejected")
        rows = await db.fetch("SELECT * FROM dm_orders WHERE user_id=$1 AND status=ANY($2) ORDER BY id DESC LIMIT 10", uid, list(sts))
        if not rows:
            return await m.reply_text("Koi order nahi mila.")
        out = [f"#{o['id']}  {STATUS[o['status']]}  ₹{num(o['price'])}" + (f"\n🚚 {o['track']}" if o["track"] else "") for o in rows]
        return await m.reply_text("\n\n".join(out), disable_web_page_preview=True)
    if act == "offer":
        return await m.reply_text("🎁 " + await setting("offer", "Aaj ka offer abhi set nahi hua."),
                                  reply_markup=Mk([[Btn("🔄 Refresh", callback_data="u:offer:0")]]))
    if act == "support":
        tk = await db.fetchrow("SELECT id FROM dm_tickets WHERE user_id=$1 AND status='open'", uid)
        if tk:
            return await m.reply_text("🎫 Aapka ticket already open hai. Seedha yahin message likho, admin reply karega.")
        tid = await db.fetchval("INSERT INTO dm_tickets(user_id) VALUES($1) RETURNING id", uid)
        await notify_admins(ctx.bot, f"🎫 Naya ticket #{tid} from {uid}")
        return await m.reply_text("🎫 Ticket khul gaya. Apni problem yahin likho.",
                                  reply_markup=Mk([[Btn("🔒 Ticket band karo", callback_data=f"u:tclose:{tid}")]]))
    if act == "rate":
        avg, n = await rating()
        return await m.reply_text(f"⭐ Abhi rating: {avg:.1f}/5 ({n} reviews)\nApni rating do:",
                                  reply_markup=Mk([[Btn("⭐" * i, callback_data=f"u:rate:{i}") for i in (1, 2, 3)],
                                                   [Btn("⭐" * i, callback_data=f"u:rate:{i}") for i in (4, 5)]]))
    if act == "tip":
        fid = await setting("palace_qr")
        if fid:
            return await m.reply_photo(fid, caption="💝 Tip dene ke liye scan karo. Shukriya!")
        return await m.reply_text("💝 Tip ka QR abhi set nahi hai.")
    if act == "contact":
        return await m.reply_text("📞 " + await setting("contact", "Admin se support option se baat karo."))
    if act == "help":
        return await m.reply_text(await setting("help", "ℹ️ New Order dabao, cart link + address link bhejo. Admin accept karega, phir QR milega, pay karke Paid dabao."))
    if act == "admin":
        if m.from_user.id not in ADMIN_IDS:
            return await m.reply_text("Sirf admin ke liye.")
        return await m.reply_text("🛠 Admin Panel", reply_markup=await panel_kb())


# ---------------- text router ----------------
async def on_text(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    m = update.message
    uid = m.from_user.id
    t = (m.text or "").strip()
    act = ACTION.get(t)
    if act:
        return await menu_action(update, ctx, act)
    if uid in ADMIN_PENDING:
        return await admin_input(update, ctx, ADMIN_PENDING.pop(uid), t)
    if uid in STATE:
        return await user_input(update, ctx, uid, t)
    tk = await db.fetchrow("SELECT id FROM dm_tickets WHERE user_id=$1 AND status='open'", uid)
    if tk:
        await notify_admins(ctx.bot, f"🎫 #{tk['id']} | {uid}:\n{t}",
                            Mk([[Btn("↩️ Reply", callback_data=f"a:tre:{uid}"), Btn("🔒 Close", callback_data=f"a:tcl:{tk['id']}")]]))
        return await m.reply_text("✅ Admin ko bhej diya.")
    await m.reply_text("Menu se option chuno 👇", reply_markup=KB)


async def user_input(update, ctx, uid, t):
    m = update.message
    st = STATE[uid]
    s = st["s"]
    if s == "cart":
        u = link(t, "swig.gy", "/gc/")
        if not u:
            return await m.reply_text("❌ Ye Swiggy group cart link nahi lag raha. Dubara bhejo (https://swig.gy/gc/...)")
        STATE[uid] = {"s": "addr", "cart": u}
        return await m.reply_text("📍 Ab *Swiggy Address link* bhejo\n(https://swiggy.onelink.me/...)", parse_mode="Markdown")
    if s == "addr":
        u = link(t, "onelink", "swiggy")
        if not u:
            return await m.reply_text("❌ Ye address link nahi lag raha. Dubara bhejo.")
        STATE[uid] = {"s": "photo", "cart": st["cart"], "addr": u}
        return await m.reply_text("📷 Ab cart ka screenshot/photo bhejo. Quantity option nahi hai; order details admin ko mil jayengi.")
    if s == "photo":
        return await m.reply_text("📷 Order submit karne ke liye screenshot photo bhejo.")
    if s == "reqf":
        field = st["f"]
        u = link(t, "swig.gy", "/gc/") if field == "cart_link" else link(t, "onelink", "swiggy")
        if not u:
            return await m.reply_text("❌ Sahi link bhejo.")
        STATE.pop(uid)
        await db.execute(f"UPDATE dm_orders SET {field}=$2 WHERE id=$1", st["oid"], u)
        await event(st["oid"], f"Customer ne {field} update kiya")
        o = await order(st["oid"])
        await notify_admins(ctx.bot, "🔄 Customer ne link update kiya:\n" + card(o), admin_kb(o))
        return await m.reply_text("✅ Update ho gaya.")


# ---------------- admin text input ----------------
async def admin_input(update, ctx, pend, t):
    m = update.message
    bot = ctx.bot
    kind = pend[0]
    if kind in ("charge", "note", "msg", "asg", "edit"):
        oid = pend[1]
        o = await order(oid)
        if not o:
            return await m.reply_text("Order nahi mila.")
        if kind == "charge":
            if not FEATURES["feature_palace_charge"]:
                return await m.reply_text("Palace charge feature admin panel se OFF hai.")
            try:
                x = float(t)
            except ValueError:
                return await m.reply_text("Number bhejo, jaise 20")
            await db.execute("UPDATE dm_orders SET charge=$2, offer=NULL, quote_state=$3 WHERE id=$1", oid, x, "quoted" if x > 0 else "agreed")
            await event(oid, f"Palace charge ₹{x:g} set")
            if x > 0:
                n = o["neg_count"]
                rows = [[Btn("✅ Agree", callback_data=f"u:agree:{oid}")]]
                if n < MAX_NEGOTIATIONS:
                    rows[0].append(Btn("🤝 Negotiate", callback_data=f"u:neg:{oid}"))
                rows.append([Btn("❌ Cancel order", callback_data=f"u:cancel:{oid}")])
                await bot.send_message(o["user_id"],
                                       f"💰 Order #{oid}: Palace charge ₹{x:g}\n(Swiggy ka bill alag hai, wo QR me dikhega.)",
                                       reply_markup=Mk(rows))
        elif kind == "note":
            await db.execute("UPDATE dm_orders SET note=$2 WHERE id=$1", oid, t)
        elif kind == "msg":
            await bot.send_message(o["user_id"], f"📩 Admin (Order #{oid}):\n{t}")
        elif kind == "asg":
            await db.execute("UPDATE dm_orders SET assigned=$2 WHERE id=$1", oid, t)
            await event(oid, f"Assigned: {t}")
        elif kind == "edit":
            f = pend[2]
            if f == "qty":
                if not t.isdigit():
                    return await m.reply_text("Number bhejo.")
                await db.execute("UPDATE dm_orders SET qty=$2 WHERE id=$1", oid, int(t))
            else:
                await db.execute(f"UPDATE dm_orders SET {'cart_link' if f == 'cart' else 'addr_link'}=$2 WHERE id=$1", oid, t)
            await event(oid, f"Edit {f}")
        o = await order(oid)
        return await m.reply_text(card(o), reply_markup=admin_kb(o), disable_web_page_preview=True)
    if kind == "treply":
        await bot.send_message(pend[1], f"👨‍💼 Admin:\n{t}")
        return await m.reply_text("✅ Bhej diya.")
    if kind == "bcast":
        ids = [r["id"] for r in await db.fetch("SELECT id FROM dm_users")]
        ok = 0
        for i in ids:
            try:
                await bot.send_message(i, t)
                ok += 1
            except Exception:
                pass
            await asyncio.sleep(0.05)
        return await m.reply_text(f"📢 {ok}/{len(ids)} users ko gaya.")
    if kind == "setting":
        await put_setting(pend[1], t)
        return await m.reply_text("✅ Save ho gaya.")
    if kind == "mst_concurrency":
        global MST_MAX_CONCURRENCY
        try:
            value = int(t)
        except ValueError:
            return await m.reply_text("0 se 20 ke beech integer bhejo.")
        if not 0 <= value <= 20:
            return await m.reply_text("Allowed range 0-20 hai.")
        MST_MAX_CONCURRENCY = value
        mst.MAX_CONCURRENT_ORDERS = value
        await put_setting("mst_max_concurrency", str(value))
        return await m.reply_text(f"✅ MST max concurrency {value or 'Auto'} save ho gaya. Naya worker count next service restart par apply hoga.")
    if kind == "mst_timeout":
        key = pend[1]
        low, high = MST_TIMING_LIMITS[key]
        try:
            value = int(t)
        except ValueError:
            return await m.reply_text(f"{low}-{high} ke beech integer seconds bhejo.")
        if not low <= value <= high:
            return await m.reply_text(f"Allowed range {low}-{high} seconds hai.")
        setattr(mst, key, value)
        await put_setting("mst_" + key.lower(), str(value))
        return await m.reply_text(f"✅ {key} = {value} seconds save ho gaya. Existing active sessions par timer change nahi hoga.")
    if kind == "qr":
        ADMIN_PENDING[m.from_user.id] = pend
        return await m.reply_text("QR ki *photo* bhejo (text nahi).", parse_mode="Markdown")


async def on_photo(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    m = update.message
    uid = m.from_user.id
    media_file_id = m.photo[-1].file_id if m.photo else (m.document.file_id if m.document else None)
    if uid in ADMIN_IDS and ADMIN_PENDING.get(uid, ("",))[0] == "qr":
        if not m.photo:
            return await m.reply_text("Palace QR ko photo ke roop me bhejo.")
        ADMIN_PENDING.pop(uid)
        await put_setting("palace_qr", m.photo[-1].file_id)
        await m.reply_text("✅ Palace QR save ho gaya.")
        return
    if uid in STATE and STATE[uid].get("s") == "photo":
        st = STATE.pop(uid)
        banned = await customer_ban_until(uid)
        if banned:
            mins = max(1, int((banned - datetime.now(banned.tzinfo)).total_seconds() // 60))
            await m.reply_text(f"⛔ Temporary ban active hai. {mins} minute baad naya order try karein.")
            return
        dup = await db.fetchval(
            "SELECT id FROM dm_orders WHERE user_id=$1 AND cart_link=$2 AND status IN ('new','processing','awaiting_mst_approval','awaiting_payment','active','review')",
            uid, st["cart"])
        if dup:
            await m.reply_text(f"⚠️ Ye cart ka order #{dup} pehle se chal raha hai.")
            return
        o = await db.fetchrow(
            "INSERT INTO dm_orders(user_id,cart_link,addr_link,qty,screenshot_file_id,screenshot_is_document) VALUES($1,$2,$3,1,$4,$5) RETURNING *",
            uid, st["cart"], st["addr"], media_file_id, bool(m.document))
        await event(o["id"], "Cart, address aur screenshot receive hua")
        await notify_admin_order(ctx.bot, o)
        await m.reply_text(f"✅ Order #{o['id']} submit ho gaya. Admin review/accept karega.", reply_markup=KB)


# ---------------- callbacks ----------------
async def cb(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    p = q.data.split(":")
    if p[0] in ("a", "p"):
        if q.from_user.id not in ADMIN_IDS:
            return await q.message.reply_text("Sirf admin ke liye.")
        return await (admin_cb if p[0] == "a" else panel_cb)(q, ctx, p)
    return await user_cb(q, ctx, p)


async def admin_cb(q, ctx, p):
    act = p[1]
    bot = ctx.bot
    aid = q.from_user.id
    if act == "tre":
        ADMIN_PENDING[aid] = ("treply", int(p[2]))
        return await q.message.reply_text("Reply likho:")
    if act == "tcl":
        tid = int(p[2])
        r = await db.fetchrow("UPDATE dm_tickets SET status='closed' WHERE id=$1 RETURNING user_id", tid)
        if r:
            await bot.send_message(r["user_id"], "🔒 Aapka ticket band kar diya gaya.")
        return await q.message.reply_text(f"Ticket #{tid} band.")
    oid = int(p[2])
    o = await order(oid)
    if not o:
        return await q.message.reply_text("Order nahi mila.")
    if act == "acc":
        if not FEATURES["doremon_enabled"]:
            return await q.message.reply_text("Doremon order service paused hai.")
        if not FEATURES["mst_enabled"]:
            return await q.message.reply_text("MST integration paused hai; order accept nahi ho sakta.")
        r = await db.fetchrow("UPDATE dm_orders SET status='processing' WHERE id=$1 AND status='new' RETURNING *", oid)
        if not r:
            return await q.message.reply_text("Ye order ab 'new' nahi hai.")
        await event(oid, f"Accepted by {aid}")
        await refresh(q, oid)
        spawn(run_accept(bot, oid))
    elif act == "mstapprove":
        if not FEATURES["mst_enabled"]:
            return await q.message.reply_text("MST integration paused hai; QR approval abhi disabled hai.")
        if o["status"] != "awaiting_mst_approval" or o["mst_stage"] != "bill":
            return await q.message.reply_text("Pending MST bill approval nahi mila.")
        if str(oid) not in mst.session_pool_status().get("active_order_keys", []):
            return await q.message.reply_text("MST bill session active nahi hai. Restart recovery/manual review complete hone tak QR generate mat karo.")
        locked = await db.fetchrow(
            "UPDATE dm_orders SET status='processing' WHERE id=$1 AND status='awaiting_mst_approval' AND mst_stage='bill' RETURNING id",
            oid)
        if not locked:
            return await q.message.reply_text("Ye bill pehle hi process ho raha hai ya manual review me chala gaya.")
        attempt_id = None
        try:
            info = await mst.generate_qr(str(oid))
            price = float(str(info.get("amount") or o["price"]).replace(",", ""))
            attempt_id = await register_qr_attempt(oid, o["user_id"], info.get("account_id"))
            await db.execute(
                "UPDATE dm_orders SET mst_qr_message_id=$2,mst_stage='qr',mst_stage_at=now(),price=$3 WHERE id=$1 AND status='awaiting_mst_approval'",
                oid, info.get("qr_message_id"), price)
            await bot.send_photo(
                o["user_id"], info["qr_bytes"],
                caption=f"🛒 Order #{oid}\n💰 Swiggy amount: ₹{num(price)}\nQR scan karke 5 minutes ke andar pay karo, phir ✅ Paid dabao.",
                reply_markup=pay_kb(oid))
            await db.execute(
                """UPDATE dm_orders SET status='awaiting_payment',pending_qr_file_id=NULL,
                   pending_qr_amount=NULL,pending_account_id=NULL,pending_bill_text=NULL
                   WHERE id=$1 AND status='processing'""", oid)
            await activate_qr_attempt(attempt_id)
            await event(oid, f"MST QR generated after manual admin approval by {aid} and delivered")
            await q.message.reply_text(f"✅ Order #{oid}: fresh QR customer ko bhej diya. Customer ko ab poore 5 minutes milenge.")
            await refresh(q, oid)
        except Exception as e:
            if attempt_id is not None:
                await review_qr_attempt(attempt_id)
            await db.execute("UPDATE dm_orders SET status='review' WHERE id=$1 AND status='processing'", oid)
            await event(oid, f"Manual approval/QR delivery uncertain; manual review required: {e}")
            await notify_admins(bot, f"⚠️ Order #{oid}: manual approval ke baad QR generation/delivery uncertain. Further QR disabled; manual review required.")
            return await q.message.reply_text(f"⚠️ QR safe tarike se deliver nahi hua; Order #{oid} manual review me hai.")
    elif act == "mstreject":
        if o["status"] != "awaiting_mst_approval":
            return await q.message.reply_text("Order manual approval stage me nahi hai.")
        if str(oid) not in mst.session_pool_status().get("active_order_keys", []):
            return await q.message.reply_text("MST session active nahi hai; safe cancel confirm nahi kar sakte. Manual reconciliation required.")
        locked = await db.fetchrow(
            "UPDATE dm_orders SET status='rejected',done_at=now() WHERE id=$1 AND status='awaiting_mst_approval' RETURNING id",
            oid)
        if not locked:
            return await q.message.reply_text("Order already process ho raha hai.")
        try:
            cancelled = await mst.cancel_order(str(oid))
            if not cancelled:
                raise RuntimeError("MST session disappeared before cancellation")
        except Exception as e:
            await db.execute("UPDATE dm_orders SET status='review' WHERE id=$1 AND status='rejected'", oid)
            await notify_admins(bot, f"⚠️ Order #{oid}: MST cancel confirm nahi hua; manual review karein: {e}")
            return await q.message.reply_text("MST cancel confirm nahi hua; order manual review me hai.")
        await event(oid, f"MST QR rejected by admin {aid}")
        await bot.send_message(o["user_id"], f"❌ Order #{oid} admin ne reject kar diya.")
        await refresh(q, oid)
    elif act == "rej":
        if oid in VERIFYING:
            return await q.message.reply_text("⏳ Order par payment/QR operation chal raha hai. Complete hone dein.")
        if o["status"] == "review" and str(oid) not in mst.session_pool_status().get("active_order_keys", []):
            return await q.message.reply_text("MST session active nahi hai. External order cancel confirm kiye bina status reject nahi kar sakte; manual reconciliation required.")
        ok = await finish_reject(bot, oid, "Admin ne reject kiya")
        if not ok:
            return await q.message.reply_text("MST cancellation confirm nahi hua. Order manual review me rakha gaya hai.")
        await refresh(q, oid)
    elif act == "chg":
        if not FEATURES["feature_palace_charge"]:
            return await q.message.reply_text("Palace charge feature OFF hai. Admin panel se enable karein.")
        ADMIN_PENDING[aid] = ("charge", oid)
        await q.message.reply_text(f"Order #{oid} ke liye Palace charge (₹) bhejo (0 = free):")
    elif act == "oacc":
        if not FEATURES["feature_negotiation"]:
            return await q.message.reply_text("Negotiation feature OFF hai.")
        await db.execute("UPDATE dm_orders SET charge=offer, quote_state='agreed' WHERE id=$1", oid)
        await event(oid, "Offer accept, charge agreed")
        await bot.send_message(o["user_id"], f"✅ Order #{oid}: Palace charge ₹{num(o['offer'])} pakka. Admin ab order accept karega.")
        await refresh(q, oid)
    elif act == "orej":
        if not FEATURES["feature_negotiation"]:
            return await q.message.reply_text("Negotiation feature OFF hai.")
        await db.execute("UPDATE dm_orders SET quote_state='quoted', offer=NULL WHERE id=$1", oid)
        rows = [[Btn("✅ Agree", callback_data=f"u:agree:{oid}")]]
        if o["neg_count"] < MAX_NEGOTIATIONS:
            rows[0].append(Btn("🤝 Negotiate", callback_data=f"u:neg:{oid}"))
        await bot.send_message(o["user_id"], f"Order #{oid}: admin ne offer reject kiya. Palace charge ₹{num(o['charge'])} hi hai.", reply_markup=Mk(rows))
        await refresh(q, oid)
    elif act == "ocnt":
        if not FEATURES["feature_negotiation"]:
            return await q.message.reply_text("Negotiation feature OFF hai.")
        ADMIN_PENDING[aid] = ("charge", oid)
        await q.message.reply_text("Naya counter charge (₹) bhejo:")
    elif act == "note":
        ADMIN_PENDING[aid] = ("note", oid)
        await q.message.reply_text("Note likho:")
    elif act == "msg":
        ADMIN_PENDING[aid] = ("msg", oid)
        await q.message.reply_text("Customer ko kya message bhejna hai?")
    elif act == "asg":
        ADMIN_PENDING[aid] = ("asg", oid)
        await q.message.reply_text("Kisko assign karna hai? (naam/ID)")
    elif act == "pri":
        await db.execute("UPDATE dm_orders SET priority=(priority+1)%4 WHERE id=$1", oid)
        await refresh(q, oid)
    elif act == "his":
        rows = await db.fetch("SELECT ts,text FROM dm_events WHERE order_id=$1 ORDER BY id", oid)
        txt = "\n".join(f"{when(r['ts'])}  {r['text']}" for r in rows) or "Koi history nahi."
        extra = f"\n\nAssigned: {o['assigned']}" if o["assigned"] else ""
        await q.message.reply_text(f"📜 Order #{oid}\n{txt}{extra}")
    elif act == "edit":
        await q.message.reply_text("Kya edit karna hai?", reply_markup=Mk([[
            Btn("🛒 Cart", callback_data=f"a:ef:{oid}:cart"),
            Btn("📍 Address", callback_data=f"a:ef:{oid}:addr")]]))
    elif act == "ef":
        ADMIN_PENDING[aid] = ("edit", oid, p[3])
        await q.message.reply_text("Nayi value bhejo:")
    elif act in ("rqa", "rqc"):
        f = "addr_link" if act == "rqa" else "cart_link"
        STATE[o["user_id"]] = {"s": "reqf", "f": f, "oid": oid}
        await bot.send_message(o["user_id"], f"Order #{oid}: admin ko {'naya address link' if act == 'rqa' else 'naya cart link'} chahiye. Abhi bhejo:")
        await q.message.reply_text("✅ Customer ko request bhej di.")
    elif act == "del":
        if len(p) > 3 and p[3] == "y":
            try:
                await mst.cancel_order(str(oid))
            except Exception:
                pass
            await db.execute("DELETE FROM dm_events WHERE order_id=$1", oid)
            await db.execute("DELETE FROM dm_orders WHERE id=$1", oid)
            await q.edit_message_text(f"🗑 Order #{oid} delete ho gaya.")
        else:
            await q.message.reply_text(f"Order #{oid} pakka delete karna hai?",
                                       reply_markup=Mk([[Btn("Haan delete", callback_data=f"a:del:{oid}:y")]]))


async def finish_reject(bot, oid, reason):
    o = await order(oid)
    if not o or o["status"] in ("completed", "rejected"):
        return False
    protected = o["status"] in ("awaiting_mst_approval", "awaiting_payment", "active", "review")
    if protected and str(oid) not in mst.session_pool_status().get("active_order_keys", []):
        return False
    if str(oid) in mst.session_pool_status().get("active_order_keys", []):
        try:
            cancelled = await mst.cancel_order(str(oid))
            if not cancelled:
                raise RuntimeError("MST session disappeared before cancellation")
        except Exception as e:
            await db.execute("UPDATE dm_orders SET status='review' WHERE id=$1", oid)
            await event(oid, f"MST cancellation uncertain; manual review required: {e}")
            await notify_admins(bot, f"⚠️ Order #{oid}: MST cancellation could not be confirmed; moved to manual review.")
            return False
    await db.execute("UPDATE dm_orders SET status='rejected', done_at=now() WHERE id=$1", oid)
    await event(oid, reason)
    try:
        await bot.send_message(o["user_id"], f"❌ Order #{oid} reject/cancel ho gaya.")
    except Exception:
        pass
    return True


async def run_accept(bot, oid):
    """Persist the accepted order in PostgreSQL; worker handles MST interaction."""
    try:
        job = await queue.enqueue_job(db, oid)
        await event(oid, f"MST queue status: {job['status']}")
        await notify_admins(bot, f"📥 Order #{oid} queue me add ho gaya. Position/status: {job['status']}")
    except Exception as e:
        log.exception("Could not enqueue accepted order %s", oid)
        await db.execute("UPDATE dm_orders SET status='new' WHERE id=$1 AND status='processing'", oid)
        await event(oid, f"Queue error: {e}")
        await notify_admins(bot, f"⚠️ Order #{oid} queue me add nahi hua: {e}")


async def process_mst_job(bot, job, worker_id, reserved_client=None):
    oid = int(job["order_id"])
    try:
        o = await order(oid)
        if not o or o["status"] != "processing":
            await queue.fail_job(db, job["id"], worker_id, "Order missing or no longer processing")
            if reserved_client is not None:
                await mst.release_reserved_account(reserved_client)
                reserved_client = None
            return
        mode = FEATURES["mst_mode"]
        info = await mst.start_order(
            str(oid), o["cart_link"], o["addr_link"],
            reserved_client=reserved_client, manual_approval=(mode == "manual"))
        reserved_client = None  # active MstSession now owns the account lease
        try:
            price = float(str(info["amount"]).replace(",", ""))
        except (TypeError, ValueError):
            raise RuntimeError("MST payable amount could not be parsed; manual review required")
        if mode == "manual":
            if not ADMIN_IDS:
                raise RuntimeError("Manual Approval mode requires at least one ADMIN_ID")
            caption = (f"🛂 Manual approval required | Order #{oid}\n"
                       f"💰 Swiggy amount: ₹{num(price)}\n"
                       f"🧾 MST bill:\n{(info.get('bill_text') or '')[:2500]}")
            delivered = 0
            for admin_id in ADMIN_IDS:
                try:
                    await bot.send_message(admin_id, caption)
                    delivered += 1
                except Exception:
                    log.exception("Could not send MST bill for approval to admin %s", admin_id)
            if not delivered:
                raise RuntimeError("MST bill could not be delivered to any admin")
            await db.execute(
                """UPDATE dm_orders SET status='awaiting_mst_approval',price=$2,mst_order_id=$3,
                   mst_account_id=$4,mst_bill_message_id=$5,mst_stage='bill',mst_stage_at=now()
                   WHERE id=$1 AND status='processing'""",
                oid, price, info.get("order_id"), info.get("account_id"), info.get("bill_message_id"))
            controls = Mk([[Btn("✅ Approve & generate QR", callback_data=f"a:mstapprove:{oid}"),
                            Btn("❌ Reject MST order", callback_data=f"a:mstreject:{oid}")]])
            await notify_admins(bot, f"🛂 Order #{oid}: bill ready; admin approval is required before QR generation.", controls)
            await event(oid, f"MST bill prepared; waiting for admin approval; ₹{num(price)}")
            await queue.complete_job(db, job["id"], worker_id)
            return

        await db.execute(
            """UPDATE dm_orders SET price=$2,mst_order_id=$3,mst_account_id=$4,
               mst_qr_message_id=$5,mst_stage='qr',mst_stage_at=now() WHERE id=$1 AND status='processing'""",
            oid, price, info.get("order_id"), info.get("account_id"), info.get("qr_message_id"))
        await event(oid, f"MST QR generated, Swiggy ₹{num(price)}; mode={mode}")
        attempt_id = await register_qr_attempt(oid, o["user_id"], info.get("account_id"))
        try:
            await bot.send_photo(o["user_id"], info["qr_bytes"],
                caption=f"🛒 Order #{oid}\n💰 Swiggy amount: ₹{num(price)}\nQR scan karke 5 minutes ke andar pay karo, phir ✅ Paid dabao.",
                reply_markup=pay_kb(oid))
        except Exception:
            await review_qr_attempt(attempt_id)
            raise
        await db.execute("UPDATE dm_orders SET status='awaiting_payment' WHERE id=$1 AND status='processing'", oid)
        await activate_qr_attempt(attempt_id)
        charge = (o["charge"] or 0) if FEATURES["feature_palace_charge"] else 0
        fid = await setting("palace_qr")
        if charge > 0:
            if fid:
                await bot.send_photo(o["user_id"], fid, caption=f"💝 Palace charge: ₹{num(charge)}\nIsko is QR par pay karo.")
            else:
                await bot.send_message(o["user_id"], f"💝 Palace charge ₹{num(charge)} admin ko alag se pay karna hai.")
        await queue.complete_job(db, job["id"], worker_id)
        await notify_admins(bot, f"✅ Order #{oid}: QR customer ko bhej diya. Swiggy ₹{num(price)}")
    except Exception as e:
        if reserved_client is not None:
            await mst.release_reserved_account(reserved_client)
        log.exception("MST queue job failed for order %s", oid)
        # Do not blindly retry after MST may have created an order/QR: that could duplicate it.
        await queue.fail_job(db, job["id"], worker_id, str(e))
        await db.execute("UPDATE dm_orders SET status='review' WHERE id=$1 AND status='processing'", oid)
        await event(oid, f"MST worker error (manual review required): {e}")
        await notify_admins(bot, f"⚠️ Order #{oid} worker error; duplicate MST order se bachne ke liye auto-retry nahi kiya. Manual review zaroori hai: {e}")


async def mst_queue_worker(bot, worker_id):
    """Reserve a real MST account before claiming a durable job."""
    while True:
        reserved_client = None
        try:
            if not FEATURES["mst_enabled"]:
                await asyncio.sleep(3)
                continue
            try:
                reserved_client = await mst.reserve_account(wait_free=0)
            except mst.MstError:
                await asyncio.sleep(2)
                continue
            job = await queue.claim_job(db, worker_id, lease_seconds=1200)
            if job:
                client = reserved_client
                reserved_client = None
                await process_mst_job(bot, job, worker_id, client)
            else:
                await mst.release_reserved_account(reserved_client)
                reserved_client = None
                await asyncio.sleep(2)
        except asyncio.CancelledError:
            if reserved_client is not None:
                await mst.release_reserved_account(reserved_client)
            raise
        except Exception:
            if reserved_client is not None:
                await mst.release_reserved_account(reserved_client)
            log.exception("MST queue worker %s failed", worker_id)
            await asyncio.sleep(5)


async def quarantine_expired_mst_jobs(bot):
    """Move stale processing orders to manual review; never replay an uncertain MST order."""
    await queue.recover_expired_jobs(db, lease_seconds=1200)
    rows = await db.fetch(
        """UPDATE dm_orders SET status='review'
           WHERE status='processing' AND id IN (
             SELECT order_id FROM dm_mst_jobs WHERE status='failed'
           ) RETURNING id,user_id"""
    )
    for row in rows:
        try:
            await bot.send_message(row["user_id"],
                f"⚠️ Order #{row['id']}: worker restart/timeout ke baad status uncertain hai. Duplicate MST order se bachne ke liye manual review me rakha hai.")
        except Exception:
            pass
        await notify_admins(bot, f"⚠️ Order #{row['id']} worker lease expired; manual reconciliation required.")
    return len(rows)


async def mst_queue_recovery_worker(bot):
    while True:
        await asyncio.sleep(60)
        try:
            await quarantine_expired_mst_jobs(bot)
            stale_bills = await db.fetch(
                """UPDATE dm_orders SET status='review'
                   WHERE status='awaiting_mst_approval' AND mst_stage='bill'
                     AND mst_stage_at < now() - ($1 * interval '1 second')
                   RETURNING id,user_id""",
                mst.HOLD_MAX)
            for row in stale_bills:
                try:
                    await mst.cancel_order(str(row["id"]))
                except Exception:
                    log.exception("Could not close expired manual MST bill for order %s", row["id"])
                try:
                    await bot.send_message(row["user_id"],
                        f"⚠️ Order #{row['id']}: admin approval timeout ho gaya. Duplicate order se bachne ke liye manual review me rakha hai.")
                except Exception:
                    pass
                await notify_admins(bot, f"⚠️ Order #{row['id']}: manual approval wait expired; moved to review.")
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("MST queue recovery worker failed")


async def start_mst_queue_workers(bot):
    status = mst.session_pool_status()
    if not status.get("initialized", False):
        log.warning("MST session pool is not initialized; durable jobs will wait for a healthy restart")
        return
    configured = int(status.get("configured_accounts", 0))
    count = configured
    if count < 1:
        log.warning("MST sessions are not configured; queue remains durable and workers are not started")
        return
    await quarantine_expired_mst_jobs(bot)
    for index in range(count):
        spawn(mst_queue_worker(bot, f"doremon-{index + 1}"))
    log.info("Started %s PostgreSQL MST queue workers", count)


async def run_verify(bot, oid):
    o = await order(oid)
    try:
        res = await mst.confirm_payment(str(oid))
    except Exception as e:
        VERIFYING.discard(oid)
        await db.execute("UPDATE dm_payment_attempts SET status='review',resolved_at=now() WHERE order_id=$1 AND status IN ('sending','pending')", oid)
        if o:
            await bot.send_message(o["user_id"], "⚠️ Payment status confirm nahi ho saka. Duplicate payment/order se bachne ke liye naya QR abhi disabled hai. Support se contact karein.")
        return await notify_admins(bot, f"⚠️ Order #{oid} verify error; payment status ambiguous, QR retry disabled and manual reconciliation required: {e}")
    VERIFYING.discard(oid)
    if res.get("error") == "timeout":
        await db.execute("UPDATE dm_payment_attempts SET status='review',resolved_at=now() WHERE order_id=$1 AND status IN ('sending','pending')", oid)
        await bot.send_message(o["user_id"], "⚠️ Payment status abhi confirm nahi hua. Safety ke liye naya QR disabled hai. Admin manually check karega.")
        return await notify_admins(bot, f"⚠️ Order #{oid}: MST verification timeout; possible late/ambiguous payment. No new QR will be generated until manual review.")
    if res.get("ok"):
        await db.execute("UPDATE dm_payment_attempts SET status='paid',resolved_at=now() WHERE order_id=$1 AND status IN ('sending','pending')", oid)
        await db.execute("UPDATE dm_orders SET status='active', track=$2, activated_at=now() WHERE id=$1", oid, res.get("tracking_link"))
        await event(oid, "Payment verified, tracking mila")
        extra = f"\n\n💝 Palace charge ₹{num(o['charge'])} bhi pay karna na bhoolo." if FEATURES["feature_palace_charge"] and (o["charge"] or 0) > 0 else ""
        await bot.send_message(o["user_id"], f"✅ Order #{oid} confirm!\n🚚 Tracking: {res.get('tracking_link')}{extra}", disable_web_page_preview=True)
        n = await order(oid)
        return await notify_admins(bot, "🟢 Payment verified\n" + card(n) + (f"\n\n💰 Palace charge collect karna hai: ₹{num(o['charge'])}" if FEATURES["feature_palace_charge"] and (o["charge"] or 0) > 0 else ""),
                                   admin_kb(n))
    if res.get("error") == "expired":
        attempt_id = await db.fetchval(
            """UPDATE dm_payment_attempts SET expires_at=LEAST(expires_at,now())
               WHERE id=(SELECT id FROM dm_payment_attempts WHERE order_id=$1 AND status='pending' ORDER BY id DESC LIMIT 1)
                 AND status='pending' RETURNING id""",
            oid
        )
        result = await settle_unpaid_qr(attempt_id) if attempt_id else None
        if result:
            if result["account_paused"]:
                await mst.block_account(result["account_id"])
                await notify_admins(bot, f"🚫 MST account {result['account_id']} paused after 3 unpaid QR sessions.")
            if result["banned_until"]:
                await bot.send_message(o["user_id"], "⛔ 3 unpaid QR attempts ho gaye. Temporary ban active hai; repeat violations par duration double hoti hai.")
                return await notify_admins(bot, f"⛔ Customer {o['user_id']} temporary banned after 3 unpaid QR sessions.")
            await bot.send_message(o["user_id"], f"⚠️ Unpaid QR warning {result['unpaid_count']}/3.")
        if FEATURES["feature_customer_regenerate_qr"]:
            return await bot.send_message(o["user_id"], "⏰ MST ne QR expired confirm kiya. Ab New QR request kar sakte hain.",
                                          reply_markup=Mk([[Btn("🔄 New QR", callback_data=f"u:newqr:{oid}")]]))
        return await bot.send_message(o["user_id"], "⏰ MST ne QR expired confirm kiya. Admin ko manual review ke liye notify kar diya gaya hai.")
    await db.execute("UPDATE dm_payment_attempts SET status='review',resolved_at=now() WHERE order_id=$1 AND status IN ('sending','pending')", oid)
    await bot.send_message(o["user_id"], "⚠️ MST se payment status clear nahi mila. Duplicate order se bachne ke liye naya QR disabled hai. Support se contact karein.")
    await notify_admins(bot, f"⚠️ Order #{oid}: unexpected MST verification response; payment quarantined for manual review: {res.get('text', '')[:200]}")


async def user_cb(q, ctx, p):
    act = p[1]
    bot = ctx.bot
    uid = q.from_user.id
    if act == "offer":
        try:
            await q.edit_message_text("🎁 " + await setting("offer", "Aaj ka offer abhi set nahi hua."),
                                      reply_markup=Mk([[Btn("🔄 Refresh", callback_data="u:offer:0")]]))
        except BadRequest:
            pass
        return
    if act == "rate":
        await db.execute("INSERT INTO dm_reviews(user_id,stars) VALUES($1,$2) ON CONFLICT(user_id) DO UPDATE SET stars=$2, ts=now()", uid, int(p[2]))
        avg, n = await rating()
        return await q.message.reply_text(f"🙏 Thanks! Rating: ⭐ {avg:.1f}/5 ({n} reviews)")
    if act == "tclose":
        await db.execute("UPDATE dm_tickets SET status='closed' WHERE id=$1 AND user_id=$2", int(p[2]), uid)
        return await q.message.reply_text("🔒 Ticket band ho gaya.")
    oid = int(p[2])
    o = await order(oid)
    if not o or o["user_id"] != uid:
        return await q.message.reply_text("Order nahi mila.")
    if act == "agree":
        if not FEATURES["feature_palace_charge"]:
            return await q.message.reply_text("Palace charge feature OFF hai.")
        await db.execute("UPDATE dm_orders SET quote_state='agreed' WHERE id=$1", oid)
        await event(oid, "Customer ne charge agree kiya")
        await q.message.reply_text("✅ Theek hai. Admin ab order accept karega.")
        await notify_admins(bot, f"✅ Order #{oid}: customer Palace charge ₹{num(o['charge'])} par agree.")
    elif act == "neg":
        if not FEATURES["feature_negotiation"]:
            return await q.message.reply_text("Negotiation feature OFF hai.")
        if o["neg_count"] >= MAX_NEGOTIATIONS:
            return await q.message.reply_text("Negotiation limit khatam.")
        STATE[uid] = {"s": "offer", "oid": oid}
        await q.message.reply_text(f"🤝 Aap Palace charge kitna dena chahte ho? (₹{num(o['charge'])} se kam, number bhejo)")
    elif act == "cancel":
        if oid in VERIFYING:
            return await q.message.reply_text("⏳ Order par ek verification/QR action chal raha hai. Uske complete hone dein.")
        if o["status"] == "review":
            return await q.message.reply_text("⚠️ Order manual review me hai. Duplicate order se bachne ke liye admin confirmation ke bina cancel nahi hoga.")
        if o["status"] == "processing":
            return await q.message.reply_text("Order abhi process ho raha hai, thodi der baad try karo.")
        ok = await finish_reject(bot, oid, "Customer ne cancel kiya")
        if not ok:
            return await q.message.reply_text("MST order cancellation confirm nahi hua; admin manual review karega.")
        await notify_admins(bot, f"❌ Order #{oid} customer ne cancel kiya.")
    elif act == "paid":
        if o["status"] != "awaiting_payment" or oid in VERIFYING:
            return await q.message.reply_text("Verify chal raha hai ya order payment stage me nahi hai.")
        VERIFYING.add(oid)
        await q.message.reply_text("⏳ Payment verify ho raha hai (5 min tak lag sakta hai)...")
        spawn(run_verify(bot, oid))
    elif act == "newqr":
        if not FEATURES["mst_enabled"]:
            return await q.message.reply_text("MST integration abhi paused hai.")
        if not FEATURES["feature_customer_regenerate_qr"]:
            return await q.message.reply_text("New QR option admin ne OFF rakha hai.")
        if o["status"] != "awaiting_payment":
            return await q.message.reply_text("Order payment stage me nahi hai.")
        banned = await customer_ban_until(uid)
        if banned:
            mins = max(1, int((banned - datetime.now(banned.tzinfo)).total_seconds() // 60))
            return await q.message.reply_text(f"⛔ Temporary ban active hai. {mins} minute baad try karein.")
        if oid in VERIFYING:
            return await q.message.reply_text("⏳ Payment verification chal raha hai. Result aane dein.")
        latest_attempt = await db.fetchrow("SELECT status,expires_at FROM dm_payment_attempts WHERE order_id=$1 ORDER BY id DESC LIMIT 1", oid)
        if latest_attempt and latest_attempt["status"] in ("review", "sending"):
            return await q.message.reply_text("⚠️ Payment status manual review me hai. Is order ke liye naya QR disabled hai.")
        if latest_attempt and latest_attempt["status"] == "pending":
            if latest_attempt["expires_at"] > datetime.now(latest_attempt["expires_at"].tzinfo):
                return await q.message.reply_text("⏳ Current QR ka 5-minute payment session complete hone dein.")
            return await q.message.reply_text("⚠️ Pehle ✅ Paid dabakar MST se purane QR ka status verify karayein. Expired confirm hone ke baad hi New QR milega.")
        if latest_attempt and latest_attempt["status"] not in ("unpaid",):
            return await q.message.reply_text("⚠️ Is QR ka status New QR ke liye eligible nahi hai. Support se contact karein.")
        VERIFYING.add(oid)
        info = None
        attempt_id = None
        try:
            info = await mst.regenerate_qr(str(oid))
            attempt_id = await register_qr_attempt(oid, uid, info.get("account_id"))
            await db.execute(
                "UPDATE dm_orders SET mst_account_id=$2,mst_qr_message_id=$3,mst_stage='qr',mst_stage_at=now() WHERE id=$1",
                oid, info.get("account_id"), info.get("qr_message_id"))
            await bot.send_photo(uid, info["qr_bytes"],
                caption=f"🔄 Naya QR | Order #{oid}\n💰 Amount: ₹{info.get('amount')}\n⏳ 5 minutes me payment karein.",
                reply_markup=pay_kb(oid))
            await activate_qr_attempt(attempt_id)
        except Exception as e:
            if attempt_id is not None:
                await review_qr_attempt(attempt_id)
            await db.execute("UPDATE dm_orders SET status='review' WHERE id=$1 AND status='awaiting_payment'", oid)
            await event(oid, f"New QR delivery/registration uncertain; manual review required: {e}")
            await notify_admins(bot, f"⚠️ Order #{oid}: New QR generate/deliver outcome uncertain; no further QR will be issued automatically. Manual review required.")
            return await q.message.reply_text(f"⚠️ New QR nahi bana: {e}")
        finally:
            VERIFYING.discard(oid)


# ---------------- admin panel ----------------
async def panel_kb():
    c = {r["status"]: r["n"] for r in await db.fetch("SELECT status, COUNT(*) n FROM dm_orders GROUP BY status")}
    t = await db.fetchval("SELECT COUNT(*) FROM dm_tickets WHERE status='open'")
    pend = c.get("awaiting_payment", 0) + c.get("awaiting_mst_approval", 0) + c.get("processing", 0)
    B = lambda s, d: Btn(s, callback_data=d)
    return Mk([
        [B(f"🆕 New ({c.get('new', 0)})", "p:list:new"), B(f"⏳ Pending ({pend})", "p:list:awaiting_payment")],
        [B(f"⚙️ Active ({c.get('active', 0)})", "p:list:active"), B(f"✅ Completed ({c.get('completed', 0)})", "p:list:completed")],
        [B(f"❌ Rejected ({c.get('rejected', 0)})", "p:list:rejected"),
         B(f"⚠️ Review ({c.get('review', 0)})", "p:list:review"), B(f"🎫 Tickets ({t})", "p:tickets")],
        [B("👥 Customers", "p:cust"), B("📊 Reports", "p:report")],
        [B("📢 Broadcast", "p:bcast"), B("🎁 Offer", "p:setting:offer")],
        [B("🖼 Palace QR", "p:qr"), B("📞 Contact", "p:setting:contact")],
        [B("ℹ️ Help text", "p:setting:help"), B("📤 Export CSV", "p:csv")],
        [B(f"Doremon: {'ON' if FEATURES['doremon_enabled'] else 'OFF'}", "p:toggle:doremon_enabled"),
         B(f"MST: {'ON' if FEATURES['mst_enabled'] else 'OFF'}", "p:toggle:mst_enabled")],
        [B(f"MST Mode: {FEATURES['mst_mode'].title()}", "p:mode"), B("🩺 MST Status", "p:mststatus")],
        [B(f"MST Concurrency: {'Auto' if MST_MAX_CONCURRENCY == 0 else MST_MAX_CONCURRENCY}", "p:concurrency"),
         B("⏱ MST Timing", "p:timings")],
        [B(f"Palace Charge: {'ON' if FEATURES['feature_palace_charge'] else 'OFF'}", "p:toggle:feature_palace_charge"),
         B(f"Negotiation: {'ON' if FEATURES['feature_negotiation'] else 'OFF'}", "p:toggle:feature_negotiation")],
        [B(f"Customer New QR: {'ON' if FEATURES['feature_customer_regenerate_qr'] else 'OFF'}", "p:toggle:feature_customer_regenerate_qr")],
    ])


async def panel_cb(q, ctx, p):
    act = p[1]
    aid = q.from_user.id
    if act == "toggle":
        key = p[2]
        if key not in FEATURES or key == "mst_mode":
            return await q.message.reply_text("Unknown setting.")
        FEATURES[key] = not FEATURES[key]
        await put_setting(key, str(FEATURES[key]).lower())
        await q.message.reply_text(f"✅ {key} = {'ON' if FEATURES[key] else 'OFF'}")
        return await q.message.reply_text("🛠 Admin Panel", reply_markup=await panel_kb())
    if act == "mode":
        FEATURES["mst_mode"] = "manual" if FEATURES["mst_mode"] == "automatic" else "automatic"
        await put_setting("mst_mode", FEATURES["mst_mode"])
        await q.message.reply_text(f"✅ MST mode: {FEATURES['mst_mode'].title()}")
        return await q.message.reply_text("🛠 Admin Panel", reply_markup=await panel_kb())
    if act == "concurrency":
        ADMIN_PENDING[aid] = ("mst_concurrency",)
        return await q.message.reply_text("Max parallel MST accounts bhejo (0 = all configured accounts; 1-20 = fixed limit). New orders par immediately apply hoga.")
    if act == "timings":
        rows = []
        for key in MST_TIMING_LIMITS:
            rows.append([Btn(f"{key}: {getattr(mst, key)} sec", callback_data=f"p:timeout:{key}")])
        return await q.message.reply_text("MST timeouts/retry intervals:", reply_markup=Mk(rows))
    if act == "timeout":
        key = p[2]
        if key not in MST_TIMING_LIMITS:
            return await q.message.reply_text("Unknown MST timing setting.")
        ADMIN_PENDING[aid] = ("mst_timeout", key)
        low, high = MST_TIMING_LIMITS[key]
        return await q.message.reply_text(f"{key} ki value seconds me bhejo ({low}-{high}).")
    if act == "mststatus":
        s = mst.session_pool_status()
        qstate = await queue.queue_snapshot(db)
        paused = ", ".join(s.get("paused_accounts", [])) or "none"
        active = ", ".join(s.get("active_order_keys", [])) or "none"
        return await q.message.reply_text(
            "🩺 MST Status\n"
            f"Pool initialized: {'yes' if s['initialized'] else 'no'}\n"
            f"Configured accounts: {s['configured_accounts']}\n"
            f"Max concurrency: {'Auto' if MST_MAX_CONCURRENCY == 0 else MST_MAX_CONCURRENCY}\n"
            f"Step timeout: {mst.STEP_TIMEOUT}s | Verify: {mst.VERIFY_TIMEOUT}s | Retry interval: {mst.VERIFY_RETRY}s\n"
            f"Available accounts: {s['available_accounts']}\n"
            f"Active orders: {s['active_orders']}\n"
            f"Starting orders: {s['starting_orders']}\n"
            f"Paused accounts: {paused}\n"
            f"Active order IDs: {active}\n\n"
            f"Queue: queued {qstate['queued']} | running {qstate['running']} | done {qstate['done']} | failed {qstate['failed']}\n"
            "Auto-retry: disabled for uncertain MST outcomes (duplicate-order protection)\n"
            "Account controls: /mstpause tg-ACCOUNT_ID and /mstunpause tg-ACCOUNT_ID\n"
            "Manual review: /resolve ORDER_ID paid TRACKING_URL or /resolve ORDER_ID unpaid"
        )
    if act == "list":
        sts = ["awaiting_payment", "awaiting_mst_approval", "processing"] if p[2] == "awaiting_payment" else [p[2]]
        rows = await db.fetch("SELECT id,user_id,priority FROM dm_orders WHERE status=ANY($1) ORDER BY priority DESC, id DESC LIMIT 20", sts)
        if not rows:
            return await q.message.reply_text("Khali hai.")
        return await q.message.reply_text("Order chuno:", reply_markup=Mk(
            [[Btn(f"#{r['id']} · {r['user_id']} · ⭐{r['priority']}", callback_data=f"p:open:{r['id']}")] for r in rows]))
    if act == "open":
        o = await order(int(p[2]))
        if not o:
            return await q.message.reply_text("Order nahi mila.")
        return await q.message.reply_text(card(o), reply_markup=admin_kb(o), disable_web_page_preview=True)
    if act == "tickets":
        rows = await db.fetch("SELECT id,user_id FROM dm_tickets WHERE status='open' ORDER BY id")
        if not rows:
            return await q.message.reply_text("Koi open ticket nahi.")
        for r in rows:
            await q.message.reply_text(f"🎫 #{r['id']} | {r['user_id']}", reply_markup=Mk([[
                Btn("↩️ Reply", callback_data=f"a:tre:{r['user_id']}"), Btn("🔒 Close", callback_data=f"a:tcl:{r['id']}")]]))
        return
    if act == "cust":
        n = await db.fetchval("SELECT COUNT(*) FROM dm_users")
        return await q.message.reply_text(f"👥 Total customers: {n}")
    if act == "report":
        r = await db.fetchrow("""SELECT COUNT(*) FILTER (WHERE created_at::date = (now() AT TIME ZONE 'Asia/Kolkata')::date) today,
            COUNT(*) FILTER (WHERE status IN ('active','completed')) done, COALESCE(SUM(charge) FILTER (WHERE status IN ('active','completed')),0) ch FROM dm_orders""")
        avg, n = await rating()
        return await q.message.reply_text(f"📊 Aaj ke orders: {r['today']}\n✅ Total confirmed: {r['done']}\n💰 Palace charge total: ₹{r['ch']:g}\n⭐ Rating {avg:.1f} ({n})")
    if act == "bcast":
        ADMIN_PENDING[aid] = ("bcast",)
        return await q.message.reply_text("Broadcast ka message bhejo:")
    if act == "setting":
        ADMIN_PENDING[aid] = ("setting", p[2])
        return await q.message.reply_text(f"'{p[2]}' ka naya text bhejo:")
    if act == "qr":
        ADMIN_PENDING[aid] = ("qr",)
        return await q.message.reply_text("Palace QR ki photo bhejo:")
    if act == "csv":
        rows = await db.fetch("SELECT * FROM dm_orders ORDER BY id")
        buf = io.StringIO()
        w = csv.writer(buf)
        w.writerow(["id", "user_id", "status", "price", "charge", "qty", "cart_link", "addr_link", "track", "created_at"])
        for o in rows:
            w.writerow([o["id"], o["user_id"], o["status"], o["price"], o["charge"], o["qty"], o["cart_link"], o["addr_link"], o["track"], o["created_at"]])
        f = io.BytesIO(buf.getvalue().encode())
        f.name = "orders.csv"
        return await q.message.reply_document(f)


async def cmd_unban(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in ADMIN_IDS or not ctx.args or not ctx.args[0].isdigit():
        return
    uid = int(ctx.args[0])
    await db.execute(
        "UPDATE dm_customer_qr_guard SET banned_until=NULL,unpaid_count=0,updated_at=now() WHERE user_id=$1", uid
    )
    await update.message.reply_text(f"✅ Customer {uid} unbanned. Repeat-ban level history retained.")


async def cmd_bans(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in ADMIN_IDS:
        return
    rows = await db.fetch(
        "SELECT user_id,ban_count,banned_until FROM dm_customer_qr_guard WHERE banned_until>now() ORDER BY banned_until"
    )
    if not rows:
        return await update.message.reply_text("No active customer bans.")
    lines = [f"{r['user_id']} | repeat level {r['ban_count']} | until {when(r['banned_until'])}" for r in rows]
    await update.message.reply_text("⛔ Active customer bans:\n" + "\n".join(lines))


async def cmd_mst_pause(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in ADMIN_IDS or not ctx.args:
        return
    account_id = ctx.args[0]
    try:
        await mst.block_account(account_id)
        await db.execute(
            """INSERT INTO dm_mst_account_qr_guard(account_id,is_paused,paused_at,banned_until)
               VALUES($1,TRUE,now(),NULL)
               ON CONFLICT(account_id) DO UPDATE
               SET is_paused=TRUE,paused_at=now(),banned_until=NULL,updated_at=now()""",
            account_id)
        await update.message.reply_text(f"⏸️ MST account {account_id} paused. It will stay out of the pool until /mstunpause.")
    except Exception as e:
        await update.message.reply_text(f"⚠️ Pause nahi hua: {e}")


async def cmd_mst_unpause(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in ADMIN_IDS or not ctx.args:
        return
    account_id = ctx.args[0]
    try:
        await mst.unblock_account(account_id)
        await db.execute(
            "UPDATE dm_mst_account_qr_guard SET is_paused=FALSE,unpaid_count=0,banned_until=NULL,paused_at=NULL,updated_at=now() WHERE account_id=$1",
            account_id
        )
        await update.message.reply_text(f"✅ MST account {account_id} unpaused.")
    except Exception as e:
        await update.message.reply_text(f"⚠️ Unpause nahi hua: {e}")


async def cmd_resolve(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in ADMIN_IDS:
        return
    if len(ctx.args) < 2:
        return await update.message.reply_text(
            "Usage: /resolve ORDER_ID paid TRACKING_URL  OR  /resolve ORDER_ID unpaid")
    try:
        oid = int(ctx.args[0])
    except ValueError:
        return await update.message.reply_text("Order ID number me bhejo.")
    outcome = ctx.args[1].lower()
    o = await order(oid)
    if not o or o["status"] != "review":
        return await update.message.reply_text("Sirf manual-review orders resolve kiye ja sakte hain.")
    active = str(oid) in mst.session_pool_status().get("active_order_keys", [])
    if outcome == "paid":
        if len(ctx.args) < 3 or not re.match(r"^https?://", ctx.args[2], re.I):
            return await update.message.reply_text("Paid resolve ke liye valid tracking URL zaroori hai.")
        if active:
            try:
                await mst.release_order(str(oid))
            except Exception as e:
                return await update.message.reply_text(f"MST session release nahi hua: {e}")
        updated = await db.fetchrow(
            """UPDATE dm_orders SET status='active',track=$2,activated_at=now(),done_at=NULL
               WHERE id=$1 AND status='review' RETURNING *""", oid, ctx.args[2])
        if not updated:
            return await update.message.reply_text("Order status change nahi hua; dobara status check karo.")
        await db.execute(
            """UPDATE dm_payment_attempts SET status='paid',resolved_at=now()
               WHERE id=(SELECT id FROM dm_payment_attempts WHERE order_id=$1 ORDER BY id DESC LIMIT 1)
                 AND status IN ('sending','pending','review','unpaid')""", oid)
        await event(oid, f"Admin {update.effective_user.id} manually resolved payment as paid")
        await update.message.reply_text(f"✅ Order #{oid} manually marked paid.")
        await update.message.reply_text(f"Customer tracking: {ctx.args[2]}")
        await bot_send_resolve_notice(ctx, o["user_id"], oid, "paid", ctx.args[2])
    elif outcome == "unpaid":
        if active:
            try:
                cancelled = await mst.cancel_order(str(oid))
                if not cancelled:
                    return await update.message.reply_text("MST cancel session missing; manual verification required.")
            except Exception as e:
                return await update.message.reply_text(f"MST cancellation uncertain: {e}")
        updated = await db.fetchrow(
            """UPDATE dm_orders SET status='rejected',done_at=now(),pending_qr_file_id=NULL
               WHERE id=$1 AND status='review' RETURNING id""", oid)
        if not updated:
            return await update.message.reply_text("Order status change nahi hua; dobara status check karo.")
        await db.execute(
            """UPDATE dm_payment_attempts SET status='unpaid',resolved_at=now()
               WHERE id=(SELECT id FROM dm_payment_attempts WHERE order_id=$1 ORDER BY id DESC LIMIT 1)
                 AND status IN ('sending','pending','review')""", oid)
        await event(oid, f"Admin {update.effective_user.id} manually resolved payment as unpaid")
        await update.message.reply_text(f"✅ Order #{oid} manually marked unpaid/rejected.")
        await bot_send_resolve_notice(ctx, o["user_id"], oid, "unpaid", None)
    else:
        return await update.message.reply_text("Outcome paid ya unpaid hona chahiye.")


async def bot_send_resolve_notice(ctx, user_id, oid, outcome, tracking):
    try:
        if outcome == "paid":
            await ctx.bot.send_message(user_id, f"✅ Order #{oid}: admin ne payment manually verify kar di.\nTracking: {tracking}")
        else:
            await ctx.bot.send_message(user_id, f"Order #{oid}: admin review ke baad payment unpaid confirm hui aur order close kar diya gaya. Agar payment debit hui hai, Support par message bhejo.")
    except Exception:
        log.exception("Could not notify customer for manually resolved order %s", oid)


async def cmd_admin(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in ADMIN_IDS:
        return await update.message.reply_text("Sirf admin ke liye.")
    await update.message.reply_text("🛠 Admin Panel", reply_markup=await panel_kb())


async def cmd_order(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in ADMIN_IDS or not ctx.args or not ctx.args[0].isdigit():
        return
    o = await order(int(ctx.args[0]))
    if o:
        await update.message.reply_text(card(o), reply_markup=admin_kb(o), disable_web_page_preview=True)


# ---------------- background + main ----------------
async def autodeliver(bot):
    while True:
        await asyncio.sleep(60)
        try:
            rows = await db.fetch(
                "SELECT id,user_id FROM dm_orders WHERE status='active' AND activated_at < now() - make_interval(mins => $1) "
                "AND user_id NOT IN (SELECT user_id FROM dm_tickets WHERE status='open')", AUTO_DELIVER_MIN)
            for r in rows:
                await db.execute("UPDATE dm_orders SET status='completed', done_at=now() WHERE id=$1", r["id"])
                await event(r["id"], "Auto-delivered")
                try:
                    await bot.send_message(r["user_id"], f"📦 Order #{r['id']} deliver mark ho gaya. Rating do 👇",
                                           reply_markup=Mk([[Btn("⭐" * i, callback_data=f"u:rate:{i}") for i in (1, 2, 3)],
                                                            [Btn("⭐" * i, callback_data=f"u:rate:{i}") for i in (4, 5)]]))
                except Exception:
                    pass
        except Exception:
            log.exception("autodeliver error")


async def health(_):
    return web.Response(text="ok")


async def main():
    global db, MST_MAX_CONCURRENCY
    db = await asyncpg.create_pool(DATABASE_URL.split("?")[0], ssl="require", min_size=1, max_size=5)
    await db.execute(SCHEMA)
    saved_settings = {r["key"]: r["value"] for r in await db.fetch("SELECT key,value FROM dm_settings")}
    for key, default in FEATURES.items():
        if key not in saved_settings:
            await put_setting(key, str(default).lower())
        elif key == "mst_mode":
            FEATURES[key] = saved_settings[key] if saved_settings[key] in ("automatic", "manual") else default
        else:
            FEATURES[key] = str(saved_settings[key]).lower() in ("1", "true", "on", "yes")
    try:
        MST_MAX_CONCURRENCY = max(0, min(20, int(saved_settings.get("mst_max_concurrency", "0") or 0)))
    except (TypeError, ValueError):
        MST_MAX_CONCURRENCY = 0
    mst.MAX_CONCURRENT_ORDERS = MST_MAX_CONCURRENCY
    for timing_key in MST_TIMING_LIMITS:
        stored = saved_settings.get("mst_" + timing_key.lower())
        if stored and stored.isdigit():
            low, high = MST_TIMING_LIMITS[timing_key]
            if low <= int(stored) <= high:
                setattr(mst, timing_key, int(stored))
    # Expired MST temporary bans are cleared before session-pool initialization.
    await db.execute(
        """UPDATE dm_mst_account_qr_guard
           SET is_paused=FALSE,unpaid_count=0,banned_until=NULL,paused_at=NULL,updated_at=now()
           WHERE is_paused=TRUE AND banned_until IS NOT NULL AND banned_until<=now()"""
    )
    # A crash during QR delivery leaves the outcome uncertain; quarantine rather than count/replay it.
    await db.execute("UPDATE dm_payment_attempts SET status='review',resolved_at=now() WHERE status='sending'")
    await db.execute(
        """UPDATE dm_orders SET status='review'
           WHERE status IN ('processing','awaiting_payment','awaiting_mst_approval')
             AND id IN (
               SELECT order_id FROM (
                 SELECT DISTINCT ON(order_id) order_id,status
                 FROM dm_payment_attempts ORDER BY order_id,id DESC
               ) latest WHERE latest.status='review'
             )"""
    )
    await queue.init_queue(db)
    # A process interrupted while generating/sending a QR must not resume as a fresh approval.
    await db.execute(
        "UPDATE dm_orders SET status='review' WHERE status='processing' AND mst_stage IN ('bill','qr')"
    )
    app = Application.builder().token(BOT_TOKEN).concurrent_updates(True).build()
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("admin", cmd_admin))
    app.add_handler(CommandHandler("resolve", cmd_resolve))
    app.add_handler(CommandHandler("o", cmd_order))
    app.add_handler(CommandHandler("unban", cmd_unban))
    app.add_handler(CommandHandler("bans", cmd_bans))
    app.add_handler(CommandHandler("mstpause", cmd_mst_pause))
    app.add_handler(CommandHandler("mstunpause", cmd_mst_unpause))
    app.add_handler(CallbackQueryHandler(cb))
    app.add_handler(MessageHandler(filters.PHOTO | filters.Document.IMAGE, on_photo))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, on_text))

    web_app = web.Application()
    web_app.router.add_get("/", health)
    runner = web.AppRunner(web_app)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", PORT).start()

    restore_failures = []
    mst_ready = False
    try:
        paused_accounts = await db.fetch("SELECT account_id FROM dm_mst_account_qr_guard WHERE is_paused=TRUE AND (banned_until IS NULL OR banned_until>now())")
        await mst.init(blocked_accounts=[r["account_id"] for r in paused_accounts])
        mst_ready = True
    except Exception as e:
        log.warning("MST userbot init nahi hua: %s", e)

    # Restore live MST conversations for customer QR sessions surviving a process restart.
    resumable = await db.fetch(
        """SELECT id,user_id,status,mst_account_id,mst_qr_message_id,mst_bill_message_id,mst_stage FROM dm_orders
           WHERE status IN ('awaiting_payment','awaiting_mst_approval') ORDER BY id"""
    )
    for row in resumable:
        try:
            stage = row["mst_stage"]
            expected_stage = "bill" if row["status"] == "awaiting_mst_approval" else "qr"
            message_id = row["mst_bill_message_id"] if stage == "bill" else row["mst_qr_message_id"]
            if stage != expected_stage:
                raise RuntimeError("Saved MST conversation stage is ambiguous; manual reconciliation required")
            if not mst_ready or not row["mst_account_id"] or not message_id:
                raise RuntimeError("Saved MST session identifiers are missing or MST sessions are not ready")
            await mst.restore_order(str(row["id"]), row["mst_account_id"], message_id, stage=stage)
            log.info("Restored MST session for Doremon order %s", row["id"])
        except Exception as e:
            await db.execute("UPDATE dm_orders SET status='review' WHERE id=$1 AND status=$2", row["id"], row["status"])
            await db.execute(
                "UPDATE dm_payment_attempts SET status='review',resolved_at=now() WHERE order_id=$1 AND status IN ('sending','pending')",
                row["id"])
            restore_failures.append((row["id"], row["user_id"], str(e)))
            log.warning("MST session restore failed for order %s: %s", row["id"], e)

    async with app:
        await app.start()
        await app.updater.start_polling(drop_pending_updates=True)
        for oid, uid, error in restore_failures:
            try:
                await app.bot.send_message(uid, f"⚠️ Order #{oid}: payment/MST session restart ke baad restore nahi ho saka. Duplicate QR se bachne ke liye order manual review me rakha hai; admin contact karega.")
            except Exception:
                pass
            await notify_admins(app.bot, f"⚠️ Order #{oid} restart recovery failed; status set to manual review. Reason: {error}")
        spawn(autodeliver(app.bot))
        spawn(qr_expiry_worker(app.bot))
        spawn(mst_account_ban_worker(app.bot))
        spawn(mst_queue_recovery_worker(app.bot))
        if mst.session_pool_status().get("configured_accounts", 0) > 0:
            await start_mst_queue_workers(app.bot)
        else:
            log.warning("No MST accounts configured; PostgreSQL queue workers not started")
        log.info("Doremon bot chal raha hai")
        await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())