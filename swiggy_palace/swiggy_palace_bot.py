"""
SWIGGY PALACE BOT  -  single file, copy-paste ready
====================================================
Stack  : Python 3.11+, python-telegram-bot[job-queue] >= 21.6, asyncpg
Host   : Render (Web Service, polling + tiny health server)  |  DB: PostgreSQL

requirements.txt
    python-telegram-bot[job-queue]>=21.6
    asyncpg>=0.29

Render ENV VARIABLES
    BOT_TOKEN      = token from BotFather
    DATABASE_URL   = Render PostgreSQL "Internal Database URL"
    ADMIN_IDS      = 123456789,987654321      (super admins, comma separated)
    DB_LIMIT_MB = 1024  /  DB_EXPIRY_DAYS = 30   (optional)
    AUTO_DELIVER_MIN = 60                     (optional)
Start command:  python swiggy_palace_bot.py

FLOW
  Customer: Address link -> Cart link -> Cart screenshot -> Quantity
  Admin   : Accept/Reject -> Set price (+ optional Palace charge)
  Customer: Accept / Negotiate / Cancel
  Pay 1   : Palace QR (only if charge > 0)  -> proof (screenshot / UTR) -> admin verify
  Pay 2   : Admin uploads per-order Swiggy QR -> proof -> admin verify
  Admin   : sends tracking link -> auto "Delivered" after 1h (unless support ticket open)
Buttons are coloured (blue / green / red) using Telegram's button `style`
(needs updated Telegram app); coloured emoji are also used as fallback.
Persistent bottom keyboard = ReplyKeyboardMarkup(is_persistent=True).
"""
import os, re, io, csv, json, html, time, asyncio, logging, threading
from collections import defaultdict, deque
from datetime import datetime, timedelta, timezone, date
from http.server import BaseHTTPRequestHandler, HTTPServer

import asyncpg
from telegram import (Update, InlineKeyboardButton as IB, InlineKeyboardMarkup as IM,
                      KeyboardButton as KB, ReplyKeyboardMarkup as RM)
from telegram.constants import ParseMode
from telegram.error import Conflict, Forbidden, TelegramError
from telegram.ext import (Application, CommandHandler, CallbackQueryHandler,
                          MessageHandler, ContextTypes, Defaults, TypeHandler, ApplicationHandlerStop, filters)

# ----------------------------------------------------------------- CONFIG
BOT_TOKEN = os.getenv("BOT_TOKEN") or os.environ["TELEGRAM_BOT_TOKEN"]
DATABASE_URL = os.environ["DATABASE_URL"]
_ADMIN_RAW = os.getenv("ADMIN_IDS", "")
_OWNER_RAW = os.getenv("OWNER_TELEGRAM_ID", "")
SUPER_ADMINS = {int(x) for x in (_ADMIN_RAW + "," + _OWNER_RAW).replace(" ", "").split(",") if x}
AUTO_DELIVER_MIN = int(os.getenv("AUTO_DELIVER_MIN", "60"))
DB_LIMIT_MB = int(os.getenv("DB_LIMIT_MB", "1024"))        # Render free = 1 GB
DB_EXPIRY_DAYS = int(os.getenv("DB_EXPIRY_DAYS", "30"))    # Render free DB expires after 30 days
PORT = int(os.getenv("PORT", "10000"))
MAX_FILE = 10 * 1024 * 1024
IST = timezone(timedelta(hours=5, minutes=30))

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)  # Prevent Telegram token-bearing request URLs in logs.
log = logging.getLogger("palace")
esc = html.escape
URL_RE = re.compile(r"^https?://\S{5,500}$")
UTR_RE = re.compile(r"^[A-Z0-9]{10,22}$")

STATUS = {
    "pending": "🟡 Pending", "review_ok": "🔵 Accepted – price awaited", "quoted": "💰 Price sent",
    "negotiating": "🤝 Negotiating", "awaiting_pay1": "💳 Palace payment due",
    "pay1_review": "🔍 Palace payment verifying", "awaiting_swqr": "⏳ Swiggy QR awaited",
    "awaiting_pay2": "💳 Swiggy payment due", "pay2_review": "🔍 Swiggy payment verifying",
    "processing": "⚙️ Processing", "tracking": "🚚 On the way", "delivered": "✅ Delivered",
    "rejected": "❌ Rejected", "cancelled": "🚫 Cancelled", "refunded": "♻️ Refunded"}
GROUPS = {
    "new": ("pending",),
    "pend": ("review_ok", "quoted", "negotiating", "awaiting_pay1", "pay1_review",
             "awaiting_swqr", "awaiting_pay2", "pay2_review"),
    "active": ("processing", "tracking"),
    "done": ("delivered",),
    "rej": ("rejected", "cancelled", "refunded")}
DIRECT_CANCEL = ("pending", "review_ok", "quoted", "negotiating")

# --------------------------------------------------------------- DATABASE
pool = None
DB_SCHEMA = "swiggy_palace_advanced"
SCHEMA = """
create table if not exists users(id bigint primary key, name text, username text, created timestamptz default now());
create table if not exists admins(id bigint primary key);
create table if not exists settings(key text primary key, value text);
create table if not exists orders(id serial primary key, user_id bigint, address text, cart_link text, cart_file text,
  qty int default 1, notes text, status text default 'pending', price double precision, charge double precision default 0,
  swiggy_qr text, tracking text, priority int default 0, assigned bigint, cancel_req boolean default false,
  created timestamptz default now(), updated timestamptz default now(), track_at timestamptz);
create table if not exists pending_order_edits(user_id bigint primary key, order_id int not null, field text not null,
  created timestamptz default now());
create table if not exists admin_notifications(id bigserial primary key, admin_id bigint not null, category text not null,
  body text not null, photo_id text, doc_id text, keyboard text, user_id bigint, ticket_id int, created timestamptz default now());
create table if not exists events(id serial primary key, order_id int, text text, created timestamptz default now());
create table if not exists payments(id serial primary key, order_id int, stage int, kind text, file_id text, file_uid text,
  utr text, state text default 'pending', created timestamptz default now());
create unique index if not exists pay_uid on payments(file_uid) where file_uid is not null;
create unique index if not exists pay_utr on payments(utr) where utr is not null;
create table if not exists tickets(id serial primary key, user_id bigint, status text default 'open', assigned bigint,
  unanswered boolean default true, created timestamptz default now(), closed_at timestamptz);
create unique index if not exists one_open_ticket on tickets(user_id) where status='open';
create table if not exists msgmap(admin_id bigint, msg_id bigint, user_id bigint, ticket_id int, primary key(admin_id,msg_id));
create table if not exists reviews(id serial primary key, user_id bigint, stars int, text text, created timestamptz default now());
create table if not exists tips(id serial primary key, user_id bigint, amount double precision, proof text, created timestamptz default now());
create table if not exists logs(id serial primary key, admin_id bigint, action text, detail text, created timestamptz default now());
create table if not exists archive(day date primary key, orders int default 0, delivered int default 0, revenue double precision default 0);
alter table users add column if not exists blocked boolean default false;
alter table reviews add column if not exists verified boolean default false;
delete from reviews a using reviews b where a.user_id=b.user_id and a.id<b.id;
create unique index if not exists one_review on reviews(user_id);
create table if not exists tmsgs(id serial primary key, ticket_id int, sender text, text text, created timestamptz default now());
"""


async def connect():
    global pool
    for i in range(15):
        try:
            bootstrap = await asyncpg.connect(DATABASE_URL)
            try:
                await bootstrap.execute(f"CREATE SCHEMA IF NOT EXISTS {DB_SCHEMA}")
            finally:
                await bootstrap.close()
            if pool is not None:
                await pool.close()
            pool = await asyncpg.create_pool(
                DATABASE_URL, min_size=1, max_size=5,
                server_settings={"search_path": DB_SCHEMA},
            )
            log.info("Connected to isolated PostgreSQL schema %s", DB_SCHEMA)
            return
        except Exception as e:
            log.error("DB connect failed (%s) retry %s", e, i + 1)
            await asyncio.sleep(3)
    raise SystemExit("DB unreachable")


async def q(sql, *a, one=False, val=False, exe=False):
    for attempt in (1, 2):
        try:
            async with pool.acquire() as c:
                if exe: return await c.execute(sql, *a)
                if val: return await c.fetchval(sql, *a)
                if one: return await c.fetchrow(sql, *a)
                return await c.fetch(sql, *a)
        except (asyncpg.PostgresConnectionError, ConnectionError, OSError):
            if attempt == 2: raise
            await connect()


async def setting(k, default=None):
    v = await q("select value from settings where key=$1", k, val=True)
    return v if v is not None else default


async def set_setting(k, v):
    await q("insert into settings(key,value) values($1,$2) on conflict(key) do update set value=$2", k, v, exe=True)


async def ev(oid, text):
    await q("insert into events(order_id,text) values($1,$2)", oid, text, exe=True)
    await q("update orders set updated=now() where id=$1", oid, exe=True)


async def alog(aid, action, detail=""):
    await q("insert into logs(admin_id,action,detail) values($1,$2,$3)", aid, action, detail, exe=True)


async def admin_ids():
    return SUPER_ADMINS | {r["id"] for r in await q("select id from admins")}


async def is_admin(uid):
    return uid in await admin_ids()


# -------------------------------------------------------------- UI HELPERS
def B(text, data, style=None):
    """Inline button. style: primary(blue) | success(green) | danger(red)"""
    return IB(text, callback_data=data, style=style) if style else IB(text, callback_data=data)


def K(text, style=None):
    # Telegram ReplyKeyboard buttons cannot have native background colours.
    # Use clear colour markers while retaining the persistent bottom keyboard.
    marker = {"primary": "🔵", "success": "🟢", "danger": "🔴"}.get(style, "🟣")
    return KB(f"{marker} {text}")


LABELS = {
    "new": ("🛒 New Order", "success"), "orders": ("📦 My Orders", "primary"), "offer": ("🎁 Today's Offer", "primary"),
    "hist": ("📜 History", "primary"), "support": ("💬 Support", "danger"), "rate": ("⭐ Rate Us", "success"),
    "tip": ("💝 Tip", "success"), "contact": ("📞 Contact", "primary"), "help": ("ℹ️ Help", "primary"),
    "cancel": ("❌ Cancel", "danger"), "admin": ("🛠 Admin Panel", "danger")}
STYLES = [None, "primary", "success", "danger"]
LBL, LBLREV, BLOCKED = {}, {}, set()


async def load_cache():
    """Menu labels/colours/visibility (admin editable) + blocked users."""
    rows = await q("select key,value from settings where key like 'lbl:%' or key like 'sty:%' or key like 'hid:%'")
    raw = {r["key"]: r["value"] for r in rows}
    LBL.clear(); LBLREV.clear()
    for k, (t, st) in LABELS.items():
        text = raw.get(f"lbl:{k}", t)
        LBL[k] = {"t": text, "s": (raw.get(f"sty:{k}", st or "") or None),
                  "h": raw.get(f"hid:{k}", "0") == "1" and k not in ("cancel", "admin")}
        LBLREV[text] = k
        marker = {"primary": "🔵", "success": "🟢", "danger": "🔴"}.get(LBL[k]["s"], "🟣")
        LBLREV[f"{marker} {text}"] = k
    BLOCKED.clear()
    BLOCKED.update(r["id"] for r in await q("select id from users where blocked"))


def main_kb(admin=False):
    btns = [K(LBL[k]["t"], LBL[k]["s"]) for k in LABELS if k != "admin" and (admin or not LBL[k]["h"])]
    rows = [btns[i:i + 2] for i in range(0, len(btns), 2)]
    if admin: rows.append([K(LBL["admin"]["t"], LBL["admin"]["s"])])
    return RM(rows, resize_keyboard=True, is_persistent=True, input_field_placeholder="Swiggy Palace 🍽")


class MenuFilter(filters.MessageFilter):
    def filter(self, message):
        return bool(message.text) and message.text in LBLREV


HELP_USER = ("ℹ️ <b>Help – Kaise use karein</b>\n\n"
             "1️⃣ 🛒 <b>New Order</b> dabao → address link → cart link → screenshot → quantity.\n"
             "2️⃣ Admin price bhejega → ✅ Accept ya 🤝 Negotiate.\n"
             "3️⃣ Palace QR (agar charge ho) par pay karke screenshot ya UTR bhejo.\n"
             "4️⃣ Admin Swiggy QR bhejega → pay karke proof bhejo.\n"
             "5️⃣ Tracking link milega. Delivery ke baad ⭐ rate karo.\n\n"
             "📦 <b>My Orders</b> – status dekho / cancel request\n"
             "💬 <b>Support</b> – admin se live chat\n"
             "🎁 <b>Offer</b> – aaj ka offer\n"
             "❌ <b>Cancel</b> – jo bhi chal raha ho use ek click me rok do (type karne ki zaroorat nahi)\n\n"
             "⚠️ Ek time par sirf <b>1 active order</b> aur <b>1 support ticket</b> open ho sakta hai.")
HELP_ADMIN = ("🛠 <b>Admin Guide</b>\n\n<b>Order flow</b>\n"
              "1. New order alert → ✅ Accept / ❌ Reject\n"
              "2. 💰 Set Price → <code>450</code> ya <code>450 30</code> (Swiggy price, Palace charge)\n"
              "3. Customer accept kare → Palace QR (agar charge) → proof aaye to ✅ Verify\n"
              "4. 📲 Swiggy QR (photo) upload → customer pay kare → proof verify\n"
              "5. 🚚 Send Tracking → 1 ghante baad auto Delivered (ticket open ho to nahi)\n\n"
              "<b>Support</b>: ticket message par Telegram <b>Reply</b> karo = customer ko chala jata hai. /close ID\n\n"
              "<b>Panel buttons</b>: ✏️ Edit Menu (naam/colour/hide) • ⚙️ Settings • 👥 Customers (block) • "
              "🗄 Storage • 📊 Reports • 💾 Backup • 📢 Broadcast\n\n"
              "<b>Order edit</b>: order kholo → ✏️ Edit (address/cart/qty), 👤 Assign, 🗑 Delete\n\n"
              "<b>Commands</b>: /admin /order /find /price /note /priority /assign /refund /done /tickets /close /broadcast "
              "/setoffer /setwelcome /setcontact /setcharge /stats /report /export /backup /addadmin /removeadmin /logs /cancel\n\n"
              "<b>❌ Cancel</b>: koi bhi input beech me rokna ho to Cancel dabao.\n\n"
              "<b>Render free DB (30 din)</b>: bot khud backup bhejta hai. Expiry se pehle naya Postgres banao → "
              "DATABASE_URL badlo → redeploy → backup <code>.json</code> file bhejo caption <code>/restore</code> ke saath (sirf super admin).")


async def menu_router(update, ctx):
    key = LBLREV.get(update.message.text)
    if key is None or (key == "admin" and not await is_admin(update.effective_user.id)): return
    if LBL[key]["h"] and not await is_admin(update.effective_user.id): return
    if key != "cancel": ctx.user_data.clear()
    await MENU_FUNCS[key](update, ctx)


async def do_cancel(update, ctx):
    had = ctx.user_data.get("stage")
    pending = await q("delete from pending_order_edits where user_id=$1 returning order_id", update.effective_user.id, val=True)
    ctx.user_data.clear()
    t = await q("select id from tickets where user_id=$1 and status='open'", update.effective_user.id, val=True)
    kb = IM([[B("🔒 Close ticket", "tk:close", "danger")]]) if t else None
    await update.message.reply_text("❌ Cancel ho gaya. Menu se dobara chuno 👇" if (had or pending) else "ℹ️ Abhi kuch pending nahi tha.",
                                    reply_markup=kb)


async def help_cmd(update, ctx):
    await update.message.reply_text(await setting("help", HELP_USER))
    if await is_admin(update.effective_user.id):
        await update.message.reply_text(HELP_ADMIN)


HITS = defaultdict(deque)
MUTED = {}


def allow(uid, bucket, limit, per):
    """Sliding-window limiter. True if action allowed."""
    now = time.monotonic()
    dq = HITS[(uid, bucket)]
    while dq and now - dq[0] > per: dq.popleft()
    if len(dq) >= limit: return False
    dq.append(now)
    return True


async def gate(update, ctx):
    u = update.effective_user
    if not u or u.id in await admin_ids(): return
    if u.id in BLOCKED:
        if update.callback_query: await update.callback_query.answer("🚫 Access band hai", show_alert=True)
        elif update.message: await update.message.reply_text("🚫 Aapka access band hai.")
        raise ApplicationHandlerStop
    now = time.monotonic()
    if MUTED.get(u.id, 0) > now: raise ApplicationHandlerStop        # muted: silently ignore
    if not allow(u.id, "all", 8, 10):                                # max 8 actions / 10 sec
        if not allow(u.id, "strike", 2, 600):                        # 3rd burst in 10 min -> mute 10 min
            MUTED[u.id] = now + 600
            await notify_admins(ctx, f"🚨 <b>Spam</b>: {esc(u.full_name)} (<code>{u.id}</code>) 10 min ke liye mute hua.",
                                IM([[B("🚫 Block user", f"ad:cub:{u.id}", "danger")]]), category="security")
            await tell(ctx, u.id, "🚫 Bahut zyada requests – 10 minute ke liye mute kiya gaya.")
        elif update.callback_query: await update.callback_query.answer("⏳ Thoda dheere", show_alert=False)
        elif update.message: await update.message.reply_text("⏳ Thoda dheere, bahut jaldi messages aa rahe hain.")
        raise ApplicationHandlerStop


def f(x):
    return "-" if x is None else f"{x:g}"


def card(o):
    return (f"📦 <b>Order #{o['id']}</b>  {STATUS.get(o['status'], o['status'])}\n"
            f"👤 <code>{o['user_id']}</code>\n📍 {esc(o['address'] or '-')}\n🛒 {esc(o['cart_link'] or '-')}\n"
            f"🔢 Qty: {o['qty']}   ⭐ Priority: {o['priority']}\n"
            f"💰 Price: ₹{f(o['price'])} | Palace charge: ₹{f(o['charge'])}\n"
            f"🚚 {esc(o['tracking'] or '-')}\n📝 {esc(o['notes'] or '-')}\n🕒 {o['created'].astimezone(IST):%d-%b %H:%M}")


def admin_kb(o):
    s, i = o["status"], o["id"]
    r = []
    if s == "pending": r.append([B("✅ Accept", f"ad:acc:{i}", "success"), B("❌ Reject", f"ad:rej:{i}", "danger")])
    if s in ("pending", "review_ok", "quoted", "negotiating", "awaiting_pay1"):
        r.append([B("💰 Set Price", f"ad:price:{i}", "primary")])
    if s in ("awaiting_swqr", "awaiting_pay2"): r.append([B("📲 Swiggy QR", f"ad:swqr:{i}", "primary")])
    if s == "processing": r.append([B("🚚 Send Tracking", f"ad:track:{i}", "success")])
    if s == "tracking": r.append([B("✅ Mark Delivered", f"ad:done:{i}", "success")])
    if s in ("awaiting_pay1", "pay1_review", "awaiting_swqr", "awaiting_pay2", "pay2_review", "processing", "tracking"):
        r.append([B("♻️ Refund", f"ad:refund:{i}", "danger")])
    r.append([B("📝 Note", f"ad:note:{i}", "primary"), B("💬 Message user", f"ad:msg:{i}", "primary")])
    r.append([B("🔼 Priority", f"ad:prio:{i}", "primary"), B("📜 History", f"ad:hist:{i}", "primary")])
    r.append([B("✏️ Edit", f"ad:edit:{i}", "primary"), B("👤 Assign", f"ad:asg:{i}", "primary")])
    r.append([B("📍 Request address", f"ad:reqaddr:{i}", "primary"), B("🛒 Request new cart", f"ad:reqcart:{i}", "success")])
    r.append([B("🗑 Delete", f"ad:del:{i}", "danger")])
    return IM(r)


def user_order_kb(o):
    s, i = o["status"], o["id"]
    r = []
    if s == "awaiting_pay1": r.append([B("📤 Send Palace payment proof", f"pf:{i}:1", "success")])
    if s == "awaiting_pay2": r.append([B("📤 Send Swiggy payment proof", f"pf:{i}:2", "success")])
    if s == "quoted" or s == "negotiating":
        r.append([B("✅ Accept", f"qa:{i}", "success"), B("🤝 Negotiate", f"qn:{i}", "primary")])
    if s in DIRECT_CANCEL: r.append([B("🚫 Cancel order", f"qc:{i}", "danger")])
    elif s in ("awaiting_pay1", "pay1_review", "awaiting_swqr", "awaiting_pay2", "pay2_review", "processing", "tracking"):
        r.append([B("🚫 Request cancellation", f"cr:{i}", "danger")])
    if s == "tracking" and o["tracking"]: r.append([IB("🚚 Track order", url=o["tracking"])])
    return IM(r) if r else None


async def tell(ctx, uid, text, kb=None, photo=None):
    try:
        if photo: return await ctx.bot.send_photo(uid, photo, caption=text, reply_markup=kb)
        return await ctx.bot.send_message(uid, text, reply_markup=kb)
    except TelegramError as e:
        log.warning("send to %s failed: %s", uid, e)


FOCUS_CATEGORIES = {
    "orders": "🛒 Orders", "support": "🎫 Help / Support", "customers": "👤 Customers",
    "payments": "💳 Payments", "corrections": "📍 Cart / Address", "delivery": "🚚 Delivery",
    "reviews": "⭐ Reviews", "general": "🔔 General", "database": "🗄 Database / Backup",
    "reminders": "⏰ Reminders", "security": "🔐 Security",
}

async def focus_muted(category):
    if category == "system" or await setting("focus_master", "0") != "1":
        return False
    until = await setting("focus_until", "")
    if until:
        try:
            if datetime.now(timezone.utc) >= datetime.fromisoformat(until): return False
        except ValueError: pass
    return await setting(f"focus_mute_{category}", "1") == "1"


async def _send_admin_notification(ctx, aid, body, photo=None, doc=None, keyboard=None, user_id=None, ticket_id=None):
    kb = IM.de_json(json.loads(keyboard), ctx.bot) if keyboard else None
    if photo: m = await ctx.bot.send_photo(aid, photo, caption=body, reply_markup=kb)
    elif doc: m = await ctx.bot.send_document(aid, doc, caption=body, reply_markup=kb)
    else: m = await ctx.bot.send_message(aid, body, reply_markup=kb)
    if user_id and ticket_id:
        await q("insert into msgmap(admin_id,msg_id,user_id,ticket_id) values($1,$2,$3,$4) on conflict do nothing",
                aid, m.message_id, user_id, ticket_id, exe=True)
    return m


async def notify_admins(ctx, text, kb=None, photo=None, doc=None, category="general", user_id=None, ticket_id=None):
    out = []
    keyboard = json.dumps(kb.to_dict()) if kb else None
    muted = await focus_muted(category)
    for aid in await admin_ids():
        try:
            if muted:
                duplicate = await q("select 1 from admin_notifications where admin_id=$1 and category=$2 and body=$3 and created>now()-interval '10 seconds'",
                                    aid, category, text, val=True)
                if not duplicate:
                    await q("insert into admin_notifications(admin_id,category,body,photo_id,doc_id,keyboard,user_id,ticket_id) values($1,$2,$3,$4,$5,$6,$7,$8)",
                            aid, category, text, photo, doc, keyboard, user_id, ticket_id, exe=True)
            else:
                m = await _send_admin_notification(ctx, aid, text, photo, doc, keyboard, user_id, ticket_id)
                out.append((aid, m))
        except TelegramError as e:
            log.warning("admin %s notification failed: %s", aid, e)
    return out


async def flush_admin_notifications(ctx, aid, limit=50, category=None):
    rows = await q("select * from admin_notifications where admin_id=$1 and ($3::text is null or category=$3) order by id limit $2", aid, limit, category)
    if not rows: return 0, 0
    total = await q("select count(*) from admin_notifications where admin_id=$1 and ($2::text is null or category=$2)", aid, category, val=True)
    try: await ctx.bot.send_message(aid, f"🔔 Focus summary: {total} muted notifications. Sending {len(rows)}.")
    except TelegramError: return 0, total
    sent = 0
    for row in rows:
        try:
            await _send_admin_notification(ctx, aid, row["body"], row["photo_id"], row["doc_id"], row["keyboard"], row["user_id"], row["ticket_id"])
            await q("delete from admin_notifications where id=$1", row["id"], exe=True)
            sent += 1
            await asyncio.sleep(0.12)
        except TelegramError as e:
            log.warning("queued notification %s failed: %s", row["id"], e)
            break
    remain = await q("select count(*) from admin_notifications where admin_id=$1 and ($2::text is null or category=$2)", aid, category, val=True)
    return sent, remain


async def focus_screen(target, aid):
    master = await setting("focus_master", "0") == "1"
    until = await setting("focus_until", "")
    pending = await q("select count(*) from admin_notifications where admin_id=$1", aid, val=True)
    lines = [f"Master: <b>{'ON' if master else 'OFF'}</b>", f"Duration: <b>{until or 'Unlimited / manual OFF'}</b>",
             f"Queued alerts: <b>{pending}</b>", "Sub-switch ON = category muted while Master is ON."]
    kb = [[B("🔴 Focus OFF" if master else "🟢 Focus ON", "ad:focusmaster", "danger" if master else "success")]]
    for key, label in FOCUS_CATEGORIES.items():
        muted = await setting(f"focus_mute_{key}", "1") == "1"
        kb.append([B(f"{'🔕' if muted else '🔔'} {label}", f"ad:focuscat:{key}", "danger" if muted else "success")])
    kb.extend([[B("15 min", "ad:focusdur:15"), B("30 min", "ad:focusdur:30"), B("60 min", "ad:focusdur:60"), B("120 min", "ad:focusdur:120")],
               [B("♾ Unlimited", "ad:focusdur:0"), B(f"📨 Send queued ({pending})", "ad:focusflush", "success")],
               [B("⬅️ Panel", "ad:panel")]])
    await target.reply_text("🔕 <b>Smart Admin Control Center</b>\n\n" + "\n".join(lines) +
                            "\n\n🚨 System / emergency errors always bypass Focus Mode.", reply_markup=IM(kb))


async def focus_expiry_job(ctx):
    if await setting("focus_master", "0") != "1": return
    until = await setting("focus_until", "")
    if not until: return
    try: expired = datetime.now(timezone.utc) >= datetime.fromisoformat(until)
    except ValueError: expired = False
    if expired:
        await set_setting("focus_master", "0")
        await set_setting("focus_until", "")
        for aid in await admin_ids():
            await flush_admin_notifications(ctx, aid)
            try: await ctx.bot.send_message(aid, "⏱ Focus timer complete. Normal notifications restored.")
            except TelegramError: pass


async def get_order(oid):
    return await q("select * from orders where id=$1", oid, one=True)


def nums(t):
    try: return [float(x) for x in t.replace(",", " ").replace("₹", " ").split()]
    except ValueError: return None


# ------------------------------------------------------------ CUSTOMER SIDE
async def upsert_user(u):
    new = await q("insert into users(id,name,username) values($1,$2,$3) on conflict(id) do update set name=$2, username=$3 "
                  "returning (xmax=0)", u.id, u.full_name, u.username, val=True)
    return new


async def start(update: Update, ctx):
    u = update.effective_user
    ctx.user_data.clear()
    if await upsert_user(u):
        await notify_admins(ctx, f"🆕 <b>New customer</b>: {esc(u.full_name)} (<code>{u.id}</code>) @{u.username or '-'}", category="customers")
    adm = await is_admin(u.id)
    txt = await setting("welcome", "👑 <b>Welcome to Swiggy Palace</b>\n\nBina login ke seedha order karo.\nNeeche menu se option chuno 👇")
    await update.message.reply_text(txt, reply_markup=main_kb(adm))
    await send_review_card(update.message)


async def new_order(update, ctx):
    uid = update.effective_user.id
    busy = await q(f"select id from orders where user_id=$1 and status not in {FINISHED} order by id desc limit 1", uid, one=True)
    if busy:
        return await update.message.reply_text(
            f"⚠️ Order #{busy['id']} abhi active hai. Ek time par sirf 1 order ho sakta hai – pehle ise complete/cancel karo.",
            reply_markup=IM([[B("📦 View order", f"ord:{busy['id']}", "primary")]]))
    if not await is_admin(uid):
        maxd = int(float(await setting("max_orders_day", "10")))
        if await q("select count(*) from orders where user_id=$1 and created>now()-interval '24 hours'", uid, val=True) >= maxd:
            return await update.message.reply_text("🚫 Aaj ki order limit poori ho gayi. Kal try karo ya Support se contact karo.")
    ctx.user_data.clear()
    ctx.user_data.update(stage="address", draft={})
    await update.message.reply_text("📍 <b>Step 1/4</b> – Apna <b>Swiggy address link</b> bhejo (https://...)")


async def my_orders(update, ctx):
    rows = await q("select * from orders where user_id=$1 and status not in ('delivered','rejected','cancelled','refunded') "
                   "order by id desc limit 20", update.effective_user.id)
    if not rows: return await update.message.reply_text("📦 Koi active order nahi hai.")
    kb = IM([[B(f"#{o['id']} • {STATUS[o['status']]}", f"ord:{o['id']}", "primary")] for o in rows])
    await update.message.reply_text("📦 <b>Aapke active orders</b>", reply_markup=kb)


async def history(update, ctx):
    rows = await q("select * from orders where user_id=$1 and status in ('delivered','rejected','cancelled','refunded') "
                   "order by id desc limit 20", update.effective_user.id)
    if not rows: return await update.message.reply_text("📜 Abhi koi purana order nahi.")
    kb = IM([[B(f"#{o['id']} • {STATUS[o['status']]}", f"ord:{o['id']}")] for o in rows])
    await update.message.reply_text("📜 <b>Order history</b>", reply_markup=kb)


async def offer(update, ctx):
    await update.message.reply_text(await offer_text(), reply_markup=IM([[B("🔄 Refresh", "offer", "primary")]]))


async def offer_text():
    t = await setting("offer", "Aaj ka koi offer set nahi hai.")
    return f"🎁 <b>Today's Offer</b>\n\n{t}\n\n🕒 Updated {datetime.now(IST):%d-%b %H:%M:%S}"


async def contact(update, ctx):
    await update.message.reply_text(await setting("contact", "📞 Contact ke liye 💬 Support dabao."))


async def support(update, ctx):
    u = update.effective_user
    t = await q("select id from tickets where user_id=$1 and status='open'", u.id, one=True)
    if t:
        return await update.message.reply_text(
            f"🎫 Ticket #{t['id']} pehle se open hai. Seedha message likho, admin ko mil jayega.",
            reply_markup=IM([[B("🔒 Close ticket", "tk:close", "danger")]]))
    if await q("select 1 from tickets where user_id=$1 and closed_at > now() - interval '2 minutes'", u.id, val=True):
        return await update.message.reply_text("⏳ Ticket abhi close hua hai, 2 minute baad naya ticket kholo.")
    if await q("select count(*) from tickets where user_id=$1 and created > now() - interval '24 hours'", u.id, val=True) >= 5:
        return await update.message.reply_text("🚫 Aaj ke liye ticket limit poori ho gayi.")
    try:
        t = await q("insert into tickets(user_id) values($1) returning id", u.id, val=True)
    except asyncpg.UniqueViolationError:
        return await update.message.reply_text("🎫 Aapka ticket pehle se open hai.")
    await update.message.reply_text(
        f"🎫 <b>Ticket #{t} open ho gaya</b>\nAb apna message (text/photo) bhejo – live chat chalu hai.",
        reply_markup=IM([[B("🔒 Close ticket", "tk:close", "danger")]]))
    await notify_admins(ctx, f"🎫 <b>New ticket #{t}</b> from {esc(u.full_name)} (<code>{u.id}</code>)",
                        IM([[B("📂 Open ticket", f"ad:tk:{t}", "danger")]]), category="support")


def stars(n):
    return "★" * n + "☆" * (5 - n)


def first_name(name):
    return ((name or "User").split() or ["User"])[0][:15]


def rate_kb():
    return IM([[B("⭐" * n, f"rate:{n}", "success") for n in (1, 2, 3)], [B("⭐" * n, f"rate:{n}", "success") for n in (4, 5)]])


def review_kb():
    return IM([[B("📖 All reviews", "rv:list:0", "primary"), B("✍️ Write review", "rv:write", "success")],
               [B("🔄 Refresh", "rv:refresh", "primary")]])


async def review_card():
    cols = ", ".join(f"count(*) filter (where stars={i}) s{i}" for i in range(1, 6))
    r = await q(f"select count(*) n, coalesce(avg(stars),0) a, {cols} from reviews", one=True)
    n = r["n"]
    if not n:
        return "⭐ <b>Customer Reviews</b>\nAbhi koi review nahi – pehla review aap do! 👇"
    avg = float(r["a"])
    lines = [f"⭐ <b>{avg:.1f}</b>  {stars(round(avg))}  •  {n} reviews", ""]
    for i in range(5, 0, -1):
        c = r[f"s{i}"]
        full = round(c / n * 10)
        lines.append(f"{i}★ {'█' * full}{'░' * (10 - full)} {c}")
    rec = await q("select r.stars, r.text, r.verified, u.name from reviews r left join users u on u.id=r.user_id "
                  "where r.text is not null and r.text<>'' order by r.created desc limit 3")
    if rec: lines.append("\n🗣 <b>Latest reviews</b>")
    for x in rec:
        lines.append(f"{stars(x['stars'])} <b>{esc(first_name(x['name']))}</b>{' ✅' if x['verified'] else ''}\n{esc(x['text'][:160])}")
    lines.append(f"\n✅ = delivered order wale customer\n🕒 Live • {datetime.now(IST):%d-%b %H:%M:%S}")
    return "\n".join(lines)


async def send_review_card(target):
    await target.reply_text(await review_card(), reply_markup=review_kb())


async def reviews_page(target, page):
    total = await q("select count(*) from reviews", val=True)
    rows = await q("select r.stars, r.text, r.verified, r.created, u.name from reviews r left join users u on u.id=r.user_id "
                   "order by r.created desc limit 5 offset $1", page * 5)
    body = "\n\n".join(
        f"{stars(x['stars'])} <b>{esc(first_name(x['name']))}</b>{' ✅' if x['verified'] else ''} • {x['created'].astimezone(IST):%d %b}\n"
        f"{esc(x['text']) if x['text'] else '<i>(sirf rating)</i>'}" for x in rows) or "Abhi koi review nahi."
    kb = []
    n = nav("rv:list", page, total, 5)
    if n: kb.append(n)
    kb.append([B("✍️ Write review", "rv:write", "success"), B("🔄 Live summary", "rv:refresh", "primary")])
    await target.reply_text(f"📖 <b>All reviews</b> ({total})\n\n{body}", reply_markup=IM(kb))


async def rate(update, ctx):
    await send_review_card(update.message)




async def tip(update, ctx):
    kb = IM([[B(f"₹{a}", f"tip:{a}", "success") for a in (10, 20, 50)], [B("₹100", "tip:100", "success"), B("Custom", "tip:0", "primary")]])
    await update.message.reply_text("💝 <b>Tip</b> dene ke liye amount chuno (optional, bahut shukriya!)", reply_markup=kb)


async def send_palace_qr(ctx, uid, caption, kb=None):
    qr = await setting("palace_qr")
    if qr: return await tell(ctx, uid, caption, kb, photo=qr)
    await tell(ctx, uid, caption + "\n\n⚠️ Palace QR abhi set nahi hai, admin jald bhejega.", kb)
    await notify_admins(ctx, "⚠️ Palace QR set nahi hai! Photo bhejo caption <code>/setpalaceqr</code> ke saath.", category="general")


async def proceed_after_accept(ctx, o):
    """Customer accepted the price."""
    oid = o["id"]
    if (o["charge"] or 0) > 0:
        await q("update orders set status='awaiting_pay1' where id=$1", oid, exe=True)
        await ev(oid, "Customer accepted price")
        await send_palace_qr(ctx, o["user_id"],
                             f"💳 <b>Payment 1 – Palace</b>\nOrder #{oid}\nPay: <b>₹{f(o['charge'])}</b>\nPayment ke baad screenshot ya UTR bhejo.",
                             IM([[B("📤 Send proof", f"pf:{oid}:1", "success")]]))
    else:
        await q("update orders set status='awaiting_swqr' where id=$1", oid, exe=True)
        await ev(oid, "Customer accepted price (no palace charge)")
        await tell(ctx, o["user_id"], f"✅ Order #{oid} confirmed. Admin jald Swiggy QR bhejega.")
        o = await get_order(oid)
        await notify_admins(ctx, f"📲 Order #{oid}: price accepted – Swiggy QR upload karo.", admin_kb(o), category="orders")


async def send_quote(ctx, o):
    p, c = o["price"] or 0, o["charge"] or 0
    await tell(ctx, o["user_id"],
               f"💰 <b>Order #{o['id']} – Price</b>\n🛒 Swiggy amount: ₹{f(p)}\n🏛 Palace charge: ₹{f(c)}\n<b>Total: ₹{f(p + c)}</b>",
               IM([[B("✅ Accept", f"qa:{o['id']}", "success"), B("🤝 Negotiate", f"qn:{o['id']}", "primary")],
                   [B("🚫 Cancel", f"qc:{o['id']}", "danger")]]))


async def save_proof(update, ctx, oid, pst):
    m = update.message
    if not allow(update.effective_user.id, "proof", 6, 300):
        return await m.reply_text("⏳ Bahut baar try kiya, 5 minute baad dobara try karo.")
    fid = fu = utr = kind = None
    if m.photo:
        p = m.photo[-1]
        if (p.file_size or 0) > MAX_FILE: return await m.reply_text("⚠️ File 10MB se chhoti honi chahiye.")
        fid, fu, kind = p.file_id, p.file_unique_id, "photo"
    elif m.document and (m.document.mime_type or "").startswith("image/"):
        if (m.document.file_size or 0) > MAX_FILE: return await m.reply_text("⚠️ File 10MB se chhoti honi chahiye.")
        fid, fu, kind = m.document.file_id, m.document.file_unique_id, "doc"
    elif m.text:
        utr = m.text.strip().upper().replace(" ", "")
        if not UTR_RE.match(utr): return await m.reply_text("⚠️ UTR galat hai (10-22 letters/digits). Dobara bhejo ya screenshot do.")
    else:
        return await m.reply_text("⚠️ Screenshot (image) ya UTR text bhejo.")
    o = await get_order(oid)
    if not o or o["user_id"] != update.effective_user.id or o["status"] != f"awaiting_pay{pst}":
        ctx.user_data.clear()
        return await m.reply_text("⚠️ Is order ke liye ab payment proof nahi chahiye.")
    if await q("select 1 from payments where order_id=$1 and stage=$2 and state='pending'", oid, pst, val=True):
        return await m.reply_text("⏳ Proof pehle se submit hai, verification pending.")
    if (fu and await q("select 1 from payments where file_uid=$1", fu, val=True)) or \
       (utr and await q("select 1 from payments where utr=$1", utr, val=True)):
        return await m.reply_text("🚫 Ye proof/UTR pehle use ho chuka hai. Sahi proof bhejo.")
    pid = await q("insert into payments(order_id,stage,kind,file_id,file_uid,utr) values($1,$2,$3,$4,$5,$6) returning id",
                  oid, pst, kind, fid, fu, utr, val=True)
    await q("update orders set status=$2 where id=$1", oid, f"pay{pst}_review", exe=True)
    await ev(oid, f"Payment {pst} proof submitted")
    ctx.user_data.clear()
    await m.reply_text("✅ Proof mil gaya. Admin verify karke update dega.")
    kb = IM([[B("✅ Verify", f"ad:pv:{pid}:ok", "success"), B("❌ Reject", f"ad:pv:{pid}:no", "danger")],
             [B("⏳ Pending", f"ad:pv:{pid}:pend", "primary")]])
    cap = f"💳 <b>Payment {pst} proof</b> – Order #{oid}\nUTR: <code>{utr or '-'}</code>"
    await notify_admins(ctx, cap, kb, photo=fid if kind == "photo" else None, doc=fid if kind == "doc" else None, category="payments")


async def forward_ticket(update, ctx, t):
    m, u = update.message, update.effective_user
    body = m.text or m.caption or ""
    if len(body) > 1000: return await m.reply_text("⚠️ Message bahut lamba hai (max 1000 characters).")
    if not allow(u.id, "tk", 5, 60): return await m.reply_text("⏳ Thoda ruko, bahut jaldi messages aa rahe hain.")
    await q("insert into tmsgs(ticket_id,sender,text) values($1,'user',$2)", t["id"], ("[photo] " if m.photo else "") + body, exe=True)
    head = f"🎫 <b>Ticket #{t['id']}</b> – {esc(u.full_name)} (<code>{u.id}</code>)\n"
    await notify_admins(ctx, head + esc(m.caption or m.text or "[unsupported message]"),
                        photo=m.photo[-1].file_id if m.photo else None, category="support",
                        user_id=u.id, ticket_id=t["id"])
    await q("update tickets set unanswered=true where id=$1", t["id"], exe=True)


async def user_stage(update, ctx, st):
    m = update.message
    txt = (m.text or "").strip()
    d = ctx.user_data.setdefault("draft", {})
    if st == "address":
        if not URL_RE.match(txt): return await m.reply_text("⚠️ Valid address link bhejo (https://...)")
        d["address"] = txt; ctx.user_data["stage"] = "cart"
        return await m.reply_text("🛒 <b>Step 2/4</b> – Ab <b>Swiggy cart link</b> bhejo")
    if st == "cart":
        if not URL_RE.match(txt): return await m.reply_text("⚠️ Valid cart link bhejo (https://...)")
        if await q("select 1 from orders where user_id=$1 and cart_link=$2 and created>now()-interval '24 hours' "
                   "and status not in ('rejected','cancelled')", update.effective_user.id, txt, val=True):
            ctx.user_data.clear()
            return await m.reply_text("🚫 Ye cart link se order pehle se bana hai (duplicate).")
        d["cart"] = txt; ctx.user_data["stage"] = "shot"
        return await m.reply_text("📸 <b>Step 3/4</b> – Cart ka <b>screenshot</b> bhejo",
                                  reply_markup=IM([[B("⏭ Skip", "skip:shot", "primary")]]))
    if st == "shot":
        if not m.photo: return await m.reply_text("⚠️ Photo bhejo ya Skip dabao.")
        if (m.photo[-1].file_size or 0) > MAX_FILE: return await m.reply_text("⚠️ File 10MB se chhoti ho.")
        d["shot"] = m.photo[-1].file_id; ctx.user_data["stage"] = "qty"
        return await m.reply_text("🔢 <b>Step 4/4</b> – Quantity / bulk (number, 1-500)?")
    if st == "qty":
        if not txt.isdigit() or not 1 <= int(txt) <= 500: return await m.reply_text("⚠️ 1 se 500 ke beech number bhejo.")
        return await create_order(update, ctx, int(txt))
    if st == "proof":
        return await save_proof(update, ctx, ctx.user_data["oid"], ctx.user_data["pst"])
    if st == "counter":
        v = nums(txt)
        if not v or len(v) != 1 or v[0] <= 0: return await m.reply_text("⚠️ Sirf amount likho, jaise 400")
        oid = ctx.user_data["oid"]; ctx.user_data.clear()
        await q("update orders set status='negotiating' where id=$1 and status in ('quoted','negotiating')", oid, exe=True)
        await ev(oid, f"Customer counter offer ₹{f(v[0])}")
        await m.reply_text("🤝 Aapka offer admin ko bhej diya.")
        o = await get_order(oid)
        return await notify_admins(ctx, f"🤝 Order #{oid}: customer offer <b>₹{f(v[0])}</b> (admin price ₹{f(o['price'])})",
                                   IM([[B("✅ Accept offer", f"ad:ctr:{oid}:{v[0]:g}", "success"),
                                        B("💰 New price", f"ad:price:{oid}", "primary")]]), category="orders")
    if st == "review":
        rid = ctx.user_data["rid"]
        await q("update reviews set text=$2 where id=$1", rid, txt[:500], exe=True)
        review = await q("select stars from reviews where id=$1", rid, one=True)
        ctx.user_data.clear()
        await notify_admins(ctx, f"⭐ <b>New customer review</b>\nRating: {review['stars'] if review else '-'} / 5\nCustomer: <code>{u.id}</code>\n{esc(txt[:500])}", category="reviews")
        return await m.reply_text("🙏 Review ke liye shukriya!")
    if st == "tipproof":
        aid = ctx.user_data.get("tip")
        ctx.user_data.clear()
        await m.reply_text("🙏 Tip ke liye shukriya!")
        return await notify_admins(ctx, f"💝 Tip ₹{aid} proof from <code>{update.effective_user.id}</code>: {esc(txt)}",
                                   photo=m.photo[-1].file_id if m.photo else None, category="payments")
    ctx.user_data.clear()


async def create_order(update, ctx, qty):
    u, d = update.effective_user, ctx.user_data["draft"]
    if await q(f"select 1 from orders where user_id=$1 and status not in {FINISHED}", u.id, val=True):
        ctx.user_data.clear()
        return await update.message.reply_text("⚠️ Aapka ek order pehle se active hai.")
    oid = await q("insert into orders(user_id,address,cart_link,cart_file,qty) values($1,$2,$3,$4,$5) returning id",
                  u.id, d["address"], d["cart"], d.get("shot"), qty, val=True)
    await ev(oid, "Order created")
    ctx.user_data.clear()
    await update.message.reply_text(f"✅ <b>Order #{oid} submit ho gaya!</b>\nAdmin review karke price bhejega.")
    o = await get_order(oid)
    await notify_admins(ctx, "🆕 <b>New order</b>\n" + card(o), admin_kb(o), photo=d.get("shot"), category="orders")
    if d.get("shot"): pass


# ---------------------------------------------------------------- ADMIN SIDE
async def panel_send(target):
    c = {k: await q("select count(*) from orders where status=any($1)", list(v), val=True) for k, v in GROUPS.items()}
    tk = await q("select count(*) from tickets where status='open'", val=True)
    kb = IM([[B(f"🆕 New ({c['new']})", "ad:list:new", "success"), B(f"⏳ Pending ({c['pend']})", "ad:list:pend", "primary")],
             [B(f"⚙️ Active ({c['active']})", "ad:list:active", "primary"), B(f"✅ Completed ({c['done']})", "ad:list:done", "success")],
             [B(f"❌ Rejected ({c['rej']})", "ad:list:rej", "danger"), B(f"🎫 Tickets ({tk})", "ad:tickets", "danger")],
             [B("👥 Customers", "ad:cust:0", "primary"), B("📊 Reports", "ad:reps", "primary")],
             [B("📢 Broadcast", "ad:bc", "primary"), B("🎁 Offer", "ad:offer", "primary")],
             [B("🖼 Palace QR", "ad:pqr", "primary"), B("✏️ Edit Menu", "ad:menu", "primary")],
             [B("⚙️ Settings", "ad:settings", "primary"), B("🗄 Storage", "ad:storage", "primary")],
             [B("📤 Export CSV", "ad:export", "success"), B("💾 Backup", "ad:backup", "success")],
             [B("🔎 Find order", "ad:find", "primary"), B("📈 Stats", "ad:stats", "primary")],
             [B("🔕 Smart Focus", "ad:focus", "success")],
             [B("❓ Admin Guide", "ad:guide", "primary")]])
    await target.reply_text("🛠 <b>Admin Dashboard</b>\nHelp: /help", reply_markup=kb)


async def admin_panel(update, ctx):
    if await is_admin(update.effective_user.id): await panel_send(update.message)


async def db_size_mb():
    return float(await q("select pg_database_size(current_database())", val=True)) / 1048576


async def stats_text():
    async def n(w=""):
        return await q(f"select count(*) from orders {w}", val=True)
    arch = await q("select coalesce(sum(orders),0) o, coalesce(sum(delivered),0) d, coalesce(sum(revenue),0) r from archive", one=True)
    rev = float(await q("select coalesce(sum(coalesce(price,0)+coalesce(charge,0)),0) from orders where status='delivered'", val=True)) + float(arch["r"])
    cust = await q("select count(*) from users", val=True)
    pend = await q("select count(*) from orders where status=any($1)", list(GROUPS["pend"] + GROUPS["new"]), val=True)
    today = await n("where created>=date_trunc('day',now())")
    done = await n("where status='delivered'") + arch["d"]
    bad = await n("where status in ('cancelled','rejected','refunded')")
    avg = await q("select round(avg(stars),2) from reviews", val=True)
    return (f"📊 <b>Stats</b>\n👥 Customers: {cust}\n📦 Orders (total): {await n() + arch['o']}\n📅 Today: {today}\n⏳ Pending: {pend}\n"
            f"✅ Completed: {done}\n🚫 Cancelled/Rejected: {bad}\n💰 Revenue (delivered): ₹{f(rev)}\n"
            f"⭐ Avg rating: {avg or '-'}\n💾 DB: {await db_size_mb():.1f} MB")


async def report(period):
    unit = {"daily": "day", "weekly": "week", "monthly": "month"}[period]
    r = await q(f"select count(*) c, count(*) filter (where status='delivered') d, "
                f"coalesce(sum(coalesce(price,0)+coalesce(charge,0)) filter (where status='delivered'),0) rev, "
                f"count(distinct user_id) u from orders where created>=date_trunc('{unit}',now())", one=True)
    return f"📈 <b>{period.title()} report</b>\nOrders: {r['c']}\nDelivered: {r['d']}\nCustomers: {r['u']}\nRevenue: ₹{f(float(r['rev']))}"


def nav(prefix, page, total, size=10):
    r = []
    if page > 0: r.append(B("⬅️ Prev", f"{prefix}:{page - 1}", "primary"))
    if (page + 1) * size < total: r.append(B("Next ➡️", f"{prefix}:{page + 1}", "primary"))
    return r


async def show_list(target, group, page=0):
    st = list(GROUPS[group])
    total = await q("select count(*) from orders where status=any($1)", st, val=True)
    rows = await q("select * from orders where status=any($1) order by priority desc, id desc limit 10 offset $2", st, page * 10)
    if not rows: return await target.reply_text("Koi order nahi.")
    kb = [[B(f"#{o['id']} • {STATUS[o['status']]} • ₹{f(o['price'])}", f"ad:view:{o['id']}", "primary")] for o in rows]
    n = nav(f"ad:list:{group}", page, total)
    if n: kb.append(n)
    kb.append([B("⬅️ Panel", "ad:panel")])
    await target.reply_text(f"📋 <b>{group.upper()}</b> orders ({total})", reply_markup=IM(kb))


# ---- menu editor
async def menu_screen(target):
    kb = [[B(f"{'🙈' if v['h'] else '✏️'} {v['t']}", f"ad:mk:{k}", v["s"] or "primary")] for k, v in LBL.items()]
    kb.append([B("📲 Push menu to all users", "ad:mpush", "success")])
    kb.append([B("⬅️ Panel", "ad:panel")])
    await target.reply_text("✏️ <b>Menu editor</b>\nButton chuno → rename / colour / hide.", reply_markup=IM(kb))


async def menu_key(target, k):
    v = LBL[k]
    kb = IM([[B("✏️ Rename", f"ad:mr:{k}", "primary"), B("🎨 Colour", f"ad:mc:{k}", v["s"] or "primary")],
             [B("👁 Show/Hide", f"ad:mh:{k}", "primary"), B("♻️ Reset", f"ad:mz:{k}", "danger")],
             [B("⬅️ Back", "ad:menu")]])
    await target.reply_text(f"🔘 <b>{esc(v['t'])}</b>\nColour: {v['s'] or 'default'}\nStatus: {'Hidden 🙈' if v['h'] else 'Visible 👁'}", reply_markup=kb)


async def set_lbl(k, field, val):
    await set_setting(f"{field}:{k}", val)
    await load_cache()


async def push_menu(ctx, target):
    users = await q("select id from users where not coalesce(blocked,false)")
    admins = await admin_ids()
    n = 0
    for r in users:
        try:
            await ctx.bot.send_message(r["id"], "🔄 Menu update ho gaya.", reply_markup=main_kb(r["id"] in admins)); n += 1
        except TelegramError: pass
        await asyncio.sleep(0.05)
    await target.reply_text(f"✅ {n} users ko naya menu bheja.")


# ---- settings
SETTING_KEYS = {"welcome": ("👋 Welcome text", "text"), "contact": ("📞 Contact text", "text"), "help": ("ℹ️ Help text", "text"),
                "default_charge": ("🏛 Default Palace charge ₹", "num"), "auto_min": ("⏱ Auto-deliver (min)", "num"),
                "keep_days": ("🗑 Keep finished orders (days)", "num"), "backup_days": ("💾 Auto-backup every (days)", "num"),
                "max_orders_day": ("📦 Max orders / user / day", "num")}
SET_DEF = {"default_charge": "0", "auto_min": str(AUTO_DELIVER_MIN), "keep_days": "90", "backup_days": "7", "max_orders_day": "10"}
SET_MIN = {"default_charge": 0, "auto_min": 1, "keep_days": 7, "backup_days": 1, "max_orders_day": 1}


async def settings_screen(target):
    lines = []
    for k, (label, kind) in SETTING_KEYS.items():
        val = await setting(k, SET_DEF.get(k)) if kind == "num" else ("custom ✅" if await setting(k) else "default")
        lines.append(f"{label}: <b>{val}</b>")
    kb = [[B(v[0], f"ad:set:{k}", "primary")] for k, v in SETTING_KEYS.items()]
    kb.append([B("⬅️ Panel", "ad:panel")])
    await target.reply_text("⚙️ <b>Bot settings</b>\n" + "\n".join(lines) + f"\n\n👮 Admins: <code>{', '.join(map(str, sorted(await admin_ids())))}</code>\n"
                            "(admin add/remove: /addadmin /removeadmin)", reply_markup=IM(kb))


# ---- customers
async def cust_list(target, page):
    total = await q("select count(*) from users", val=True)
    rows = await q("select u.id,u.name,u.blocked,(select count(*) from orders o where o.user_id=u.id) n from users u "
                   "order by u.created desc limit 10 offset $1", page * 10)
    kb = [[B(f"{'🚫' if r['blocked'] else '👤'} {(r['name'] or '-')[:20]} • {r['n']}", f"ad:cu:{r['id']}", "primary")] for r in rows]
    n = nav("ad:cust", page, total)
    if n: kb.append(n)
    kb.append([B("⬅️ Panel", "ad:panel")])
    await target.reply_text(f"👥 <b>Customers</b> ({total})", reply_markup=IM(kb))


async def cust_view(target, uid):
    u = await q("select * from users where id=$1", uid, one=True)
    if not u: return await target.reply_text("User nahi mila.")
    st = await q("select count(*) n, count(*) filter (where status='delivered') d, "
                 "coalesce(sum(coalesce(price,0)+coalesce(charge,0)) filter (where status='delivered'),0) s from orders where user_id=$1", uid, one=True)
    kb = IM([[B("📦 Orders", f"ad:cuo:{uid}", "primary"), B("✅ Unblock" if u["blocked"] else "🚫 Block", f"ad:cub:{uid}",
                                                           "success" if u["blocked"] else "danger")],
             [B("💬 Message", f"ad:cum:{uid}", "primary"), B("⬅️ Back", "ad:cust:0")]])
    await target.reply_text(f"👤 <b>{esc(u['name'] or '-')}</b>\nID: <code>{uid}</code>  @{u['username'] or '-'}\n"
                            f"Joined: {u['created'].astimezone(IST):%d-%b-%Y}\nOrders: {st['n']} | Delivered: {st['d']}\n"
                            f"Spent: ₹{f(float(st['s']))}\nStatus: {'🚫 Blocked' if u['blocked'] else '✅ Active'}", reply_markup=kb)


# ---- storage / retention / backup / restore
BACKUP_TABLES = ("users", "admins", "settings", "orders", "events", "payments", "tickets", "reviews", "tips", "archive", "tmsgs", "pending_order_edits", "admin_notifications")
TS_COLS = {"created", "updated", "track_at", "closed_at"}
FINISHED = "('delivered','rejected','cancelled','refunded')"


async def purge(days):
    """Archive totals of finished orders older than `days`, then delete them (+events/payments) and old logs/tickets."""
    await q(f"""with gone as (delete from orders where status in {FINISHED} and updated < now() - make_interval(days => $1)
                  returning id, created, status, price, charge),
                e as (delete from events where order_id in (select id from gone)),
                p as (delete from payments where order_id in (select id from gone))
                insert into archive(day,orders,delivered,revenue)
                select created::date, count(*), count(*) filter (where status='delivered'),
                       coalesce(sum(coalesce(price,0)+coalesce(charge,0)) filter (where status='delivered'),0)
                from gone group by 1
                on conflict (day) do update set orders=archive.orders+excluded.orders,
                  delivered=archive.delivered+excluded.delivered, revenue=archive.revenue+excluded.revenue""", days, exe=True)
    await q("delete from events where created < now() - make_interval(days => $1)", days, exe=True)
    await q("delete from logs where created < now() - make_interval(days => $1)", days, exe=True)
    await q("delete from msgmap where ticket_id in (select id from tickets where status='closed' and closed_at < now() - make_interval(days => $1))", days, exe=True)
    await q("delete from tmsgs where ticket_id in (select id from tickets where status='closed' and closed_at < now() - make_interval(days => $1))", days, exe=True)
    await q("delete from tickets where status='closed' and closed_at < now() - make_interval(days => $1)", days, exe=True)
    await q("delete from pending_order_edits p where not exists(select 1 from orders o where o.id=p.order_id)", exe=True)


async def storage_screen(target):
    size = await db_size_mb()
    keep = int(float(await setting("keep_days", SET_DEF["keep_days"])))
    cnt = {t: await q(f"select count(*) from {t}", val=True) for t in ("users", "orders", "events", "payments", "tickets")}
    created = await setting("db_created")
    age = (datetime.now(timezone.utc) - datetime.fromisoformat(created)).days if created else 0
    await target.reply_text(
        f"🗄 <b>Storage</b>\nDB size: <b>{size:.1f} MB</b> / {DB_LIMIT_MB} MB ({size / DB_LIMIT_MB * 100:.1f}%)\n"
        f"Rows → users {cnt['users']}, orders {cnt['orders']}, events {cnt['events']}, payments {cnt['payments']}, tickets {cnt['tickets']}\n\n"
        f"🕒 DB age: <b>{age} din</b> (Render free DB {DB_EXPIRY_DAYS} din me expire hota hai)\n"
        f"🧹 Auto-clean: finished orders {keep} din baad archive + delete (totals/revenue bache rehte hain)\n"
        f"💡 Photos DB me save nahi hoti (sirf Telegram file-id), isliye 100+ orders/din me bhi DB bahut chhota rehta hai.",
        reply_markup=IM([[B("🧹 Clean now", "ad:clean", "primary"), B("💾 Backup now", "ad:backup", "success")], [B("⬅️ Panel", "ad:panel")]]))


async def make_backup():
    data = {t: json.loads(await q(f"select coalesce(json_agg(x),'[]'::json) from {t} x", val=True)) for t in BACKUP_TABLES}
    return json.dumps(data, default=str).encode()


async def auto_backup(ctx, caption="💾 Auto backup"):
    data, name = await make_backup(), f"backup_{datetime.now(IST):%Y%m%d_%H%M}.json"
    for aid in (SUPER_ADMINS or await admin_ids()):
        try: await ctx.bot.send_document(aid, io.BytesIO(data), filename=name, caption=caption)
        except TelegramError as e: log.warning("backup send fail %s", e)


async def maintenance(ctx):
    try:
        now = datetime.now(timezone.utc)
        mono = time.monotonic()
        for k in [k for k, v in HITS.items() if not v or mono - v[-1] > 3600]: HITS.pop(k, None)
        for k in [k for k, v in MUTED.items() if v < mono]: MUTED.pop(k, None)
        await purge(int(float(await setting("keep_days", SET_DEF["keep_days"]))))
        size = await db_size_mb()
        if size > DB_LIMIT_MB * 0.85:
            await purge(15)
            await notify_admins(ctx, f"⚠️ DB size {size:.0f} MB (limit {DB_LIMIT_MB} MB). 15+ din purane finished orders archive kar diye.", category="database")
        last = await setting("last_backup")
        if not last: await set_setting("last_backup", now.isoformat())
        elif now - datetime.fromisoformat(last) >= timedelta(days=float(await setting("backup_days", SET_DEF["backup_days"]))):
            await auto_backup(ctx); await set_setting("last_backup", now.isoformat())
        created = await setting("db_created")
        if created and (now - datetime.fromisoformat(created)).days >= DB_EXPIRY_DAYS - 5 and await setting("expiry_alert") != str(now.date()):
            await set_setting("expiry_alert", str(now.date()))
            await notify_admins(ctx, "⏰ <b>Render free DB jaldi expire hone wala hai!</b>\nNaya Postgres banao → DATABASE_URL badlo → redeploy → "
                                     "neeche wali backup file bhejo caption <code>/restore</code> ke saath.", category="database")
            await auto_backup(ctx, "💾 Latest backup (expiry se pehle)")
            await set_setting("last_backup", now.isoformat())
    except Exception:
        log.exception("maintenance failed")


def conv(c, v):
    if v is None: return None
    if c in TS_COLS: return datetime.fromisoformat(v)
    if c == "day": return date.fromisoformat(v)
    return v


async def do_restore(update, ctx):
    m = update.message
    if update.effective_user.id not in SUPER_ADMINS: return
    try:
        raw = await (await m.document.get_file()).download_as_bytearray()
        data, n = json.loads(bytes(raw)), 0
        for t in BACKUP_TABLES:
            for r in data.get(t, []):
                if t == "settings" and r.get("key") in ("db_created", "last_backup", "expiry_alert"): continue
                cols = [c for c in r if re.fullmatch(r"[a-z_]+", c)]
                ph = ",".join(f"${i + 1}" for i in range(len(cols)))
                await q(f"insert into {t}({','.join(cols)}) values({ph}) on conflict do nothing", *[conv(c, r[c]) for c in cols], exe=True)
                n += 1
        for t in ("orders", "events", "payments", "tickets", "reviews", "tips", "tmsgs", "admin_notifications"):
            await q(f"select setval(pg_get_serial_sequence('{t}','id'), (select greatest(coalesce(max(id),1),1) from {t}))", val=True)
        await load_cache()
        await m.reply_text(f"✅ Restore complete: {n} rows.")
    except Exception as e:
        log.exception("restore failed")
        await m.reply_text(f"⚠️ Restore fail: {esc(str(e)[:200])}")


async def send_export(target):
    rows = await q("select * from orders order by id")
    buf = io.StringIO(); w = csv.writer(buf)
    w.writerow(["id", "user_id", "status", "qty", "price", "charge", "created", "cart_link"])
    for o in rows: w.writerow([o["id"], o["user_id"], o["status"], o["qty"], o["price"], o["charge"], o["created"], o["cart_link"]])
    await target.reply_document(io.BytesIO(buf.getvalue().encode()), filename="orders.csv")


async def send_backup_to(target):
    await target.reply_document(io.BytesIO(await make_backup()), filename=f"backup_{datetime.now(IST):%Y%m%d_%H%M}.json")


async def do_swqr(ctx, oid, fid, aid):
    o = await get_order(oid)
    if not o or o["status"] not in ("awaiting_swqr", "awaiting_pay2"): return "⚠️ Order is stage mein nahi hai."
    await q("update orders set swiggy_qr=$2, status='awaiting_pay2' where id=$1", oid, fid, exe=True)
    await ev(oid, "Swiggy QR sent"); await alog(aid, "swiggy_qr", str(oid))
    await tell(ctx, o["user_id"], f"💳 <b>Payment 2 – Swiggy</b>\nOrder #{oid}\nPay: <b>₹{f(o['price'])}</b>\nPayment ke baad proof bhejo.",
               IM([[B("📤 Send proof", f"pf:{oid}:2", "success")]]), photo=fid)
    return f"✅ Swiggy QR customer ko bhej diya (Order #{oid})."


async def admin_stage(update, ctx, st):
    m, aid = update.message, update.effective_user.id
    txt = (m.text or "").strip()
    arg = ctx.user_data.get("oid")
    if st == "a_price":
        v = nums(txt)
        if not v or len(v) > 2 or v[0] <= 0: return await m.reply_text("⚠️ Format: <code>450</code> ya <code>450 30</code> (price charge)")
        ch = v[1] if len(v) == 2 else float(await setting("default_charge", "0"))
        await q("update orders set price=$2, charge=$3, status='quoted' where id=$1 and status in "
                "('pending','review_ok','quoted','negotiating','awaiting_pay1')", arg, v[0], ch, exe=True)
        await ev(arg, f"Price set ₹{f(v[0])} + charge ₹{f(ch)}"); await alog(aid, "price", f"{arg} {v[0]} {ch}")
        ctx.user_data.clear()
        await send_quote(ctx, await get_order(arg))
        return await m.reply_text(f"✅ Quote customer ko bhej diya (Order #{arg}).")
    if st == "a_swqr":
        if not m.photo: return await m.reply_text("⚠️ Swiggy QR ki photo bhejo.")
        ctx.user_data.clear()
        return await m.reply_text(await do_swqr(ctx, arg, m.photo[-1].file_id, aid))
    if st == "a_track":
        if not URL_RE.match(txt): return await m.reply_text("⚠️ Valid tracking link bhejo (https://...)")
        o = await get_order(arg); ctx.user_data.clear()
        if not o or o["status"] not in ("processing", "tracking"): return await m.reply_text("⚠️ Order is stage mein nahi hai.")
        await q("update orders set tracking=$2, status='tracking', track_at=now() where id=$1", arg, txt, exe=True)
        await ev(arg, "Tracking sent"); await alog(aid, "tracking", str(arg))
        await tell(ctx, o["user_id"], f"🚚 <b>Order #{arg} on the way!</b>", IM([[IB("🚚 Track order", url=txt)]]))
        return await m.reply_text("✅ Tracking bhej diya.")
    if st == "a_note":
        await q("update orders set notes=$2 where id=$1", arg, txt[:500], exe=True); ctx.user_data.clear()
        return await m.reply_text("📝 Note save ho gaya.")
    if st == "a_msg":
        o = await get_order(arg); ctx.user_data.clear()
        await tell(ctx, o["user_id"], f"👨‍💼 <b>Admin (Order #{arg})</b>\n{esc(txt)}")
        return await m.reply_text("✅ Message bhej diya.")
    if st == "a_bc":
        ctx.user_data.clear()
        return await broadcast(ctx, m, txt)
    if st == "a_offer":
        await set_setting("offer", esc(txt)); ctx.user_data.clear()
        return await m.reply_text("🎁 Offer update ho gaya.")
    if st == "a_label":
        k, t = ctx.user_data["key"], txt
        if not t or len(t) > 28 or "\n" in t: return await m.reply_text("⚠️ Naam 1-28 characters ka ho.")
        if t in LBLREV and LBLREV[t] != k: return await m.reply_text("⚠️ Ye naam kisi aur button ka hai.")
        await set_lbl(k, "lbl", t); ctx.user_data.clear()
        return await m.reply_text("✅ Rename ho gaya. ✏️ Edit Menu → 📲 Push se sabko naya menu bhejo.", reply_markup=main_kb(True))
    if st == "a_set":
        k = ctx.user_data["key"]
        if SETTING_KEYS[k][1] == "num":
            v = nums(txt)
            if not v or len(v) != 1 or v[0] < SET_MIN[k]: return await m.reply_text(f"⚠️ Number bhejo (minimum {SET_MIN[k]}).")
            val = f"{v[0]:g}"
        else:
            val = esc(txt)[:3000]
        await set_setting(k, val); ctx.user_data.clear(); await alog(aid, "setting", k)
        return await m.reply_text("✅ Setting save ho gayi.")
    if st == "a_edit":
        fld, oid = ctx.user_data.get("field"), ctx.user_data.get("oid")
        if fld in ("address", "cart_link"):
            if not URL_RE.match(txt): return await m.reply_text("⚠️ Valid link bhejo (https://...)")
            val = txt
        elif fld == "qty":
            if not txt.isdigit() or not 1 <= int(txt) <= 500: return await m.reply_text("⚠️ 1-500 number bhejo.")
            val = int(txt)
        else:
            ctx.user_data.clear(); return
        await q(f"update orders set {fld}=$2 where id=$1", oid, val, exe=True)
        await ev(oid, f"Admin edited {fld}"); await alog(aid, "edit_order", f"{oid} {fld}")
        o = await get_order(oid); ctx.user_data.clear()
        await tell(ctx, o["user_id"], f"✏️ Order #{oid} update hua ({fld}).")
        return await m.reply_text("✅ Updated.\n" + card(o), reply_markup=admin_kb(o))
    if st == "a_assign":
        if not txt.isdigit() or int(txt) not in await admin_ids(): return await m.reply_text("⚠️ Valid admin Telegram ID bhejo.")
        await q("update orders set assigned=$2 where id=$1", arg, int(txt), exe=True); ctx.user_data.clear()
        await tell(ctx, int(txt), f"📌 Order #{arg} aapko assign hua.")
        return await m.reply_text("✅ Assigned.")
    if st == "a_umsg":
        await tell(ctx, ctx.user_data["uid"], f"👨‍💼 <b>Admin</b>\n{esc(txt)}"); ctx.user_data.clear()
        return await m.reply_text("✅ Message bhej diya.")
    if st == "a_treply":
        tid = ctx.user_data["tid"]; ctx.user_data.clear()
        t = await q("select user_id from tickets where id=$1 and status='open'", tid, one=True)
        if not t: return await m.reply_text("ℹ️ Ticket close ho chuka hai.")
        await tell(ctx, t["user_id"], f"👨‍💼 <b>Admin</b>\n{esc(txt)}")
        await q("insert into tmsgs(ticket_id,sender,text) values($1,'admin',$2)", tid, txt[:1000], exe=True)
        await q("update tickets set unanswered=false, assigned=$2 where id=$1", tid, aid, exe=True)
        return await m.reply_text("✅ Reply bhej diya.", reply_markup=IM([[B("📂 Ticket", f"ad:tk:{tid}", "primary")]]))
    if st == "a_find":
        ctx.user_data.clear(); return await find_orders(m, txt)
    if st == "a_pqr":
        if not m.photo: return await m.reply_text("⚠️ Photo bhejo.")
        await set_setting("palace_qr", m.photo[-1].file_id); ctx.user_data.clear()
        await alog(aid, "palace_qr"); return await m.reply_text("🖼 Palace QR update ho gaya.")
    ctx.user_data.clear()


async def broadcast(ctx, m, text):
    users = await q("select id from users")
    ok = 0
    await m.reply_text(f"📢 {len(users)} users ko bhej raha hoon...")
    for r in users:
        try:
            await ctx.bot.send_message(r["id"], f"📢 <b>Swiggy Palace</b>\n\n{esc(text)}"); ok += 1
        except Forbidden: pass
        except TelegramError: pass
        await asyncio.sleep(0.05)
    await alog(m.from_user.id, "broadcast", text[:100])
    await m.reply_text(f"✅ Broadcast done: {ok}/{len(users)}")


async def admin_reply(update, ctx):
    m = update.message
    r = await q("select * from msgmap where admin_id=$1 and msg_id=$2", update.effective_user.id, m.reply_to_message.message_id, one=True)
    if not r: return False
    if m.photo: await ctx.bot.send_photo(r["user_id"], m.photo[-1].file_id, caption="👨‍💼 Admin\n" + esc(m.caption or ""))
    else: await tell(ctx, r["user_id"], f"👨‍💼 <b>Admin</b>\n{esc(m.text or '')}")
    await q("update tickets set unanswered=false, assigned=$2 where id=$1", r["ticket_id"], update.effective_user.id, exe=True)
    await q("insert into tmsgs(ticket_id,sender,text) values($1,'admin',$2)", r["ticket_id"], (m.text or m.caption or "[photo]")[:1000], exe=True)
    await m.reply_text("✅ Reply bhej diya.")
    return True


async def on_msg(update: Update, ctx):
    m, u = update.message, update.effective_user
    if not m: return
    await upsert_user(u)
    st = ctx.user_data.get("stage")
    if await is_admin(u.id):
        cap = m.caption or ""
        if m.photo and cap.startswith("/setpalaceqr"):
            await set_setting("palace_qr", m.photo[-1].file_id); return await m.reply_text("🖼 Palace QR update ho gaya.")
        if m.photo and cap.startswith("/swiggyqr"):
            try: oid = int(cap.split()[1])
            except (IndexError, ValueError): return await m.reply_text("Use: caption <code>/swiggyqr ORDER_ID</code>")
            return await m.reply_text(await do_swqr(ctx, oid, m.photo[-1].file_id, u.id))
        if st and st.startswith("a_"): return await admin_stage(update, ctx, st)
        if m.reply_to_message and await admin_reply(update, ctx): return
    pending = await q("select * from pending_order_edits where user_id=$1", u.id, one=True)
    if pending:
        oid, field = pending["order_id"], pending["field"]
        txt = (m.text or m.caption or "").strip()
        if field in ("address", "cart_link"):
            if not URL_RE.match(txt):
                return await m.reply_text("⚠️ Sahi https:// link bhejo. Request cancel karne ke liye Cancel dabao.")
            if field == "cart_link":
                await q("update orders set cart_link=$2, cart_file=null where id=$1", oid, txt, exe=True)
                if m.photo:
                    if (m.photo[-1].file_size or 0) > MAX_FILE: return await m.reply_text("⚠️ Screenshot 10MB se chhota bhejo.")
                    fid = m.photo[-1].file_id
                    await q("update orders set cart_file=$2 where id=$1", oid, fid, exe=True)
                    await q("delete from pending_order_edits where user_id=$1", u.id, exe=True)
                    await ev(oid, "Customer replaced cart link and screenshot")
                    o = await get_order(oid)
                    await notify_admins(ctx, f"🛒 <b>Updated cart received – Order #{oid}</b>\n{card(o)}", admin_kb(o), photo=fid, category="corrections")
                    return await m.reply_text(f"✅ Naya cart link aur screenshot mil gaya. Order #{oid} admin ko bhej diya.")
                await q("update pending_order_edits set field='cart_file', created=now() where user_id=$1", u.id, exe=True)
                return await m.reply_text("✅ Cart link mil gaya. Ab naye cart ka screenshot bhejo, ya Skip dabao.",
                                           reply_markup=IM([[B("⏭ Skip screenshot", f"edit_skip:{oid}", "primary")]]))
            await q("update orders set address=$2 where id=$1", oid, txt, exe=True)
            await q("delete from pending_order_edits where user_id=$1", u.id, exe=True)
            await ev(oid, "Customer updated address after admin request")
            o = await get_order(oid)
            await notify_admins(ctx, f"📍 <b>Updated address received – Order #{oid}</b>\n{card(o)}", admin_kb(o), category="corrections")
            return await m.reply_text(f"✅ Address update ho gaya. Order #{oid} admin ko bhej diya.")
        if field == "cart_file":
            if not m.photo: return await m.reply_text("📸 Naye cart ka screenshot photo ke roop mein bhejo, ya Skip dabao.")
            if (m.photo[-1].file_size or 0) > MAX_FILE: return await m.reply_text("⚠️ Screenshot 10MB se chhota bhejo.")
            fid = m.photo[-1].file_id
            await q("update orders set cart_file=$2 where id=$1", oid, fid, exe=True)
            await q("delete from pending_order_edits where user_id=$1", u.id, exe=True)
            await ev(oid, "Customer replaced cart link and screenshot")
            o = await get_order(oid)
            await notify_admins(ctx, f"🛒 <b>Updated cart received – Order #{oid}</b>\n{card(o)}", admin_kb(o), photo=fid, category="corrections")
            return await m.reply_text(f"✅ Naya cart screenshot mil gaya. Order #{oid} admin ko bhej diya.")
    if st: return await user_stage(update, ctx, st)
    t = await q("select id from tickets where user_id=$1 and status='open'", u.id, one=True)
    if t: return await forward_ticket(update, ctx, t)
    await m.reply_text("Menu se option chuno 👇", reply_markup=main_kb(await is_admin(u.id)))


# ------------------------------------------------------------ CALLBACKS
async def cb(update: Update, ctx):
    c = update.callback_query
    d, u = c.data.split(":"), c.from_user
    await c.answer()
    k = d[0]
    msg = c.message
    if k == "ad":
        if not await is_admin(u.id): return
        return await admin_cb(c, ctx, d[1:])
    if k == "offer":
        try: await c.edit_message_text(await offer_text(), reply_markup=IM([[B("🔄 Refresh", "offer", "primary")]]))
        except TelegramError: pass
        return
    if k == "skip":
        ctx.user_data["stage"] = "qty"
        return await msg.reply_text("🔢 <b>Step 4/4</b> – Quantity / bulk (number, 1-500)?")
    if k == "edit_skip":
        pending = await q("select order_id, field from pending_order_edits where user_id=$1", u.id, one=True)
        if not pending or pending["order_id"] != int(d[1]) or pending["field"] != "cart_file": return
        await q("delete from pending_order_edits where user_id=$1", u.id, exe=True)
        await ev(int(d[1]), "Customer skipped replacement cart screenshot")
        o = await get_order(int(d[1]))
        if o: await notify_admins(ctx, f"ℹ️ <b>Cart screenshot skipped – Order #{d[1]}</b>\n{card(o)}", admin_kb(o), category="corrections")
        return await msg.reply_text("ℹ️ Screenshot skip ho gaya. Admin ko update mil gaya.")
    if k == "rate":
        rid = await q("insert into reviews(user_id,stars,verified) values($1,$2,exists(select 1 from orders where user_id=$1 and status='delivered')) "
                      "on conflict (user_id) do update set stars=$2, created=now(), verified=reviews.verified or excluded.verified "
                      "returning id", u.id, int(d[1]), val=True)
        ctx.user_data.update(stage="review", rid=rid)
        return await msg.reply_text(f"{'⭐' * int(d[1])} Shukriya! Chaho to ek line review likho (ya menu use karo).")
    if k == "tip":
        a = int(d[1]); ctx.user_data.update(stage="tipproof", tip=a)
        await q("insert into tips(user_id,amount) values($1,$2)", u.id, a, exe=True)
        await send_palace_qr(ctx, u.id, f"💝 Tip {'₹' + str(a) if a else ''}: QR par pay karke screenshot/UTR bhejo.")
        return
    if k == "tk":
        t = await q("update tickets set status='closed', closed_at=now() where user_id=$1 and status='open' returning id", u.id, val=True)
        if t: await notify_admins(ctx, f"🔒 Ticket #{t} customer ne close kiya.", category="support")
        return await msg.reply_text("🔒 Ticket close ho gaya.")
    if k == "rv":
        if d[1] == "refresh":
            try: await c.edit_message_text(await review_card(), reply_markup=review_kb())
            except TelegramError: pass
            return
        if d[1] == "list": return await reviews_page(msg, int(d[2]))
        if d[1] == "write": return await msg.reply_text("⭐ Apni rating chuno (dobara dene par purani rating update hoti hai):", reply_markup=rate_kb())
        return
    # ---- order related (ownership check)
    oid = int(d[1]); o = await get_order(oid)
    if not o or o["user_id"] != u.id: return
    if k == "ord":
        return await msg.reply_text(
                                    f"📦 <b>Order #{oid}</b>\n{STATUS[o['status']]}\n💰 ₹{f(o['price'])} + charge ₹{f(o['charge'])}\n🔢 Qty {o['qty']}",
                                    reply_markup=user_order_kb(o))
    if k == "qa" and o["status"] in ("quoted", "negotiating"):
        await c.edit_message_reply_markup(None)
        return await proceed_after_accept(ctx, o)
    if k == "qn" and o["status"] in ("quoted", "negotiating"):
        ctx.user_data.update(stage="counter", oid=oid)
        return await msg.reply_text("🤝 Apna offer (amount ₹) likho:")
    if k == "qc" and o["status"] in DIRECT_CANCEL:
        await q("update orders set status='cancelled' where id=$1", oid, exe=True); await ev(oid, "Cancelled by customer")
        await notify_admins(ctx, f"🚫 Order #{oid} customer ne cancel kiya.", category="orders")
        return await msg.reply_text("🚫 Order cancel ho gaya.")
    if k == "cr":
        await q("update orders set cancel_req=true where id=$1", oid, exe=True); await ev(oid, "Cancel requested")
        await msg.reply_text("📨 Cancellation request admin ko bhej di.")
        return await notify_admins(ctx, f"🚫 Order #{oid}: customer ne <b>cancellation request</b> ki.",
                                   IM([[B("✅ Approve", f"ad:cok:{oid}", "success"), B("❌ Deny", f"ad:cno:{oid}", "danger")]]), category="orders")
    if k == "pf" and o["status"] == f"awaiting_pay{d[2]}":
        ctx.user_data.update(stage="proof", oid=oid, pst=int(d[2]))
        return await msg.reply_text("📤 Payment ka <b>screenshot</b> ya <b>UTR</b> bhejo:")


async def admin_cb(c, ctx, d):
    a, msg, aid = d[0], c.message, c.from_user.id
    ud = ctx.user_data
    if a == "list": return await show_list(msg, d[1], int(d[2]) if len(d) > 2 else 0)
    if a == "panel": return await panel_send(msg)
    if a == "reps":
        return await msg.reply_text("📊 Report chuno:", reply_markup=IM([[B("Daily", "ad:rep:daily", "primary"), B("Weekly", "ad:rep:weekly", "primary"),
                                                                      B("Monthly", "ad:rep:monthly", "primary")], [B("⬅️ Panel", "ad:panel")]]))
    if a == "rep": return await msg.reply_text(await report(d[1]))
    if a == "export": return await send_export(msg)
    if a == "backup": return await send_backup_to(msg)
    if a == "guide": return await msg.reply_text(HELP_ADMIN)
    if a == "menu": return await menu_screen(msg)
    if a == "mk": return await menu_key(msg, d[1])
    if a == "mr":
        ud.update(stage="a_label", key=d[1])
        return await msg.reply_text(f"✏️ '{esc(LBL[d[1]]['t'])}' ka naya naam likho (max 28 chars, emoji ok):")
    if a == "mc":
        nxt = STYLES[(STYLES.index(LBL[d[1]]["s"]) + 1) % len(STYLES)]
        await set_lbl(d[1], "sty", nxt or ""); return await menu_key(msg, d[1])
    if a == "mh":
        if d[1] in ("cancel", "admin"): return await msg.reply_text("ℹ️ Ye button hide nahi ho sakta.")
        await set_lbl(d[1], "hid", "0" if LBL[d[1]]["h"] else "1"); return await menu_key(msg, d[1])
    if a == "mz":
        await q("delete from settings where key=any($1)", [f"lbl:{d[1]}", f"sty:{d[1]}", f"hid:{d[1]}"], exe=True)
        await load_cache(); return await menu_key(msg, d[1])
    if a == "mpush": return await push_menu(ctx, msg)
    if a == "settings": return await settings_screen(msg)
    if a == "focus": return await focus_screen(msg, aid)
    if a == "focusmaster":
        active = await setting("focus_master", "0") == "1"
        await set_setting("focus_master", "0" if active else "1")
        if active:
            await set_setting("focus_until", "")
            results = [await flush_admin_notifications(ctx, target_id) for target_id in await admin_ids()]
            sent = sum(x[0] for x in results)
            remain = sum(x[1] for x in results)
            await msg.reply_text(f"🔔 Focus OFF. {sent} alerts delivered; {remain} remain across admins.")
        await alog(aid, "focus_master", "OFF" if active else "ON")
        return await focus_screen(msg, aid)
    if a == "focuscat":
        key = d[1]
        if key not in FOCUS_CATEGORIES: return
        old = await setting(f"focus_mute_{key}", "1") == "1"
        await set_setting(f"focus_mute_{key}", "0" if old else "1")
        status = "unmuted" if old else "muted"
        await alog(aid, "focus_category", f"{key}={status}")
        if old and await setting("focus_master", "0") == "1":
            results = [await flush_admin_notifications(ctx, target_id, category=key) for target_id in await admin_ids()]
            sent = sum(x[0] for x in results)
            remain = sum(x[1] for x in results)
            await msg.reply_text(f"🔔 {FOCUS_CATEGORIES[key]} unmuted. {sent} delivered; {remain} remain across admins.")
        return await focus_screen(msg, aid)
    if a == "focusdur":
        mins = int(d[1])
        await set_setting("focus_master", "1")
        until = (datetime.now(timezone.utc)+timedelta(minutes=mins)).isoformat() if mins else ""
        await set_setting("focus_until", until)
        await alog(aid, "focus_duration", f"{mins} minutes" if mins else "unlimited")
        return await focus_screen(msg, aid)
    if a == "focusflush":
        sent, remain = await flush_admin_notifications(ctx, aid)
        await msg.reply_text(f"📨 Delivered {sent}; {remain} remain in queue.")
        return await focus_screen(msg, aid)
    if a == "set":
        ud.update(stage="a_set", key=d[1])
        extra = "\n(Number likho)" if SETTING_KEYS[d[1]][1] == "num" else "\n(Plain text likho)"
        return await msg.reply_text(f"{SETTING_KEYS[d[1]][0]} ka nayi value bhejo.{extra}")
    if a == "storage": return await storage_screen(msg)
    if a == "clean":
        await purge(int(float(await setting("keep_days", SET_DEF["keep_days"])))); await alog(aid, "clean")
        return await storage_screen(msg)
    if a == "cust": return await cust_list(msg, int(d[1]))
    if a == "cu": return await cust_view(msg, int(d[1]))
    if a == "cuo":
        rows = await q("select * from orders where user_id=$1 order by id desc limit 20", int(d[1]))
        kb = [[B(f"#{o['id']} • {STATUS[o['status']]}", f"ad:view:{o['id']}", "primary")] for o in rows]
        return await msg.reply_text("📦 Orders" if rows else "Koi order nahi.", reply_markup=IM(kb) if kb else None)
    if a == "cub":
        uid = int(d[1])
        await q("update users set blocked = not coalesce(blocked,false) where id=$1", uid, exe=True)
        await load_cache(); await alog(aid, "block_toggle", str(uid))
        return await cust_view(msg, uid)
    if a == "cum":
        ud.update(stage="a_umsg", uid=int(d[1])); return await msg.reply_text("💬 Customer ko message likho:")
    if a == "tickets": return await tickets_cmd(msg, int(d[1]) if len(d) > 1 else 0)
    if a == "tk": return await ticket_view(msg, int(d[1]))
    if a == "tr":
        ud.update(stage="a_treply", tid=int(d[1])); return await msg.reply_text(f"💬 Ticket #{d[1]} ka reply likho (customer ko jayega):")
    if a == "tc":
        uid = await q("update tickets set status='closed', closed_at=now() where id=$1 and status='open' returning user_id", int(d[1]), val=True)
        if uid: await tell(ctx, uid, "🔒 Aapka support ticket close ho gaya."); await alog(aid, "close_ticket", d[1])
        return await msg.reply_text("🔒 Ticket close ho gaya." if uid else "ℹ️ Ticket pehle se close hai.")
    if a == "find":
        ud["stage"] = "a_find"; return await msg.reply_text("🔎 Order ID / user ID / link ka text bhejo:")
    if a == "stats": return await msg.reply_text(await stats_text())
    if a == "bc":
        ud["stage"] = "a_bc"; return await msg.reply_text("📢 Broadcast message likho:")
    if a == "offer":
        ud["stage"] = "a_offer"; return await msg.reply_text("🎁 Naya offer text likho:")
    if a == "pqr":
        ud["stage"] = "a_pqr"; return await msg.reply_text("🖼 Palace QR ki photo bhejo:")
    if a == "pv":
        pid, act = int(d[1]), d[2]
        p = await q("select * from payments where id=$1", pid, one=True)
        if not p: return
        o = await get_order(p["order_id"]); oid, st = o["id"], p["stage"]
        if act == "pend":
            return await tell(ctx, o["user_id"], f"⏳ Order #{oid}: payment abhi verify ho raha hai.")
        done = await q("update payments set state=$2 where id=$1 and state='pending' returning id", pid, act, val=True)
        if not done: return await msg.reply_text("ℹ️ Ye payment pehle hi process ho chuka hai.")
        try: await c.edit_message_reply_markup(None)
        except TelegramError: pass
        await alog(aid, f"pay{st}_{act}", str(oid))
        if act == "ok":
            nxt = "awaiting_swqr" if st == 1 else "processing"
            await q("update orders set status=$2 where id=$1", oid, nxt, exe=True)
            await ev(oid, f"Payment {st} verified")
            await tell(ctx, o["user_id"], f"✅ Order #{oid}: Payment {st} verified.")
            o = await get_order(oid)
            return await msg.reply_text(f"✅ Verified. Next:", reply_markup=admin_kb(o))
        await q("update orders set status=$2 where id=$1", oid, f"awaiting_pay{st}", exe=True)
        await ev(oid, f"Payment {st} rejected")
        await tell(ctx, o["user_id"], f"❌ Order #{oid}: Payment {st} reject hua. Sahi proof dobara bhejo.",
                   IM([[B("📤 Send proof", f"pf:{oid}:{st}", "success")]]))
        return await msg.reply_text("❌ Rejected, customer ko bata diya.")
    oid = int(d[1]); o = await get_order(oid)
    if not o: return
    if a == "view": return await msg.reply_text(card(o), reply_markup=admin_kb(o))
    if a == "hist":
        ev_ = await q("select * from events where order_id=$1 order by id desc limit 15", oid)
        return await msg.reply_text(f"📜 <b>Order #{oid} activity</b>\n" +
                                    "\n".join(f"{e['created'].astimezone(IST):%d/%m %H:%M} – {esc(e['text'])}" for e in ev_))
    if a == "acc" and o["status"] == "pending":
        await q("update orders set status='review_ok' where id=$1", oid, exe=True); await ev(oid, "Accepted by admin")
        await tell(ctx, o["user_id"], f"✅ Order #{oid} accept ho gaya. Price jald aayega.")
        ud.update(stage="a_price", oid=oid)
        return await msg.reply_text(f"💰 Order #{oid} price bhejo: <code>450</code> ya <code>450 30</code> (price charge)")
    if a == "rej" and o["status"] == "pending":
        await q("update orders set status='rejected' where id=$1", oid, exe=True); await ev(oid, "Rejected by admin")
        await alog(aid, "reject", str(oid))
        await tell(ctx, o["user_id"], f"❌ Order #{oid} reject ho gaya.")
        return await msg.reply_text("❌ Rejected.")
    if a == "price":
        ud.update(stage="a_price", oid=oid)
        return await msg.reply_text(f"💰 Order #{oid} price bhejo: <code>450</code> ya <code>450 30</code> (price charge)")
    if a == "ctr":
        await q("update orders set price=$2 where id=$1", oid, float(d[2]), exe=True)
        o = await get_order(oid); await proceed_after_accept(ctx, o)
        return await msg.reply_text("✅ Counter offer accept kiya.")
    if a == "swqr":
        ud.update(stage="a_swqr", oid=oid); return await msg.reply_text(f"📲 Order #{oid} ka Swiggy QR (photo) bhejo:")
    if a == "track":
        ud.update(stage="a_track", oid=oid); return await msg.reply_text(f"🚚 Order #{oid} tracking link bhejo:")
    if a == "note":
        ud.update(stage="a_note", oid=oid); return await msg.reply_text("📝 Note likho:")
    if a == "msg":
        ud.update(stage="a_msg", oid=oid); return await msg.reply_text("💬 Customer ko message likho:")
    if a == "prio":
        await q("update orders set priority=(priority+1)%4 where id=$1", oid, exe=True)
        return await msg.reply_text(f"🔼 Priority updated (0-3).")
    if a == "reqaddr":
        await q("insert into pending_order_edits(user_id,order_id,field) values($1,$2,'address') on conflict(user_id) do update set order_id=$2,field='address',created=now()", o["user_id"], oid, exe=True)
        await tell(ctx, o["user_id"], f"📍 <b>Order #{oid}: Address correction needed</b>\nAdmin ne address dobara manga hai. Apna sahi Swiggy address link (https://...) isi chat mein bhejo. Cancel dabakar request rok sakte ho.")
        await alog(aid, "request_address", str(oid))
        return await msg.reply_text("📍 Customer se updated address link maang liya.")
    if a == "reqcart":
        await q("insert into pending_order_edits(user_id,order_id,field) values($1,$2,'cart_link') on conflict(user_id) do update set order_id=$2,field='cart_link',created=now()", o["user_id"], oid, exe=True)
        await tell(ctx, o["user_id"], f"🛒 <b>Order #{oid}: Updated cart needed</b>\nSahi Swiggy cart link bhejo. Uske baad naye cart ka screenshot bhi bhejna (ya Skip dabana). Cancel dabakar request rok sakte ho.")
        await alog(aid, "request_cart", str(oid))
        return await msg.reply_text("🛒 Customer se new cart link aur screenshot maang liya.")
    if a == "edit":
        return await msg.reply_text("✏️ Admin khud kya edit kare? Customer se fresh details maangne ke liye Request address / Request new cart buttons use karo.", reply_markup=IM([[B("📍 Address", f"ad:ef:{oid}:address", "primary"),
                                                                           B("🛒 Cart link", f"ad:ef:{oid}:cart_link", "primary")],
                                                                          [B("🔢 Quantity", f"ad:ef:{oid}:qty", "primary")]]))
    if a == "ef" and d[2] in ("address", "cart_link", "qty"):
        ud.update(stage="a_edit", oid=oid, field=d[2]); return await msg.reply_text("✏️ Nayi value bhejo:")
    if a == "asg":
        ud.update(stage="a_assign", oid=oid); return await msg.reply_text("👤 Jis admin ko assign karna hai uska Telegram ID bhejo:")
    if a == "del":
        return await msg.reply_text(f"🗑 Order #{oid} permanently delete karein?",
                                    reply_markup=IM([[B("✅ Haan, delete", f"ad:delok:{oid}", "danger"), B("↩️ Nahi", "ad:panel", "primary")]]))
    if a == "delok":
        await q("delete from pending_order_edits where order_id=$1", oid, exe=True)
        for t in ("events", "payments"): await q(f"delete from {t} where order_id=$1", oid, exe=True)
        await q("delete from orders where id=$1", oid, exe=True); await alog(aid, "delete_order", str(oid))
        return await msg.reply_text("🗑 Order delete ho gaya.")
    if a == "done":
        return await mark_delivered(ctx, oid, aid)
    if a == "refund":
        await q("update orders set status='refunded' where id=$1", oid, exe=True); await ev(oid, "Refunded")
        await alog(aid, "refund", str(oid))
        await tell(ctx, o["user_id"], f"♻️ Order #{oid}: refund process ho raha hai.")
        return await msg.reply_text("♻️ Refund marked (payment manually wapas karo).")
    if a == "cok":
        await q("update orders set status='cancelled', cancel_req=false where id=$1", oid, exe=True); await ev(oid, "Cancel approved")
        await tell(ctx, o["user_id"], f"🚫 Order #{oid} cancel ho gaya. Refund (agar applicable) admin process karega.")
        return await msg.reply_text("✅ Cancel approved. Refund manually dena ho to /refund use karo.")
    if a == "cno":
        await q("update orders set cancel_req=false where id=$1", oid, exe=True)
        await tell(ctx, o["user_id"], f"❌ Order #{oid} cancel request deny hui.")
        return await msg.reply_text("Denied.")


async def mark_delivered(ctx, oid, aid=None):
    o = await get_order(oid)
    if not o or o["status"] not in ("tracking", "processing"): return
    await q("update orders set status='delivered' where id=$1", oid, exe=True); await ev(oid, "Delivered")
    if aid: await alog(aid, "delivered", str(oid))
    else: await notify_admins(ctx, f"🚚 <b>Order #{oid} auto-marked delivered</b>", category="delivery")
    await tell(ctx, o["user_id"], f"✅ <b>Order #{oid} delivered!</b>\nEnjoy 🍽 – ⭐ Rate Us dabake feedback do.")


async def auto_deliver(ctx):
    mins = int(float(await setting("auto_min", str(AUTO_DELIVER_MIN))))
    rows = await q("select id from orders o where status='tracking' and track_at < now() - make_interval(mins => $1) "
                   "and not exists(select 1 from tickets t where t.user_id=o.user_id and t.status='open')", mins)
    for r in rows: await mark_delivered(ctx, r["id"])


# ---------------------------------------------------------- ADMIN COMMANDS
def admin_cmd(fn):
    async def w(update, ctx):
        if not await is_admin(update.effective_user.id): return
        try: await fn(update, ctx)
        except Exception:
            log.exception("admin cmd error")
            await update.message.reply_text("⚠️ Error aaya, usage check karo.")
    return w


@admin_cmd
async def c_order(u, c):
    o = await get_order(int(c.args[0])); await u.message.reply_text(card(o), reply_markup=admin_kb(o))

@admin_cmd
async def c_find(u, c):
    t = " ".join(c.args)
    rows = await q("select * from orders where cast(id as text)=$1 or cast(user_id as text)=$1 or cart_link ilike $2 or notes ilike $2 "
                   "order by id desc limit 20", t, f"%{t}%")
    kb = IM([[B(f"#{o['id']} • {STATUS[o['status']]}", f"ad:view:{o['id']}", "primary")] for o in rows]) if rows else None
    await u.message.reply_text("🔎 Results" if rows else "Kuch nahi mila.", reply_markup=kb)

@admin_cmd
async def c_price(u, c):
    oid, p = int(c.args[0]), float(c.args[1])
    ch = float(c.args[2]) if len(c.args) > 2 else float(await setting("default_charge", "0"))
    await q("update orders set price=$2, charge=$3, status='quoted' where id=$1", oid, p, ch, exe=True)
    await ev(oid, f"Price set ₹{f(p)} + ₹{f(ch)}"); await send_quote(c, await get_order(oid))
    await u.message.reply_text("✅ Quote bhej diya.")

@admin_cmd
async def c_note(u, c):
    await q("update orders set notes=$2 where id=$1", int(c.args[0]), " ".join(c.args[1:]), exe=True); await u.message.reply_text("📝 Saved.")

@admin_cmd
async def c_priority(u, c):
    await q("update orders set priority=$2 where id=$1", int(c.args[0]), int(c.args[1]), exe=True); await u.message.reply_text("✅ Priority set.")

@admin_cmd
async def c_assign(u, c):
    await q("update orders set assigned=$2 where id=$1", int(c.args[0]), int(c.args[1]), exe=True)
    await tell(c, int(c.args[1]), f"📌 Order #{c.args[0]} aapko assign hua."); await u.message.reply_text("✅ Reassigned.")

@admin_cmd
async def c_refund(u, c):
    oid = int(c.args[0]); o = await get_order(oid)
    await q("update orders set status='refunded' where id=$1", oid, exe=True); await ev(oid, "Refunded")
    await tell(c, o["user_id"], f"♻️ Order #{oid}: refund process ho raha hai."); await u.message.reply_text("♻️ Done.")

@admin_cmd
async def c_done(u, c):
    await mark_delivered(c, int(c.args[0]), u.effective_user.id); await u.message.reply_text("✅ Done.")

async def find_orders(target, t):
    rows = await q("select * from orders where cast(id as text)=$1 or cast(user_id as text)=$1 or cart_link ilike $2 or notes ilike $2 "
                   "order by id desc limit 20", t, f"%{t}%")
    kb = IM([[B(f"#{o['id']} • {STATUS[o['status']]}", f"ad:view:{o['id']}", "primary")] for o in rows]) if rows else None
    await target.reply_text("🔎 Results" if rows else "Kuch nahi mila.", reply_markup=kb)


async def tickets_cmd(target, page=0):
    total = await q("select count(*) from tickets where status='open'", val=True)
    rows = await q("select t.*, u.name from tickets t left join users u on u.id=t.user_id where t.status='open' "
                   "order by t.unanswered desc, t.id limit 10 offset $1", page * 10)
    if not rows: return await target.reply_text("🎫 Koi open ticket nahi.")
    kb = [[B(f"{'🔴' if t['unanswered'] else '🟢'} #{t['id']} • {(t['name'] or '-')[:20]}", f"ad:tk:{t['id']}",
             "danger" if t["unanswered"] else "primary")] for t in rows]
    n = nav("ad:tickets", page, total)
    if n: kb.append(n)
    kb.append([B("⬅️ Panel", "ad:panel")])
    await target.reply_text(f"🎫 <b>Open tickets</b> ({total})\n🔴 = reply baaki   🟢 = answered", reply_markup=IM(kb))


async def ticket_view(target, tid):
    t = await q("select t.*, u.name from tickets t left join users u on u.id=t.user_id where t.id=$1", tid, one=True)
    if not t: return await target.reply_text("Ticket nahi mila.")
    msgs = list(reversed(await q("select * from tmsgs where ticket_id=$1 order by id desc limit 10", tid)))
    chat = "\n".join(f"{'👤' if m['sender'] == 'user' else '👨‍💼'} {esc(m['text'] or '')}" for m in msgs) or "(abhi koi message nahi)"
    kb = [[B("💬 Reply", f"ad:tr:{tid}", "success"), B("🔒 Close", f"ad:tc:{tid}", "danger")],
          [B("👤 Customer", f"ad:cu:{t['user_id']}", "primary"), B("⬅️ Tickets", "ad:tickets:0", "primary")]] if t["status"] == "open" \
        else [[B("⬅️ Tickets", "ad:tickets:0", "primary")]]
    await target.reply_text(f"🎫 <b>Ticket #{tid}</b> • {'🟢 open' if t['status'] == 'open' else '🔒 closed'}\n"
                            f"👤 {esc(t['name'] or '-')} (<code>{t['user_id']}</code>)\n"
                            f"🕒 {t['created'].astimezone(IST):%d-%b %H:%M}\n\n{chat}", reply_markup=IM(kb))


@admin_cmd
async def c_tickets(u, c): await tickets_cmd(u.message)

@admin_cmd
async def c_close(u, c):
    t = await q("update tickets set status='closed', closed_at=now() where id=$1 returning user_id", int(c.args[0]), val=True)
    if t: await tell(c, t, "🔒 Aapka support ticket close ho gaya.")
    await u.message.reply_text("🔒 Closed.")

@admin_cmd
async def c_broadcast(u, c): await broadcast(c, u.message, " ".join(c.args))

@admin_cmd
async def c_setoffer(u, c): await set_setting("offer", esc(" ".join(c.args))); await u.message.reply_text("🎁 Updated.")

@admin_cmd
async def c_setwelcome(u, c): await set_setting("welcome", esc(" ".join(c.args))); await u.message.reply_text("✅ Updated.")

@admin_cmd
async def c_setcontact(u, c): await set_setting("contact", esc(" ".join(c.args))); await u.message.reply_text("✅ Updated.")

@admin_cmd
async def c_setcharge(u, c): await set_setting("default_charge", str(float(c.args[0]))); await u.message.reply_text("✅ Default Palace charge set.")

@admin_cmd
async def c_stats(u, c): await u.message.reply_text(await stats_text())

@admin_cmd
async def c_report(u, c): await u.message.reply_text(await report((c.args or ["daily"])[0]))

@admin_cmd
async def c_export(u, c): await send_export(u.message)

@admin_cmd
async def c_backup(u, c): await send_backup_to(u.message)

@admin_cmd
async def c_reviews(u, c):
    rows = await q("select r.id, r.stars, r.text, u.name from reviews r left join users u on u.id=r.user_id order by r.id desc limit 15")
    body = "\n".join(f"#{r['id']} {stars(r['stars'])} {esc(first_name(r['name']))}: {esc((r['text'] or '-')[:80])}" for r in rows)
    await u.message.reply_text("⭐ <b>Reviews</b> (delete: /delreview ID)\n" + (body or "Koi review nahi."))

@admin_cmd
async def c_delreview(u, c):
    await q("delete from reviews where id=$1", int(c.args[0]), exe=True)
    await u.message.reply_text("🗑 Review delete ho gaya.")

@admin_cmd
async def c_addadmin(u, c):
    if u.effective_user.id not in SUPER_ADMINS: return await u.message.reply_text("Sirf super admin.")
    await q("insert into admins(id) values($1) on conflict do nothing", int(c.args[0]), exe=True); await u.message.reply_text("✅ Admin added.")

@admin_cmd
async def c_rmadmin(u, c):
    if u.effective_user.id not in SUPER_ADMINS: return await u.message.reply_text("Sirf super admin.")
    await q("delete from admins where id=$1", int(c.args[0]), exe=True); await u.message.reply_text("✅ Admin removed.")

@admin_cmd
async def c_logs(u, c):
    rows = await q("select * from logs order by id desc limit 20")
    await u.message.reply_text("🧾 <b>Admin logs</b>\n" + "\n".join(
        f"{r['created'].astimezone(IST):%d/%m %H:%M} • {r['admin_id']} • {r['action']} {esc(r['detail'] or '')}" for r in rows))


MENU_FUNCS = {"new": new_order, "orders": my_orders, "offer": offer, "hist": history, "support": support, "rate": rate,
              "tip": tip, "contact": contact, "help": help_cmd, "cancel": do_cancel, "admin": admin_panel}


# ---------------------------------------------------------------- RUNTIME
class Health(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200); self.end_headers(); self.wfile.write(b"Swiggy Palace bot OK")
    def log_message(self, *a): pass


def health_server():
    HTTPServer(("0.0.0.0", PORT), Health).serve_forever()


async def on_error(update, ctx):
    if isinstance(ctx.error, Conflict):
        return log.warning("Polling conflict: another instance is running")
    log.exception("Unhandled error", exc_info=ctx.error)
    await notify_admins(ctx, f"⚠️ System alert: {esc(str(ctx.error)[:300])}", category="system")


async def post_init(app):
    await connect()
    await q(SCHEMA, exe=True)
    if not await setting("db_created"): await set_setting("db_created", datetime.now(timezone.utc).isoformat())
    await load_cache()
    await app.bot.delete_webhook(drop_pending_updates=False)
    log.info("Bot ready")


def main(serve_health=True):
    if serve_health:
        threading.Thread(target=health_server, daemon=True).start()
    if threading.current_thread() is not threading.main_thread():
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
    app = Application.builder().token(BOT_TOKEN).defaults(Defaults(parse_mode=ParseMode.HTML)).post_init(post_init).build()
    app.add_handler(CommandHandler("start", start))
    for name, fn in [("order", c_order), ("find", c_find), ("price", c_price), ("note", c_note), ("priority", c_priority),
                     ("assign", c_assign), ("refund", c_refund), ("done", c_done), ("tickets", c_tickets), ("close", c_close),
                     ("broadcast", c_broadcast), ("setoffer", c_setoffer), ("setwelcome", c_setwelcome),
                     ("setcontact", c_setcontact), ("setcharge", c_setcharge), ("stats", c_stats), ("report", c_report),
                     ("export", c_export), ("backup", c_backup), ("addadmin", c_addadmin), ("removeadmin", c_rmadmin),
                     ("logs", c_logs), ("admin", admin_panel),
                     ("reviews", c_reviews), ("delreview", c_delreview)]:
        app.add_handler(CommandHandler(name, fn))
    app.add_handler(TypeHandler(Update, gate), group=-1)
    app.add_handler(CommandHandler("help", help_cmd))
    app.add_handler(CommandHandler("cancel", do_cancel))
    app.add_handler(MessageHandler(MenuFilter(), menu_router))
    app.add_handler(MessageHandler(filters.Document.FileExtension("json") & filters.CaptionRegex(r"^/restore"), do_restore))
    app.add_handler(CallbackQueryHandler(cb))
    app.add_handler(MessageHandler((filters.TEXT | filters.PHOTO | filters.Document.IMAGE | filters.CONTACT) & ~filters.COMMAND, on_msg))
    app.add_error_handler(on_error)
    app.job_queue.run_repeating(auto_deliver, interval=60, first=30)
    app.job_queue.run_repeating(maintenance, interval=3600, first=120)
    app.job_queue.run_repeating(focus_expiry_job, interval=30, first=30)
    app.run_polling(allowed_updates=Update.ALL_TYPES, drop_pending_updates=False, stop_signals=None)


if __name__ == "__main__":
    raise SystemExit("Legacy Telegram runtime disabled. Start only the unified bot with: python bot.py")