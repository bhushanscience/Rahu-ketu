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
import os, re, io, csv, json, html, asyncio, logging, threading
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer

import asyncpg
from telegram import (Update, InlineKeyboardButton as IB, InlineKeyboardMarkup as IM,
                      KeyboardButton as KB, ReplyKeyboardMarkup as RM)
from telegram.constants import ParseMode
from telegram.error import Conflict, Forbidden, TelegramError
from telegram.ext import (Application, CommandHandler, CallbackQueryHandler,
                          MessageHandler, ContextTypes, Defaults, filters)

# ----------------------------------------------------------------- CONFIG
BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN") or os.environ["BOT_TOKEN"]
DATABASE_URL = os.environ["DATABASE_URL"]
ADMIN_IDS_RAW = os.getenv("ADMIN_IDS") or os.getenv("OWNER_TELEGRAM_ID", "")
SUPER_ADMINS = {int(x) for x in ADMIN_IDS_RAW.replace(" ", "").split(",") if x}
AUTO_DELIVER_MIN = int(os.getenv("AUTO_DELIVER_MIN", "60"))
PORT = int(os.getenv("PORT", "10000"))
MAX_FILE = 10 * 1024 * 1024
IST = timezone(timedelta(hours=5, minutes=30))

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
# Telegram API request URLs contain the bot token; never write them to Render logs.
logging.getLogger("httpx").setLevel(logging.WARNING)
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
SCHEMA = """
create table if not exists users(id bigint primary key, name text, username text, created timestamptz default now());
create table if not exists admins(id bigint primary key);
create table if not exists settings(key text primary key, value text);
create table if not exists orders(id serial primary key, user_id bigint, address text, cart_link text, cart_file text,
  qty int default 1, notes text, status text default 'pending', price double precision, charge double precision default 0,
  swiggy_qr text, tracking text, priority int default 0, assigned bigint, cancel_req boolean default false,
  created timestamptz default now(), updated timestamptz default now(), track_at timestamptz);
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
"""


async def connect():
    global pool
    for i in range(15):
        try:
            pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5)
            return
        except Exception as e:
            log.error("DB connect failed (%s) retry %s", e, i)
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
    return IB(text, callback_data=data, api_kwargs={"style": style} if style else None)


def K(text, style=None):
    return KB(text, api_kwargs={"style": style} if style else None)


M_NEW, M_ORD, M_OFFER, M_HIST = "🛒 New Order", "📦 My Orders", "🎁 Today's Offer", "📜 History"
M_SUP, M_RATE, M_TIP, M_CONT, M_ADM = "💬 Support", "⭐ Rate Us", "💝 Tip", "📞 Contact", "🛠 Admin Panel"
MENU_TEXTS = [M_NEW, M_ORD, M_OFFER, M_HIST, M_SUP, M_RATE, M_TIP, M_CONT, M_ADM]


def main_kb(admin=False):
    rows = [[K(M_NEW, "success"), K(M_ORD, "primary")],
            [K(M_OFFER, "primary"), K(M_HIST, "primary")],
            [K(M_SUP, "danger"), K(M_RATE, "success")],
            [K(M_TIP, "success"), K(M_CONT, "primary")]]
    if admin: rows.append([K(M_ADM, "danger")])
    return RM(rows, resize_keyboard=True, is_persistent=True, input_field_placeholder="Swiggy Palace 🍽")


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
    if s == "awaiting_swqr": r.append([B("📲 Upload Swiggy QR", f"ad:swqr:{i}", "primary")])
    if s == "processing": r.append([B("🚚 Send Tracking", f"ad:track:{i}", "success")])
    if s == "tracking": r.append([B("✅ Mark Delivered", f"ad:done:{i}", "success")])
    if s in ("awaiting_pay1", "pay1_review", "awaiting_swqr", "awaiting_pay2", "pay2_review", "processing", "tracking"):
        r.append([B("♻️ Refund", f"ad:refund:{i}", "danger")])
    r.append([B("📝 Note", f"ad:note:{i}", "primary"), B("💬 Message user", f"ad:msg:{i}", "primary")])
    r.append([B("🔼 Priority", f"ad:prio:{i}", "primary"), B("📜 History", f"ad:hist:{i}", "primary")])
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


async def notify_admins(ctx, text, kb=None, photo=None, doc=None):
    out = []
    for aid in await admin_ids():
        try:
            if photo: m = await ctx.bot.send_photo(aid, photo, caption=text, reply_markup=kb)
            elif doc: m = await ctx.bot.send_document(aid, doc, caption=text, reply_markup=kb)
            else: m = await ctx.bot.send_message(aid, text, reply_markup=kb)
            out.append((aid, m))
        except TelegramError as e:
            log.warning("admin %s unreachable: %s", aid, e)
    return out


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
        await notify_admins(ctx, f"🆕 <b>New customer</b>: {esc(u.full_name)} (<code>{u.id}</code>) @{u.username or '-'}")
    adm = await is_admin(u.id)
    txt = await setting("welcome", "👑 <b>Welcome to Swiggy Palace</b>\n\nBina login ke seedha order karo.\nNeeche menu se option chuno 👇")
    await update.message.reply_text(txt, reply_markup=main_kb(adm))


async def new_order(update, ctx):
    uid = update.effective_user.id
    busy = await q("select id from orders where user_id=$1 and status in ('pending','review_ok','quoted','negotiating') limit 1",
                   uid, one=True)
    if busy:
        return await update.message.reply_text(
            f"⚠️ Order #{busy['id']} abhi process mein hai. Pehle usse complete/cancel karo (📦 My Orders).")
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
    t = await q("insert into tickets(user_id) values($1) returning id", u.id, val=True)
    await update.message.reply_text(
        f"🎫 <b>Ticket #{t} open ho gaya</b>\nAb apna message (text/photo) bhejo – live chat chalu hai.",
        reply_markup=IM([[B("🔒 Close ticket", "tk:close", "danger")]]))
    await notify_admins(ctx, f"🎫 <b>New ticket #{t}</b> from {esc(u.full_name)} (<code>{u.id}</code>)")


async def rate(update, ctx):
    kb = IM([[B("⭐" * n, f"rate:{n}", "success") for n in (1, 2, 3)], [B("⭐" * n, f"rate:{n}", "success") for n in (4, 5)]])
    await update.message.reply_text("⭐ Humein rate karo:", reply_markup=kb)


async def tip(update, ctx):
    kb = IM([[B(f"₹{a}", f"tip:{a}", "success") for a in (10, 20, 50)], [B("₹100", "tip:100", "success"), B("Custom", "tip:0", "primary")]])
    await update.message.reply_text("💝 <b>Tip</b> dene ke liye amount chuno (optional, bahut shukriya!)", reply_markup=kb)


async def send_palace_qr(ctx, uid, caption, kb=None):
    qr = await setting("palace_qr")
    if qr: return await tell(ctx, uid, caption, kb, photo=qr)
    await tell(ctx, uid, caption + "\n\n⚠️ Palace QR abhi set nahi hai, admin jald bhejega.", kb)
    await notify_admins(ctx, "⚠️ Palace QR set nahi hai! Photo bhejo caption <code>/setpalaceqr</code> ke saath.")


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
        await notify_admins(ctx, f"📲 Order #{oid}: price accepted – Swiggy QR upload karo.", admin_kb(o))


async def send_quote(ctx, o):
    p, c = o["price"] or 0, o["charge"] or 0
    await tell(ctx, o["user_id"],
               f"💰 <b>Order #{o['id']} – Price</b>\n🛒 Swiggy amount: ₹{f(p)}\n🏛 Palace charge: ₹{f(c)}\n<b>Total: ₹{f(p + c)}</b>",
               IM([[B("✅ Accept", f"qa:{o['id']}", "success"), B("🤝 Negotiate", f"qn:{o['id']}", "primary")],
                   [B("🚫 Cancel", f"qc:{o['id']}", "danger")]]))


async def save_proof(update, ctx, oid, pst):
    m = update.message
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
    await notify_admins(ctx, cap, kb, photo=fid if kind == "photo" else None, doc=fid if kind == "doc" else None)


async def forward_ticket(update, ctx, t):
    m, u = update.message, update.effective_user
    head = f"🎫 <b>Ticket #{t['id']}</b> – {esc(u.full_name)} (<code>{u.id}</code>)\n"
    for aid in await admin_ids():
        try:
            if m.photo: s = await ctx.bot.send_photo(aid, m.photo[-1].file_id, caption=head + esc(m.caption or ""))
            else: s = await ctx.bot.send_message(aid, head + esc(m.text or "[unsupported message]"))
            await q("insert into msgmap(admin_id,msg_id,user_id,ticket_id) values($1,$2,$3,$4) on conflict do nothing",
                    aid, s.message_id, u.id, t["id"], exe=True)
        except TelegramError as e:
            log.warning("ticket fwd fail %s", e)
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
                                        B("💰 New price", f"ad:price:{oid}", "primary")]]))
    if st == "review":
        await q("update reviews set text=$2 where id=$1", ctx.user_data["rid"], txt[:500], exe=True)
        ctx.user_data.clear()
        return await m.reply_text("🙏 Review ke liye shukriya!")
    if st == "tipproof":
        aid = ctx.user_data.get("tip")
        ctx.user_data.clear()
        await m.reply_text("🙏 Tip ke liye shukriya!")
        return await notify_admins(ctx, f"💝 Tip ₹{aid} proof from <code>{update.effective_user.id}</code>: {esc(txt)}",
                                   photo=m.photo[-1].file_id if m.photo else None)
    ctx.user_data.clear()


async def create_order(update, ctx, qty):
    u, d = update.effective_user, ctx.user_data["draft"]
    oid = await q("insert into orders(user_id,address,cart_link,cart_file,qty) values($1,$2,$3,$4,$5) returning id",
                  u.id, d["address"], d["cart"], d.get("shot"), qty, val=True)
    await ev(oid, "Order created")
    ctx.user_data.clear()
    await update.message.reply_text(f"✅ <b>Order #{oid} submit ho gaya!</b>\nAdmin review karke price bhejega.")
    o = await get_order(oid)
    await notify_admins(ctx, "🆕 <b>New order</b>\n" + card(o), admin_kb(o), photo=d.get("shot"))
    if d.get("shot"): pass


# ---------------------------------------------------------------- ADMIN SIDE
async def admin_panel(update, ctx):
    if not await is_admin(update.effective_user.id): return
    c = {k: await q("select count(*) from orders where status=any($1)", list(v), val=True) for k, v in GROUPS.items()}
    tk = await q("select count(*) from tickets where status='open'", val=True)
    kb = IM([[B(f"🆕 New ({c['new']})", "ad:list:new", "success"), B(f"⏳ Pending ({c['pend']})", "ad:list:pend", "primary")],
             [B(f"⚙️ Active ({c['active']})", "ad:list:active", "primary"), B(f"✅ Completed ({c['done']})", "ad:list:done", "success")],
             [B(f"❌ Rejected ({c['rej']})", "ad:list:rej", "danger"), B(f"🎫 Tickets ({tk})", "ad:tickets", "danger")],
             [B("📊 Stats", "ad:stats", "primary"), B("📢 Broadcast", "ad:bc", "primary")],
             [B("🖼 Palace QR", "ad:pqr", "primary"), B("🎁 Offer", "ad:offer", "primary")]])
    await update.message.reply_text("🛠 <b>Admin Dashboard</b>\n\nCommands: /order /find /price /note /priority /assign /refund /done /tickets /close "
                                    "/broadcast /setoffer /setwelcome /setcontact /setcharge /stats /report /export /backup "
                                    "/addadmin /removeadmin /logs", reply_markup=kb)


async def stats_text():
    async def n(w=""):
        return await q(f"select count(*) from orders {w}", val=True)
    rev = await q("select coalesce(sum(coalesce(price,0)+coalesce(charge,0)),0) from orders where status='delivered'", val=True)
    cust = await q("select count(*) from users", val=True)
    pend = await q("select count(*) from orders where status=any($1)", list(GROUPS["pend"] + GROUPS["new"]), val=True)
    today = await n("where created>=date_trunc('day',now())")
    done = await n("where status='delivered'")
    bad = await n("where status in ('cancelled','rejected','refunded')")
    avg = await q("select round(avg(stars),2) from reviews", val=True)
    return (f"📊 <b>Stats</b>\n👥 Customers: {cust}\n📦 Orders: {await n()}\n📅 Today: {today}\n⏳ Pending: {pend}\n"
            f"✅ Completed: {done}\n🚫 Cancelled/Rejected: {bad}\n💰 Revenue (delivered): ₹{f(float(rev))}\n⭐ Avg rating: {avg or '-'}")


async def report(period):
    unit = {"daily": "day", "weekly": "week", "monthly": "month"}[period]
    r = await q(f"select count(*) c, count(*) filter (where status='delivered') d, "
                f"coalesce(sum(coalesce(price,0)+coalesce(charge,0)) filter (where status='delivered'),0) rev, "
                f"count(distinct user_id) u from orders where created>=date_trunc('{unit}',now())", one=True)
    return f"📈 <b>{period.title()} report</b>\nOrders: {r['c']}\nDelivered: {r['d']}\nCustomers: {r['u']}\nRevenue: ₹{f(float(r['rev']))}"


async def show_list(target, group):
    rows = await q("select * from orders where status=any($1) order by priority desc, id desc limit 30", list(GROUPS[group]))
    if not rows: return await target.reply_text("Koi order nahi.")
    kb = IM([[B(f"#{o['id']} • {STATUS[o['status']]} • ₹{f(o['price'])}", f"ad:view:{o['id']}", "primary")] for o in rows])
    await target.reply_text(f"📋 <b>{group.upper()}</b> orders", reply_markup=kb)


async def do_swqr(ctx, oid, fid, aid):
    o = await get_order(oid)
    if not o or o["status"] != "awaiting_swqr": return "⚠️ Order is stage mein nahi hai."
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
        await set_setting("offer", txt); ctx.user_data.clear()
        return await m.reply_text("🎁 Offer update ho gaya.")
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
    if k == "rate":
        rid = await q("insert into reviews(user_id,stars) values($1,$2) returning id", u.id, int(d[1]), val=True)
        ctx.user_data.update(stage="review", rid=rid)
        return await msg.reply_text(f"{'⭐' * int(d[1])} Shukriya! Chaho to ek line review likho (ya menu use karo).")
    if k == "tip":
        a = int(d[1]); ctx.user_data.update(stage="tipproof", tip=a)
        await q("insert into tips(user_id,amount) values($1,$2)", u.id, a, exe=True)
        await send_palace_qr(ctx, u.id, f"💝 Tip {'₹' + str(a) if a else ''}: QR par pay karke screenshot/UTR bhejo.")
        return
    if k == "tk":
        t = await q("update tickets set status='closed', closed_at=now() where user_id=$1 and status='open' returning id", u.id, val=True)
        if t: await notify_admins(ctx, f"🔒 Ticket #{t} customer ne close kiya.")
        return await msg.reply_text("🔒 Ticket close ho gaya.")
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
        await notify_admins(ctx, f"🚫 Order #{oid} customer ne cancel kiya.")
        return await msg.reply_text("🚫 Order cancel ho gaya.")
    if k == "cr":
        await q("update orders set cancel_req=true where id=$1", oid, exe=True); await ev(oid, "Cancel requested")
        await msg.reply_text("📨 Cancellation request admin ko bhej di.")
        return await notify_admins(ctx, f"🚫 Order #{oid}: customer ne <b>cancellation request</b> ki.",
                                   IM([[B("✅ Approve", f"ad:cok:{oid}", "success"), B("❌ Deny", f"ad:cno:{oid}", "danger")]]))
    if k == "pf" and o["status"] == f"awaiting_pay{d[2]}":
        ctx.user_data.update(stage="proof", oid=oid, pst=int(d[2]))
        return await msg.reply_text("📤 Payment ka <b>screenshot</b> ya <b>UTR</b> bhejo:")


async def admin_cb(c, ctx, d):
    a, msg, aid = d[0], c.message, c.from_user.id
    ud = ctx.user_data
    if a == "list": return await show_list(msg, d[1])
    if a == "tickets": return await tickets_cmd(msg)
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
    await tell(ctx, o["user_id"], f"✅ <b>Order #{oid} delivered!</b>\nEnjoy 🍽 – ⭐ Rate Us dabake feedback do.")


async def auto_deliver(ctx):
    rows = await q("select id from orders o where status='tracking' and track_at < now() - make_interval(mins => $1) "
                   "and not exists(select 1 from tickets t where t.user_id=o.user_id and t.status='open')", AUTO_DELIVER_MIN)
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

async def tickets_cmd(target):
    rows = await q("select * from tickets where status='open' order by unanswered desc, id")
    if not rows: return await target.reply_text("🎫 Koi open ticket nahi.")
    await target.reply_text("🎫 <b>Open tickets</b>\n" + "\n".join(
        f"#{t['id']} • user <code>{t['user_id']}</code> • {'🔴 unanswered' if t['unanswered'] else '🟢 answered'}" for t in rows) +
        "\n\nClose: /close ID")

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
async def c_setoffer(u, c): await set_setting("offer", " ".join(c.args)); await u.message.reply_text("🎁 Updated.")

@admin_cmd
async def c_setwelcome(u, c): await set_setting("welcome", " ".join(c.args)); await u.message.reply_text("✅ Updated.")

@admin_cmd
async def c_setcontact(u, c): await set_setting("contact", " ".join(c.args)); await u.message.reply_text("✅ Updated.")

@admin_cmd
async def c_setcharge(u, c): await set_setting("default_charge", str(float(c.args[0]))); await u.message.reply_text("✅ Default Palace charge set.")

@admin_cmd
async def c_stats(u, c): await u.message.reply_text(await stats_text())

@admin_cmd
async def c_report(u, c): await u.message.reply_text(await report((c.args or ["daily"])[0]))

@admin_cmd
async def c_export(u, c):
    rows = await q("select * from orders order by id")
    buf = io.StringIO(); w = csv.writer(buf)
    w.writerow(["id", "user_id", "status", "qty", "price", "charge", "created", "cart_link"])
    for o in rows: w.writerow([o["id"], o["user_id"], o["status"], o["qty"], o["price"], o["charge"], o["created"], o["cart_link"]])
    await u.message.reply_document(io.BytesIO(buf.getvalue().encode()), filename="orders.csv")

@admin_cmd
async def c_backup(u, c):
    data = {t: json.loads(await q(f"select coalesce(json_agg(x),'[]') from {t} x", val=True))
            for t in ("users", "orders", "payments", "tickets", "reviews", "tips", "events", "settings")}
    await u.message.reply_document(io.BytesIO(json.dumps(data, default=str, indent=1).encode()),
                                   filename=f"backup_{datetime.now(IST):%Y%m%d_%H%M}.json")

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
    for aid in SUPER_ADMINS:
        try: await ctx.bot.send_message(aid, f"⚠️ System alert: {esc(str(ctx.error)[:300])}")
        except TelegramError: pass
        break


async def post_init(app):
    await connect()
    await q(SCHEMA, exe=True)
    await app.bot.delete_webhook(drop_pending_updates=False)
    log.info("Bot ready")


def main():
    app = Application.builder().token(BOT_TOKEN).defaults(Defaults(parse_mode=ParseMode.HTML)).post_init(post_init).build()
    T = filters.Text
    app.add_handler(CommandHandler("start", start))
    for name, fn in [("order", c_order), ("find", c_find), ("price", c_price), ("note", c_note), ("priority", c_priority),
                     ("assign", c_assign), ("refund", c_refund), ("done", c_done), ("tickets", c_tickets), ("close", c_close),
                     ("broadcast", c_broadcast), ("setoffer", c_setoffer), ("setwelcome", c_setwelcome),
                     ("setcontact", c_setcontact), ("setcharge", c_setcharge), ("stats", c_stats), ("report", c_report),
                     ("export", c_export), ("backup", c_backup), ("addadmin", c_addadmin), ("removeadmin", c_rmadmin),
                     ("logs", c_logs), ("admin", admin_panel)]:
        app.add_handler(CommandHandler(name, fn))
    menu = {M_NEW: new_order, M_ORD: my_orders, M_OFFER: offer, M_HIST: history, M_SUP: support,
            M_RATE: rate, M_TIP: tip, M_CONT: contact, M_ADM: admin_panel}
    for label, fn in menu.items():
        async def wrapped(update, ctx, fn=fn):
            if fn is not new_order: ctx.user_data.clear()
            await fn(update, ctx)
        app.add_handler(MessageHandler(T([label]), wrapped))
    app.add_handler(CallbackQueryHandler(cb))
    app.add_handler(MessageHandler((filters.TEXT | filters.PHOTO | filters.Document.IMAGE) & ~filters.COMMAND, on_msg))
    app.add_error_handler(on_error)
    app.job_queue.run_repeating(auto_deliver, interval=60, first=30)
    app.run_polling(allowed_updates=Update.ALL_TYPES, drop_pending_updates=False, stop_signals=None)


if __name__ == "__main__":
    raise SystemExit("Legacy Telegram runtime disabled. Start only the unified bot with: python bot.py")