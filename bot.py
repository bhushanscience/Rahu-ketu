"""
ZONER SHOP bot  -  Phase 1 (core shop + wallet + auto delivery + full admin panel)

Stack : Python, python-telegram-bot >= 22.7 (coloured buttons), PostgreSQL (asyncpg)
Env   : BOT_TOKEN, DATABASE_URL, OWNER_ID   (optional: CURRENCY, DEFAULT_SUPPORT)
Run   : python bot.py
"""

import asyncio
import csv
import io
import logging
import os
import time
from decimal import Decimal, InvalidOperation
from html import escape

from swiggy_palace import doremon_bot as doremon

import asyncpg
from telegram import BotCommand, InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.constants import ParseMode
from telegram.error import BadRequest, TelegramError
from telegram.ext import (
    AIORateLimiter,
    Application,
    ApplicationHandlerStop,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    TypeHandler,
    filters,
)

BOT_TOKEN = os.environ["BOT_TOKEN"]
DATABASE_URL = os.environ["DATABASE_URL"]
OWNER_ID = int(os.environ["OWNER_ID"])
CUR = os.getenv("CURRENCY", "₹")
HTML = ParseMode.HTML

logging.basicConfig(format="%(asctime)s %(levelname)s %(name)s: %(message)s", level=logging.INFO)
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("zoner")

pool: asyncpg.Pool = None  # set in post_init
POLLING_LOCK_CONN: asyncpg.Connection | None = None
# Stable PostgreSQL advisory-lock key shared by all unified bot instances.
POLLING_LOCK_ID = 72620261203
ADMINS: set[int] = set()

# colours: primary = blue, success = green, danger = red  (Bot API 9.4+)
P, S, D = "primary", "success", "danger"


def B(text, data, style=None):
    return InlineKeyboardButton(text, callback_data=data, style=style)


def money(x) -> str:
    return f"{CUR}{Decimal(x):,.2f}"


def is_admin(uid: int) -> bool:
    return uid == OWNER_ID or uid in ADMINS


# --------------------------------------------------------------------------- #
# Database
# --------------------------------------------------------------------------- #
SCHEMA = """
CREATE TABLE IF NOT EXISTS users(
  user_id BIGINT PRIMARY KEY, username TEXT, first_name TEXT,
  wallet NUMERIC(12,2) NOT NULL DEFAULT 0, banned BOOLEAN NOT NULL DEFAULT FALSE,
  referred_by BIGINT, ref_paid BOOLEAN NOT NULL DEFAULT FALSE,
  joined_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS admins(user_id BIGINT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS products(
  id SERIAL PRIMARY KEY, name TEXT NOT NULL, description TEXT DEFAULT '',
  category TEXT DEFAULT 'General', price NUMERIC(12,2) NOT NULL, active BOOLEAN NOT NULL DEFAULT TRUE);
CREATE TABLE IF NOT EXISTS stock(
  id SERIAL PRIMARY KEY, product_id INT REFERENCES products(id), content TEXT NOT NULL,
  sold BOOLEAN NOT NULL DEFAULT FALSE, order_id INT);
CREATE INDEX IF NOT EXISTS stock_free ON stock(product_id) WHERE sold = FALSE;
CREATE TABLE IF NOT EXISTS orders(
  id SERIAL PRIMARY KEY, user_id BIGINT, product_id INT, qty INT, amount NUMERIC(12,2),
  status TEXT, created_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS payments(
  id SERIAL PRIMARY KEY, user_id BIGINT, amount NUMERIC(12,2), file_id TEXT,
  status TEXT NOT NULL DEFAULT 'pending', created_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS rewards(
  id SERIAL PRIMARY KEY, amount NUMERIC(12,2), users_count INT, by_admin BIGINT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS shop_wallet_transactions(
  id BIGSERIAL PRIMARY KEY, user_id BIGINT NOT NULL, amount NUMERIC(12,2) NOT NULL,
  kind TEXT NOT NULL, reference TEXT DEFAULT '', created_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE INDEX IF NOT EXISTS shop_wallet_tx_user ON shop_wallet_transactions(user_id,id DESC);
"""

DEFAULTS = {
    "bot_on": "1",
    "welcome": "🛍 <b>ZONER SHOP</b>\n\nYour digital shopping destination\n\n<i>Secure • Simple • Transparent</i>",
    "support": os.getenv("DEFAULT_SUPPORT", "Not set"),
    "channels": "Not set",
    "ref_bonus": "10",
}


async def get_setting(key: str) -> str:
    v = await pool.fetchval("SELECT value FROM settings WHERE key=$1", key)
    return v if v is not None else DEFAULTS.get(key, "")


async def set_setting(key: str, value: str):
    await pool.execute(
        "INSERT INTO settings(key,value) VALUES($1,$2) ON CONFLICT(key) DO UPDATE SET value=$2",
        key, value,
    )


# --------------------------------------------------------------------------- #
# UI helpers
# --------------------------------------------------------------------------- #
async def show(update: Update, text: str, kb=None):
    """Edit the current message if this is a button press, otherwise send a new one."""
    q = update.callback_query
    if q:
        await q.answer()
        try:
            await q.edit_message_text(text, parse_mode=HTML, reply_markup=kb)
            return
        except BadRequest as e:
            if "not modified" in str(e).lower():
                return
        await q.message.reply_text(text, parse_mode=HTML, reply_markup=kb)
    else:
        await update.effective_message.reply_text(text, parse_mode=HTML, reply_markup=kb)


async def ask(update: Update, context: ContextTypes.DEFAULT_TYPE, kind: str, prompt: str, extra=None):
    context.user_data["await"] = (kind, extra)
    q = update.callback_query
    await q.answer()
    await q.message.reply_text(f"{prompt}\n\n<i>/cancel to abort</i>", parse_mode=HTML)


def main_menu(uid: int) -> InlineKeyboardMarkup:
    rows = [
        [B("🛒 Shop Now", "u:shop", P)],
        [B("📦 My Orders", "u:orders", P), B("💳 Add Funds", "u:addfunds", S)],
        [B("💰 My Wallet", "u:wallet", S)],
        [B("🎁 Referral", "u:ref", S), B("👤 Profile", "u:profile", P)],
        [B("🆘 Support", "u:support", P), B("ℹ️ Help", "u:help", P)],
    ]
    if is_admin(uid):
        rows.append([B("🌑 Central System", "d:admin", D), B("🛠 Shop Admin", "a:panel", D)])
    return InlineKeyboardMarkup(rows)


async def panel_kb() -> InlineKeyboardMarkup:
    on = await get_setting("bot_on") == "1"
    status = B("Status: 🟢 Online" if on else "Status: 🔴 Offline", "a:noop", P)
    toggle = B("🔴 Turn Bot OFF", "a:toggle", D) if on else B("🟢 Turn Bot ON", "a:toggle", S)
    return InlineKeyboardMarkup([
        [status, toggle],
        [B("📊 Stats", "a:stats", P), B("📦 Stock Info", "a:stockinfo", P)],
        [B("👥 All Users", "a:users", P), B("💰 All Wallets", "a:wallets", S)],
        [B("✏️ Edit Wallet", "a:editwallet", P), B("🎁 Bulk Reward", "a:bulk", S)],
        [B("⏳ Active Rewards", "a:rewards", P), B("🔍 Search User", "a:search", S)],
        [B("📥 Upload Stock", "a:uploadstock", S), B("📦 Stock Manager", "a:stockmgr", P)],
        [B("📢 Broadcast", "a:broadcast", S)],
        [B("🛍 Products", "a:products", S), B("🤝 Referrals", "a:refs", S)],
        [B("👑 Admins", "a:admins", P), B("📸 Screenshots", "a:shots", P)],
        [B("📜 History", "a:history", P), B("📈 Revenue", "a:revenue", P)],
        [B("📋 All Orders", "a:orders", P), B("📊 CSV Export", "a:csv", P)],
        [B("🖼 Change QR", "a:setqr", P), B("🆘 Support ID", "a:setsupport", P)],
        [B("📢 Channels/Groups", "a:setchannels", P), B("✏️ Edit Texts", "a:settext", S)],
        [B("🔓 Admin Withdraw (Free)", "a:free", S)],
        [B("❌ Close Panel", "a:close", D)],
    ])


BACK_ADMIN = InlineKeyboardMarkup([[B("⬅️ Back to Panel", "a:panel", P)]])
BACK_MENU = InlineKeyboardMarkup([[B("⬅️ Back", "u:menu", P)]])


def parse_amount(text: str, allow_negative=False):
    try:
        v = Decimal(text.strip().replace(",", ""))
    except InvalidOperation:
        return None
    if (v <= 0 and not allow_negative) or abs(v) > 1_000_000:
        return None
    return v.quantize(Decimal("0.01"))


# --------------------------------------------------------------------------- #
# Middleware: maintenance mode, bans, rate limit, user registration
# --------------------------------------------------------------------------- #
async def pre_process(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if not user or user.is_bot:
        return

    now = time.monotonic()
    hits = context.bot_data.setdefault("hits", {})
    recent = [t for t in hits.get(user.id, []) if now - t < 10] + [now]
    hits[user.id] = recent
    if len(recent) > 10:
        raise ApplicationHandlerStop

    banned = await pool.fetchval(
        "INSERT INTO users(user_id,username,first_name) VALUES($1,$2,$3) "
        "ON CONFLICT(user_id) DO UPDATE SET username=$2, first_name=$3 RETURNING banned",
        user.id, user.username, user.first_name,
    )
    if is_admin(user.id):
        return
    msg = update.effective_message
    if banned:
        if msg:
            await msg.reply_text("🚫 You are banned.")
        raise ApplicationHandlerStop
    if await get_setting("bot_on") != "1":
        if update.callback_query:
            await update.callback_query.answer("🔧 Bot is under maintenance.", show_alert=True)
        elif msg:
            await msg.reply_text("🔧 Bot is under maintenance. Please try again later.")
        raise ApplicationHandlerStop


# --------------------------------------------------------------------------- #
# Commands
# --------------------------------------------------------------------------- #
async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    context.user_data.pop("await", None)
    if context.args and context.args[0].startswith("ref_"):
        try:
            ref = int(context.args[0][4:])
            await pool.execute(
                "UPDATE users SET referred_by=$1 WHERE user_id=$2 AND referred_by IS NULL "
                "AND $1<>$2 AND joined_at > now() - interval '2 minutes' "
                "AND EXISTS(SELECT 1 FROM users WHERE user_id=$1)",
                ref, uid,
            )
        except ValueError:
            pass
    await update.message.reply_text(
        await get_setting("welcome"), parse_mode=HTML, reply_markup=main_menu(uid)
    )


async def admin_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update.effective_user.id):
        return
    await update.message.reply_text(
        "🛠 <b>Admin Panel</b>", parse_mode=HTML, reply_markup=await panel_kb()
    )


async def cancel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    context.user_data.pop("await", None)
    context.user_data.pop("stock_upload_count", None)
    await update.message.reply_text("Cancelled.", reply_markup=main_menu(update.effective_user.id))


# --------------------------------------------------------------------------- #
# Customer actions
# --------------------------------------------------------------------------- #
USER_ACTIONS, ADMIN_ACTIONS = {}, {}


def uact(fn):
    USER_ACTIONS[fn.__name__.removeprefix("u_")] = fn
    return fn


def aact(fn):
    ADMIN_ACTIONS[fn.__name__.removeprefix("a_")] = fn
    return fn


@uact
async def u_menu(update, context, args):
    await show(update, await get_setting("welcome"), main_menu(update.effective_user.id))


@uact
async def u_shop(update, context, args):
    rows = await pool.fetch(
        "SELECT p.id, p.name, p.price, "
        "(SELECT COUNT(*) FROM stock s WHERE s.product_id=p.id AND NOT s.sold) AS n "
        "FROM products p WHERE p.active ORDER BY p.category, p.id"
    )
    if not rows:
        return await show(update, "No products available yet.", BACK_MENU)
    kb = [[B(f"{r['name']} • {money(r['price'])} • {r['n']} left" if r["n"] else f"{r['name']} • Out of stock",
             f"u:p:{r['id']}", P if r["n"] else D)] for r in rows]
    kb.append([B("⬅️ Back", "u:menu", P)])
    await show(update, "🛍 <b>Products</b>\nChoose one:", InlineKeyboardMarkup(kb))


@uact
async def u_p(update, context, args):
    pid = int(args[0])
    p = await pool.fetchrow("SELECT * FROM products WHERE id=$1 AND active", pid)
    if not p:
        return await show(update, "Product not found.", BACK_MENU)
    n = await pool.fetchval("SELECT COUNT(*) FROM stock WHERE product_id=$1 AND NOT sold", pid)
    text = (f"<b>{escape(p['name'])}</b>\n{escape(p['description'] or '')}\n\n"
            f"💰 Price: <b>{money(p['price'])}</b>\n📦 In stock: <b>{n}</b>")
    kb = [[B(f"Buy {q}", f"u:buy:{pid}:{q}", S) for q in (1, 2, 5) if n >= q]]
    if n > 0:
        kb.append([B("🔢 Custom quantity", f"u:custom:{pid}", P)])
    kb.append([B("⬅️ Back", "u:shop", P)])
    await show(update, text, InlineKeyboardMarkup([r for r in kb if r]))


async def purchase(uid: int, pid: int, qty: int, free: bool = False):
    """Atomic: lock wallet, reserve stock, deduct, create order. No duplicate delivery possible."""
    async with pool.acquire() as c:
        async with c.transaction():
            p = await c.fetchrow("SELECT * FROM products WHERE id=$1 AND active", pid)
            if not p:
                return "missing", None
            total = Decimal(0) if free else p["price"] * qty
            u = await c.fetchrow("SELECT wallet FROM users WHERE user_id=$1 FOR UPDATE", uid)
            if u is None or u["wallet"] < total:
                return "funds", total
            rows = await c.fetch(
                "SELECT id, content FROM stock WHERE product_id=$1 AND NOT sold "
                "ORDER BY id LIMIT $2 FOR UPDATE SKIP LOCKED", pid, qty)
            if len(rows) < qty:
                return "stock", None
            oid = await c.fetchval(
                "INSERT INTO orders(user_id,product_id,qty,amount,status) "
                "VALUES($1,$2,$3,$4,'delivered') RETURNING id", uid, pid, qty, total)
            await c.execute("UPDATE stock SET sold=TRUE, order_id=$1 WHERE id=ANY($2::int[])",
                            oid, [r["id"] for r in rows])
            if total:
                await c.execute("UPDATE users SET wallet=wallet-$1 WHERE user_id=$2", total, uid)
                await c.execute("INSERT INTO shop_wallet_transactions(user_id,amount,kind,reference) VALUES($1,$2,'purchase',$3)", uid, -total, f"Order #{oid}")
    return "ok", (oid, p["name"], [r["content"] for r in rows], total)


def delivery_text(oid, name, items, total) -> str:
    body = "\n".join(f"<code>{escape(i)}</code>" for i in items)
    return (f"✅ <b>Order #{oid} delivered</b>\n{escape(name)} × {len(items)}\n"
            f"Paid: {money(total)}\n\n{body}")


@uact
async def u_buy(update, context, args):
    pid, qty = int(args[0]), int(args[1])
    p = await pool.fetchrow("SELECT name,price FROM products WHERE id=$1 AND active", pid)
    n = await pool.fetchval("SELECT COUNT(*) FROM stock WHERE product_id=$1 AND NOT sold", pid)
    if not p or qty < 1 or qty > n:
        return await show(update, "❌ Quantity is no longer available.", BACK_MENU)
    total = p["price"] * qty
    kb = InlineKeyboardMarkup([[B("✅ Confirm purchase", f"u:confirm:{pid}:{qty}", S)],
                               [B("⬅️ Cancel", f"u:p:{pid}", P)]])
    await show(update, f"🧾 <b>Purchase confirmation</b>\n\n{escape(p['name'])} × {qty}\nUnit price: {money(p['price'])}\nTotal: <b>{money(total)}</b>\n\nConfirm this purchase?", kb)


@uact
async def u_confirm(update, context, args):
    pid, qty = int(args[0]), int(args[1])
    status, data = await purchase(update.effective_user.id, pid, qty)
    if status == "ok":
        return await show(update, delivery_text(*data), BACK_MENU)
    if status == "funds":
        kb = InlineKeyboardMarkup([[B("💳 Add Funds", "u:addfunds", S)], [B("⬅️ Back", "u:shop", P)]])
        return await show(update, f"❌ Not enough balance. You need {money(data)}.", kb)
    msg = "❌ Not enough stock right now." if status == "stock" else "❌ Product unavailable."
    await show(update, msg, InlineKeyboardMarkup([[B("⬅️ Back", "u:shop", P)]]))


@uact
async def u_custom(update, context, args):
    pid = int(args[0])
    n = await pool.fetchval("SELECT COUNT(*) FROM stock WHERE product_id=$1 AND NOT sold", pid)
    if n < 1:
        return await show(update, "❌ Out of stock.", BACK_MENU)
    await ask(update, context, "custom_qty", f"🔢 Enter quantity (1 to {min(n, 20)}):", pid)


@uact
async def u_wallet(update, context, args):
    uid = update.effective_user.id
    row = await pool.fetchrow("SELECT wallet FROM users WHERE user_id=$1", uid)
    tx = await pool.fetch("SELECT amount,kind,reference,created_at FROM shop_wallet_transactions WHERE user_id=$1 ORDER BY id DESC LIMIT 15", uid)
    lines = []
    for x in tx:
        sign = "➕" if x["amount"] > 0 else "➖"
        lines.append(f"{sign} {money(abs(x['amount']))} • {escape(x['kind'])} • {escape(x['reference'] or '')} • {x['created_at']:%d %b %H:%M}")
    body = "\n".join(lines) if lines else "No Shop wallet transactions recorded yet."
    deposits = await pool.fetch(
        "SELECT id,amount,status,created_at FROM payments WHERE user_id=$1 ORDER BY id DESC LIMIT 5", uid)
    deposit_body = "\n".join(
        f"#{x['id']} • {money(x['amount'])} • {escape(x['status'])} • {x['created_at']:%d %b}"
        for x in deposits) or "No top-ups submitted yet."
    await show(update, f"💰 <b>My Wallet</b>\nBalance: <b>{money(row['wallet'])}</b>\n\n"
                       f"<b>Recent transactions</b>\n{body}\n\n<b>Recent top-ups</b>\n{deposit_body}", BACK_MENU)


@uact
async def u_orders(update, context, args):
    rows = await pool.fetch(
        "SELECT o.id, o.qty, o.amount, o.created_at, p.name FROM orders o "
        "LEFT JOIN products p ON p.id=o.product_id WHERE o.user_id=$1 ORDER BY o.id DESC LIMIT 10",
        update.effective_user.id)
    text = "📦 <b>Your last orders</b>\n\n" + ("\n".join(
        f"#{r['id']} • {escape(r['name'] or '-')} ×{r['qty']} • {money(r['amount'])} • "
        f"{r['created_at']:%d %b}" for r in rows) if rows else "No orders yet.")
    await show(update, text, BACK_MENU)


@uact
async def u_profile(update, context, args):
    u = update.effective_user
    row = await pool.fetchrow("SELECT wallet, joined_at FROM users WHERE user_id=$1", u.id)
    n = await pool.fetchval("SELECT COUNT(*) FROM orders WHERE user_id=$1", u.id)
    await show(update, f"👤 <b>Profile</b>\n\n🆔 ID: <code>{u.id}</code>\n"
                       f"💰 Wallet: <b>{money(row['wallet'])}</b>\n📦 Orders: {n}\n"
                       f"📅 Joined: {row['joined_at']:%d %b %Y}", BACK_MENU)


@uact
async def u_ref(update, context, args):
    me = await context.bot.get_me()
    uid = update.effective_user.id
    n = await pool.fetchval("SELECT COUNT(*) FROM users WHERE referred_by=$1", uid)
    bonus = await get_setting("ref_bonus")
    await show(update, f"🎁 <b>Referral</b>\n\nInvite friends and earn {money(bonus)} when they "
                       f"make their first deposit.\n\n🔗 <code>https://t.me/{me.username}?start=ref_{uid}</code>"
                       f"\n\n👥 Invited: {n}", BACK_MENU)


@uact
async def u_support(update, context, args):
    await show(update, f"🆘 <b>Support</b>\n\nContact: {escape(await get_setting('support'))}", BACK_MENU)


@uact
async def u_help(update, context, args):
    await show(update, "ℹ️ <b>Help</b>\n\n1️⃣ Add funds (QR + screenshot)\n2️⃣ Admin approves, wallet is credited\n"
                       "3️⃣ Buy a product, delivery is instant\n\n"
                       f"📢 Channels/Groups:\n{escape(await get_setting('channels'))}", BACK_MENU)


@uact
async def u_addfunds(update, context, args):
    await ask(update, context, "topup_amount", f"💳 Enter the amount to add (in {CUR}):")


# --------------------------------------------------------------------------- #
# Admin actions
# --------------------------------------------------------------------------- #
OWNER_ONLY = {"admins", "adm_add", "adm_rm", "free", "freeb"}


@aact
async def a_noop(update, context, args):
    await update.callback_query.answer()


@aact
async def a_panel(update, context, args):
    context.user_data.pop("await", None)
    await show(update, "🛠 <b>Admin Panel</b>", await panel_kb())


@aact
async def a_close(update, context, args):
    await update.callback_query.answer()
    try:
        await update.callback_query.message.delete()
    except TelegramError:
        pass


@aact
async def a_toggle(update, context, args):
    await set_setting("bot_on", "0" if await get_setting("bot_on") == "1" else "1")
    await show(update, "🛠 <b>Admin Panel</b>", await panel_kb())


@aact
async def a_stats(update, context, args):
    r = await pool.fetchrow(
        "SELECT (SELECT COUNT(*) FROM users) u, (SELECT COUNT(*) FROM orders) o, "
        "(SELECT COALESCE(SUM(amount),0) FROM orders) rev, "
        "(SELECT COALESCE(SUM(wallet),0) FROM users) w, "
        "(SELECT COUNT(*) FROM payments WHERE status='pending') pp, "
        "(SELECT COUNT(*) FROM stock WHERE NOT sold) st")
    await show(update, f"📊 <b>Stats</b>\n\n👥 Users: {r['u']}\n📋 Orders: {r['o']}\n"
                       f"💵 Sales: {money(r['rev'])}\n💰 Wallets total: {money(r['w'])}\n"
                       f"📸 Pending payments: {r['pp']}\n📦 Stock left: {r['st']}", BACK_ADMIN)


@aact
async def a_stockinfo(update, context, args):
    rows = await pool.fetch(
        "SELECT p.name, COUNT(s.id) FILTER (WHERE NOT s.sold) AS free, "
        "COUNT(s.id) FILTER (WHERE s.sold) AS sold FROM products p "
        "LEFT JOIN stock s ON s.product_id=p.id GROUP BY p.id ORDER BY p.id")
    text = "📦 <b>Stock Info</b>\n\n" + ("\n".join(
        f"{escape(r['name'])}: <b>{r['free']}</b> left • {r['sold']} sold" for r in rows) or "No products.")
    await show(update, text, BACK_ADMIN)


@aact
async def a_users(update, context, args):
    n = await pool.fetchval("SELECT COUNT(*) FROM users")
    rows = await pool.fetch("SELECT user_id, username, first_name FROM users ORDER BY joined_at DESC LIMIT 20")
    text = f"👥 <b>Users: {n}</b> (latest 20)\n\n" + "\n".join(
        f"<code>{r['user_id']}</code> {escape(r['first_name'] or '')} "
        f"{'@' + escape(r['username']) if r['username'] else ''}" for r in rows)
    await show(update, text, BACK_ADMIN)


@aact
async def a_wallets(update, context, args):
    rows = await pool.fetch("SELECT user_id, first_name, wallet FROM users WHERE wallet>0 ORDER BY wallet DESC LIMIT 20")
    total = await pool.fetchval("SELECT COALESCE(SUM(wallet),0) FROM users")
    text = f"💰 <b>Wallets</b> (total {money(total)})\n\n" + ("\n".join(
        f"<code>{r['user_id']}</code> {escape(r['first_name'] or '')}: {money(r['wallet'])}" for r in rows) or "All empty.")
    await show(update, text, BACK_ADMIN)


@aact
async def a_editwallet(update, context, args):
    await ask(update, context, "editwallet", "✏️ Send: <code>user_id amount</code>\n"
              "Use a minus to deduct, e.g. <code>12345 -50</code>")


@aact
async def a_bulk(update, context, args):
    await ask(update, context, "bulk", f"🎁 Amount ({CUR}) to credit to <b>every</b> user:")


@aact
async def a_rewards(update, context, args):
    rows = await pool.fetch("SELECT * FROM rewards ORDER BY id DESC LIMIT 10")
    text = "⏳ <b>Recent bulk rewards</b>\n\n" + ("\n".join(
        f"#{r['id']} • {money(r['amount'])} × {r['users_count']} users • {r['created_at']:%d %b %H:%M}"
        for r in rows) or "None yet.")
    await show(update, text, BACK_ADMIN)


@aact
async def a_search(update, context, args):
    await ask(update, context, "search", "🔍 Send a user ID or @username:")


@aact
async def a_ban(update, context, args):
    uid, flag = int(args[0]), args[1] == "1"
    await pool.execute("UPDATE users SET banned=$1 WHERE user_id=$2", flag, uid)
    await update.callback_query.answer("Banned" if flag else "Unbanned", show_alert=True)


@aact
async def a_uploadstock(update, context, args):
    rows = await pool.fetch("SELECT id, name FROM products ORDER BY id")
    if not rows:
        return await show(update, "Add a product first.", BACK_ADMIN)
    kb = [[B(r["name"], f"a:us:{r['id']}", S)] for r in rows] + [[B("⬅️ Back to Panel", "a:panel", P)]]
    await show(update, "📥 Upload stock for which product?", InlineKeyboardMarkup(kb))


@aact
async def a_us(update, context, args):
    context.user_data.pop("stock_upload_count", None)
    await ask(update, context, "stock", "📥 Send stock as blank-line-separated paragraphs "
              "(one paragraph = one item), or send one <code>.txt</code> file per item. "
              "Send more messages/files as needed, then use <code>/done</code>.", extra=int(args[0]))


@aact
async def a_broadcast(update, context, args):
    await ask(update, context, "broadcast", "📢 Send the broadcast message:")


@aact
async def a_products(update, context, args):
    rows = await pool.fetch("SELECT id, name, price, active FROM products ORDER BY id")
    kb = [[B(f"{'✅' if r['active'] else '⛔'} {r['name']} • {money(r['price'])}", f"a:pm:{r['id']}", P)]
          for r in rows]
    kb += [[B("➕ Add Product", "a:padd", S)], [B("⬅️ Back to Panel", "a:panel", P)]]
    await show(update, "🛍 <b>Products</b>", InlineKeyboardMarkup(kb))


@aact
async def a_padd(update, context, args):
    await ask(update, context, "padd", "➕ Send: <code>name | price | description | category</code>\n"
              "(description and category optional)")


@aact
async def a_pm(update, context, args):
    pid = int(args[0])
    p = await pool.fetchrow("SELECT * FROM products WHERE id=$1", pid)
    if not p:
        return await show(update, "Not found.", BACK_ADMIN)
    kb = InlineKeyboardMarkup([
        [B("⛔ Disable" if p["active"] else "✅ Enable", f"a:ptog:{pid}", D if p["active"] else S),
         B("💰 Change Price", f"a:pprice:{pid}", P)],
        [B("✏️ Edit Details", f"a:pedit:{pid}", P),
         B("🗄 Archive", f"a:pdelete:{pid}", D)],
        [B("⬅️ Back", "a:products", P)]])
    await show(update, f"<b>{escape(p['name'])}</b>\n{escape(p['description'] or '')}\n"
                       f"Category: {escape(p['category'])}\nPrice: {money(p['price'])}", kb)


@aact
async def a_ptog(update, context, args):
    await pool.execute("UPDATE products SET active = NOT active WHERE id=$1", int(args[0]))
    await a_pm(update, context, args)


@aact
async def a_pedit(update, context, args):
    pid = int(args[0])
    p = await pool.fetchrow("SELECT id FROM products WHERE id=$1", pid)
    if not p:
        return await show(update, "Product not found.", BACK_ADMIN)
    await ask(update, context, "pedit",
              "Send: <code>name | description | category</code>", extra=pid)


@aact
async def a_pdelete(update, context, args):
    pid = int(args[0])
    name = await pool.fetchval(
        "UPDATE products SET active=FALSE WHERE id=$1 RETURNING name", pid)
    if not name:
        return await show(update, "Product not found.", BACK_ADMIN)
    await show(update, f"🗄 Product <b>{escape(name)}</b> archived. "
                       "Existing orders and stock records are preserved.", BACK_ADMIN)


@aact
async def a_pprice(update, context, args):
    await ask(update, context, "pprice", "💰 New price:", extra=int(args[0]))


@aact
async def a_stockmgr(update, context, args):
    rows = await pool.fetch(
        "SELECT p.id,p.name,COUNT(s.id) FILTER (WHERE NOT s.sold) AS available,"
        "COUNT(s.id) FILTER (WHERE s.sold) AS sold FROM products p "
        "LEFT JOIN stock s ON s.product_id=p.id GROUP BY p.id ORDER BY p.id")
    kb = [[B(f"{r['name']} • {r['available']} available • {r['sold']} sold",
             f"a:stocklist:{r['id']}", P)] for r in rows]
    kb.append([B("⬅️ Back to Panel", "a:panel", P)])
    await show(update, "📦 <b>Stock Manager</b>\nSelect a product:", InlineKeyboardMarkup(kb))


@aact
async def a_stocklist(update, context, args):
    pid = int(args[0])
    name = await pool.fetchval("SELECT name FROM products WHERE id=$1", pid)
    if not name:
        return await show(update, "Product not found.", BACK_ADMIN)
    rows = await pool.fetch(
        "SELECT id,content FROM stock WHERE product_id=$1 AND NOT sold ORDER BY id DESC LIMIT 15", pid)
    kb = [[B(f"🗑 Remove stock #{r['id']}", f"a:stockdel:{r['id']}:{pid}", D)] for r in rows]
    kb.append([B("⬅️ Back to Stock Manager", "a:stockmgr", P)])
    preview = "\n".join(f"#{r['id']}: {escape(r['content'][:90])}" for r in rows)
    await show(update, f"📦 <b>{escape(name)}</b>\nLatest {len(rows)} unsold items (max 15):\n\n"
                       f"{preview or 'No unsold stock.'}", InlineKeyboardMarkup(kb))


@aact
async def a_stockdel(update, context, args):
    sid, pid = int(args[0]), int(args[1])
    deleted = await pool.fetchval(
        "DELETE FROM stock WHERE id=$1 AND product_id=$2 AND NOT sold RETURNING id", sid, pid)
    if deleted is None:
        return await update.callback_query.answer(
            "Missing or already sold; no change made.", show_alert=True)
    await a_stocklist(update, context, [str(pid)])


@aact
async def a_refs(update, context, args):
    n = await pool.fetchval("SELECT COUNT(*) FROM users WHERE referred_by IS NOT NULL")
    paid = await pool.fetchval("SELECT COUNT(*) FROM users WHERE ref_paid")
    bonus = await get_setting("ref_bonus")
    kb = InlineKeyboardMarkup([[B("✏️ Change Bonus", "a:refset", S)], [B("⬅️ Back to Panel", "a:panel", P)]])
    await show(update, f"🤝 <b>Referrals</b>\n\nReferred users: {n}\nRewarded: {paid}\nBonus: {money(bonus)}", kb)


@aact
async def a_refset(update, context, args):
    await ask(update, context, "refset", "New referral bonus amount:")


@aact
async def a_admins(update, context, args):
    rows = await pool.fetch("SELECT user_id FROM admins")
    kb = InlineKeyboardMarkup([
        [B("➕ Add Admin", "a:adm_add", S), B("➖ Remove Admin", "a:adm_rm", D)],
        [B("⬅️ Back to Panel", "a:panel", P)]])
    await show(update, "👑 <b>Admins</b>\n\n👑 Owner: <code>%d</code>\n%s" % (
        OWNER_ID, "\n".join(f"• <code>{r['user_id']}</code>" for r in rows)), kb)


@aact
async def a_adm_add(update, context, args):
    await ask(update, context, "adm_add", "Send the new admin's user ID:")


@aact
async def a_adm_rm(update, context, args):
    await ask(update, context, "adm_rm", "Send the admin user ID to remove:")


@aact
async def a_shots(update, context, args):
    rows = await pool.fetch("SELECT * FROM payments WHERE status='pending' ORDER BY id LIMIT 10")
    await update.callback_query.answer()
    if not rows:
        return await show(update, "📸 No pending payments.", BACK_ADMIN)
    for r in rows:
        await send_payment_card(context.bot, update.effective_chat.id, r)
    await update.callback_query.message.reply_text("⬆️ Pending payments", reply_markup=BACK_ADMIN)


async def send_payment_card(bot, chat_id, r):
    kb = InlineKeyboardMarkup([[B("✅ Approve", f"a:pay:ok:{r['id']}", S), B("❌ Reject", f"a:pay:no:{r['id']}", D)]])
    cap = f"💳 Payment #{r['id']}\nUser: <code>{r['user_id']}</code>\nAmount: <b>{money(r['amount'])}</b>"
    try:
        await bot.send_photo(chat_id, r["file_id"], caption=cap, parse_mode=HTML, reply_markup=kb)
    except TelegramError as e:
        log.warning("card to %s failed: %s", chat_id, e)


@aact
async def a_pay(update, context, args):
    decision, pid = args[0], int(args[1])
    q = update.callback_query
    status = "approved" if decision == "ok" else "rejected"
    ref = None
    bonus = Decimal("0")
    async with pool.acquire() as c:
        async with c.transaction():
            claimed = await c.fetchrow(
                "UPDATE payments SET status=$1 WHERE id=$2 AND status='pending' "
                "RETURNING user_id,amount", status, pid)
            if not claimed:
                return await q.answer("Already handled.", show_alert=True)
            uid, amount = claimed["user_id"], claimed["amount"]
            if decision == "ok":
                updated = await c.fetchval(
                    "UPDATE users SET wallet=wallet+$1 WHERE user_id=$2 RETURNING user_id", amount, uid)
                if updated is None:
                    raise RuntimeError(f"Payment #{pid} references missing user {uid}")
                await c.execute(
                    "INSERT INTO shop_wallet_transactions(user_id,amount,kind,reference) "
                    "VALUES($1,$2,'deposit',$3)", uid, amount, f"Payment #{pid}")
                ref = await c.fetchval(
                    "UPDATE users SET ref_paid=TRUE WHERE user_id=$1 AND NOT ref_paid "
                    "AND referred_by IS NOT NULL RETURNING referred_by", uid)
                if ref:
                    bonus = Decimal(await get_setting("ref_bonus"))
                    await c.execute("UPDATE users SET wallet=wallet+$1 WHERE user_id=$2", bonus, ref)
                    await c.execute(
                        "INSERT INTO shop_wallet_transactions(user_id,amount,kind,reference) "
                        "VALUES($1,$2,'referral_bonus',$3)", ref, bonus, f"Referral for user {uid}")
    if decision == "ok":
        if ref:
            await safe_send(context.bot, ref, f"🎁 Referral bonus {money(bonus)} credited!")
        await safe_send(context.bot, uid, f"✅ Payment approved. {money(amount)} added to your wallet.")
    else:
        await safe_send(context.bot, uid, "❌ Your payment was rejected. Contact support if this is a mistake.")
    await q.answer(status.title())
    try:
        await q.edit_message_caption(f"{q.message.caption_html}\n\n<b>{status.upper()}</b> by "
                                     f"{escape(update.effective_user.first_name)}", parse_mode=HTML)
    except TelegramError:
        pass


@aact
async def a_history(update, context, args):
    rows = await pool.fetch("SELECT * FROM payments ORDER BY id DESC LIMIT 15")
    icon = {"approved": "✅", "rejected": "❌", "pending": "⏳"}
    text = "📜 <b>Payment history</b>\n\n" + ("\n".join(
        f"{icon[r['status']]} #{r['id']} • <code>{r['user_id']}</code> • {money(r['amount'])} • "
        f"{r['created_at']:%d %b %H:%M}" for r in rows) or "Nothing yet.")
    await show(update, text, BACK_ADMIN)


@aact
async def a_revenue(update, context, args):
    r = await pool.fetchrow(
        "SELECT COALESCE(SUM(amount) FILTER (WHERE created_at >= date_trunc('day', now())),0) d, "
        "COALESCE(SUM(amount) FILTER (WHERE created_at >= now() - interval '7 days'),0) w, "
        "COALESCE(SUM(amount),0) a FROM orders")
    dep = await pool.fetchval("SELECT COALESCE(SUM(amount),0) FROM payments WHERE status='approved'")
    await show(update, f"📈 <b>Revenue</b>\n\nToday: {money(r['d'])}\nLast 7 days: {money(r['w'])}\n"
                       f"All time: {money(r['a'])}\n\n💳 Approved deposits: {money(dep)}", BACK_ADMIN)


@aact
async def a_orders(update, context, args):
    rows = await pool.fetch(
        "SELECT o.id, o.amount, p.name FROM orders o LEFT JOIN products p ON p.id=o.product_id "
        "ORDER BY o.id DESC LIMIT 15")
    kb = [[B(f"#{r['id']} • {r['name'] or '-'} • {money(r['amount'])}",
             f"a:order:{r['id']}", P)] for r in rows]
    kb.append([B("⬅️ Back to Panel", "a:panel", P)])
    await show(update, "📋 <b>Latest orders</b>\nSelect an order:", InlineKeyboardMarkup(kb))


@aact
async def a_order(update, context, args):
    oid = int(args[0])
    row = await pool.fetchrow(
        "SELECT o.*,p.name AS product_name,u.username,u.first_name FROM orders o "
        "LEFT JOIN products p ON p.id=o.product_id LEFT JOIN users u ON u.user_id=o.user_id "
        "WHERE o.id=$1", oid)
    if not row:
        return await show(update, "Order not found.", BACK_ADMIN)
    body = (f"📋 <b>Order #{row['id']}</b>\n\n"
            f"Customer: {escape(row['first_name'] or '')} @{escape(row['username'] or '-')}\n"
            f"User ID: <code>{row['user_id']}</code>\n"
            f"Product: {escape(row['product_name'] or '-')}\nQuantity: {row['qty']}\n"
            f"Amount: {money(row['amount'])}\nStatus: {escape(row['status'] or 'unknown')}\n"
            f"Created: {row['created_at']:%d %b %Y %H:%M}\n\n"
            "Delivered stock is not automatically reversed or refunded.")
    await show(update, body, InlineKeyboardMarkup([
        [B("⬅️ All Orders", "a:orders", P)], [B("⬅️ Back to Panel", "a:panel", P)]]))


@aact
async def a_csv(update, context, args):
    await update.callback_query.answer("Preparing…")
    for name, sql in (
        ("orders.csv", "SELECT id,user_id,product_id,qty,amount,status,created_at FROM orders ORDER BY id"),
        ("users.csv", "SELECT user_id,username,first_name,wallet,banned,referred_by,joined_at FROM users ORDER BY joined_at"),
    ):
        rows = await pool.fetch(sql)
        buf = io.StringIO()
        w = csv.writer(buf)
        if rows:
            w.writerow(rows[0].keys())
            w.writerows([list(r.values()) for r in rows])
        await context.bot.send_document(update.effective_chat.id, io.BytesIO(buf.getvalue().encode()), filename=name)


@aact
async def a_setqr(update, context, args):
    await ask(update, context, "setqr", "🖼 Send the new payment QR as a <b>photo</b>:")


@aact
async def a_setsupport(update, context, args):
    await ask(update, context, "setsupport", "🆘 Send the support username / ID (e.g. @zoner_support):")


@aact
async def a_setchannels(update, context, args):
    await ask(update, context, "setchannels", "📢 Send your channel/group links (text):")


@aact
async def a_settext(update, context, args):
    await ask(update, context, "settext", "✏️ Send the new <b>welcome message</b> (HTML allowed):")


@aact
async def a_free(update, context, args):
    rows = await pool.fetch("SELECT id, name FROM products WHERE active ORDER BY id")
    kb = [[B(r["name"], f"a:freeb:{r['id']}", S)] for r in rows] + [[B("⬅️ Back to Panel", "a:panel", P)]]
    await show(update, "🔓 <b>Admin Withdraw</b>\nTake 1 item for free from:", InlineKeyboardMarkup(kb))


@aact
async def a_freeb(update, context, args):
    status, data = await purchase(update.effective_user.id, int(args[0]), 1, free=True)
    await show(update, delivery_text(*data) if status == "ok" else f"❌ {status}", BACK_ADMIN)


# --------------------------------------------------------------------------- #
# Callback router
# --------------------------------------------------------------------------- #
async def on_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if q.data.startswith("d:"):
        return await doremon.cb(update, context)
    scope, action, *args = q.data.split(":")
    uid = update.effective_user.id
    if scope == "a":
        if action == "usdone":
            if not is_admin(uid):
                return await q.answer("Admins only.", show_alert=True)
            count = context.user_data.pop("stock_upload_count", 0)
            context.user_data.pop("await", None)
            await q.answer("Stock upload finished.")
            return await show(update, f"✅ Stock upload finished. Added {count} item(s).", BACK_ADMIN)
        if not is_admin(uid):
            return await q.answer("Admins only.", show_alert=True)
        if action in OWNER_ONLY and uid != OWNER_ID:
            return await q.answer("Owner only.", show_alert=True)
        fn = ADMIN_ACTIONS.get(action)
    else:
        fn = USER_ACTIONS.get(action)
    if fn:
        try:
            await fn(update, context, args)
        except BadRequest as e:
            # Telegram callback queries expire quickly. A stale button press
            # must not crash the update handler or interrupt the bot.
            message = str(e).lower()
            if "query is too old" in message or "query id is invalid" in message:
                log.info("Ignoring expired callback query for user %s", uid)
                return
            raise
    else:
        try:
            await q.answer()
        except BadRequest as e:
            message = str(e).lower()
            if "query is too old" in message or "query id is invalid" in message:
                log.info("Ignoring expired unknown callback query for user %s", uid)
                return
            raise


# --------------------------------------------------------------------------- #
# Free-text / photo / file input (driven by context.user_data["await"])
# --------------------------------------------------------------------------- #
async def safe_send(bot, chat_id, text):
    try:
        await bot.send_message(chat_id, text, parse_mode=HTML)
        return True
    except TelegramError:
        return False


async def w_topup_amount(update, context, extra):
    amt = parse_amount(update.message.text or "")
    if not amt:
        context.user_data["await"] = ("topup_amount", None)
        return await update.message.reply_text("Please send a valid amount, e.g. 100")
    context.user_data["await"] = ("topup_shot", amt)
    qr = await pool.fetchval("SELECT value FROM settings WHERE key='qr'")
    cap = f"Pay <b>{money(amt)}</b>, then send the <b>payment screenshot</b> here.\n<i>/cancel to abort</i>"
    if qr:
        await update.message.reply_photo(qr, caption=cap, parse_mode=HTML)
    else:
        await update.message.reply_text(cap + "\n\n⚠️ QR not set yet, contact support.", parse_mode=HTML)


async def w_custom_qty(update, context, pid):
    raw = (update.message.text or "").strip()
    if not raw.isdigit():
        context.user_data["await"] = ("custom_qty", pid)
        return await update.message.reply_text("Please send a whole number.")
    qty = int(raw)
    n = await pool.fetchval("SELECT COUNT(*) FROM stock WHERE product_id=$1 AND NOT sold", pid)
    p = await pool.fetchrow("SELECT name,price FROM products WHERE id=$1 AND active", pid)
    if not p or qty < 1 or qty > 20 or qty > n:
        context.user_data["await"] = ("custom_qty", pid)
        return await update.message.reply_text(f"Choose a quantity from 1 to {min(n,20)}.")
    total = p["price"] * qty
    kb = InlineKeyboardMarkup([[B("✅ Confirm purchase", f"u:confirm:{pid}:{qty}", S)],
                               [B("⬅️ Cancel", f"u:p:{pid}", P)]])
    await update.message.reply_text(f"🧾 <b>Purchase confirmation</b>\n\n{escape(p['name'])} × {qty}\nUnit price: {money(p['price'])}\nTotal: <b>{money(total)}</b>\n\nConfirm this purchase?", parse_mode=HTML, reply_markup=kb)


async def w_topup_shot(update, context, amt):
    if not update.message.photo:
        context.user_data["await"] = ("topup_shot", amt)
        return await update.message.reply_text("Please send the screenshot as a photo.")
    fid = update.message.photo[-1].file_id
    row = await pool.fetchrow(
        "INSERT INTO payments(user_id,amount,file_id) VALUES($1,$2,$3) RETURNING *",
        update.effective_user.id, amt, fid)
    await update.message.reply_text("⏳ Screenshot received. You'll be notified once it is verified.",
                                    reply_markup=main_menu(update.effective_user.id))
    for aid in {OWNER_ID, *ADMINS}:
        await send_payment_card(context.bot, aid, row)


async def w_editwallet(update, context, extra):
    try:
        uid_s, amt_s = update.message.text.split()
        amt = parse_amount(amt_s, allow_negative=True)
        if amt is None:
            raise ValueError("invalid amount")
        async with pool.acquire() as c:
            async with c.transaction():
                new = await c.fetchval(
                    "UPDATE users SET wallet=wallet+$1 WHERE user_id=$2 AND wallet+$1>=0 RETURNING wallet",
                    amt, int(uid_s))
                if new is None:
                    raise ValueError("unknown user or insufficient balance")
                await c.execute(
                    "INSERT INTO shop_wallet_transactions(user_id,amount,kind,reference) "
                    "VALUES($1,$2,'admin_adjustment',$3)",
                    int(uid_s), amt, f"Admin {update.effective_user.id}")
    except Exception:
        context.user_data["await"] = ("editwallet", None)
        return await update.message.reply_text(
            "❌ Failed (bad input, unknown user, or balance would go negative).", reply_markup=BACK_ADMIN)
    await update.message.reply_text(f"✅ New balance: {money(new)}", reply_markup=BACK_ADMIN)
    await safe_send(context.bot, int(uid_s), f"💰 Your wallet was updated by admin. Balance: {money(new)}")


async def w_bulk(update, context, extra):
    amt = parse_amount(update.message.text or "")
    if not amt:
        context.user_data["await"] = ("bulk", None)
        return await update.message.reply_text("❌ Invalid amount.", reply_markup=BACK_ADMIN)
    n = 0
    async with pool.acquire() as c:
        async with c.transaction():
            rows = await c.fetch("SELECT user_id FROM users WHERE NOT banned FOR UPDATE")
            for row in rows:
                await c.execute("UPDATE users SET wallet=wallet+$1 WHERE user_id=$2", amt, row["user_id"])
                await c.execute(
                    "INSERT INTO shop_wallet_transactions(user_id,amount,kind,reference) "
                    "VALUES($1,$2,'bulk_reward',$3)",
                    row["user_id"], amt, f"Admin {update.effective_user.id}")
                n += 1
            await c.execute(
                "INSERT INTO rewards(amount,users_count,by_admin) VALUES($1,$2,$3)",
                amt, n, update.effective_user.id)
    await update.message.reply_text(f"🎁 Credited {money(amt)} to {n} users.", reply_markup=BACK_ADMIN)


async def w_search(update, context, extra):
    t = (update.message.text or "").strip().lstrip("@")
    row = await (pool.fetchrow("SELECT * FROM users WHERE user_id=$1", int(t)) if t.isdigit()
                 else pool.fetchrow("SELECT * FROM users WHERE lower(username)=lower($1)", t))
    if not row:
        return await update.message.reply_text("User not found.", reply_markup=BACK_ADMIN)
    n = await pool.fetchval("SELECT COUNT(*) FROM orders WHERE user_id=$1", row["user_id"])
    kb = InlineKeyboardMarkup([
        [B("🚫 Ban", f"a:ban:{row['user_id']}:1", D), B("✅ Unban", f"a:ban:{row['user_id']}:0", S)],
        [B("⬅️ Back to Panel", "a:panel", P)]])
    await update.message.reply_text(
        f"👤 <b>{escape(row['first_name'] or '')}</b> @{escape(row['username'] or '-')}\n"
        f"ID: <code>{row['user_id']}</code>\nWallet: {money(row['wallet'])}\nOrders: {n}\n"
        f"Banned: {row['banned']}\nJoined: {row['joined_at']:%d %b %Y}", parse_mode=HTML, reply_markup=kb)


async def w_stock(update, context, pid):
    m = update.message
    if m.document:
        if m.document.file_size > 5_000_000:
            context.user_data["await"] = ("stock", pid)
            return await m.reply_text("File too large (max 5 MB). Send another file or /done.")
        data = bytes(await (await m.document.get_file()).download_as_bytearray())
        content = data.decode("utf-8", errors="ignore").strip()
        items = [content] if content else []
    else:
        raw = m.text or ""
        items = [part.strip() for part in __import__("re").split(r"\n\s*\n+", raw.strip()) if part.strip()]
    if not items:
        context.user_data["await"] = ("stock", pid)
        return await m.reply_text("No items found. Send another message or /done.")
    # Ignore duplicates within this upload and items already present for the product.
    unique_items = list(dict.fromkeys(items))
    async with pool.acquire() as c:
        async with c.transaction():
            existing = await c.fetch(
                "SELECT content FROM stock WHERE product_id=$1 AND content=ANY($2::text[])",
                pid, unique_items)
            existing_content = {row["content"] for row in existing}
            new_items = [item for item in unique_items if item not in existing_content]
            if new_items:
                await c.executemany(
                    "INSERT INTO stock(product_id,content) VALUES($1,$2)",
                    [(pid, item) for item in new_items])
    total = context.user_data.get("stock_upload_count", 0) + len(new_items)
    context.user_data["stock_upload_count"] = total
    context.user_data["await"] = ("stock", pid)
    skipped = len(items) - len(new_items)
    await m.reply_text(
        f"✅ Added {len(new_items)} new item(s); skipped {skipped} duplicate(s).\n"
        f"📦 Session total: {total}.\nSend another text/file or use /done to finish.",
        reply_markup=InlineKeyboardMarkup([[B("✅ Finish Upload", "a:usdone", S)]]))


async def w_broadcast(update, context, extra):
    src = update.message
    ids = [r["user_id"] for r in await pool.fetch("SELECT user_id FROM users WHERE NOT banned")]
    await src.reply_text(f"📢 Sending to {len(ids)} users…")

    async def run():
        ok = 0
        for uid in ids:
            try:
                await context.bot.copy_message(uid, src.chat_id, src.message_id)
                ok += 1
            except TelegramError:
                pass
            await asyncio.sleep(0.05)
        await safe_send(context.bot, src.chat_id, f"📢 Broadcast done: {ok}/{len(ids)} delivered.")

    context.application.create_task(run())


async def w_padd(update, context, extra):
    parts = [p.strip() for p in (update.message.text or "").split("|")]
    price = parse_amount(parts[1]) if len(parts) > 1 else None
    if not parts[0] or not price:
        return await update.message.reply_text("❌ Format: name | price | description | category",
                                               reply_markup=BACK_ADMIN)
    await pool.execute("INSERT INTO products(name,price,description,category) VALUES($1,$2,$3,$4)",
                       parts[0], price, parts[2] if len(parts) > 2 else "",
                       parts[3] if len(parts) > 3 else "General")
    await update.message.reply_text("✅ Product added. Now upload stock.", reply_markup=BACK_ADMIN)


async def w_pedit(update, context, pid):
    parts = [part.strip() for part in (update.message.text or "").split("|", 2)]
    if len(parts) != 3 or not parts[0]:
        context.user_data["await"] = ("pedit", pid)
        return await update.message.reply_text("❌ Format: name | description | category")
    changed = await pool.fetchval(
        "UPDATE products SET name=$1,description=$2,category=$3 WHERE id=$4 RETURNING id",
        parts[0][:120], parts[1][:1000], parts[2][:80], pid)
    await update.message.reply_text(
        "✅ Product details updated." if changed else "❌ Product not found.",
        reply_markup=BACK_ADMIN)


async def w_pprice(update, context, pid):
    price = parse_amount(update.message.text or "")
    if not price:
        context.user_data["await"] = ("pprice", pid)
        return await update.message.reply_text("❌ Invalid price.", reply_markup=BACK_ADMIN)
    await pool.execute("UPDATE products SET price=$1 WHERE id=$2", price, pid)
    await update.message.reply_text("✅ Price updated.", reply_markup=BACK_ADMIN)


async def w_refset(update, context, extra):
    amt = parse_amount(update.message.text or "")
    if not amt:
        return await update.message.reply_text("❌ Invalid amount.", reply_markup=BACK_ADMIN)
    await set_setting("ref_bonus", str(amt))
    await update.message.reply_text("✅ Saved.", reply_markup=BACK_ADMIN)


async def w_adm_add(update, context, extra):
    t = (update.message.text or "").strip()
    if not t.isdigit():
        return await update.message.reply_text("❌ Send a numeric user ID.", reply_markup=BACK_ADMIN)
    await doremon.sync_admin(int(t), True, update.effective_user.id)
    await update.message.reply_text("✅ Admin added.", reply_markup=BACK_ADMIN)


async def w_adm_rm(update, context, extra):
    t = (update.message.text or "").strip()
    if not t.isdigit():
        return await update.message.reply_text("❌ Send a numeric user ID.", reply_markup=BACK_ADMIN)
    target = int(t)
    if target == OWNER_ID:
        return await update.message.reply_text("❌ Owner ko admin list se remove nahi kar sakte.", reply_markup=BACK_ADMIN)
    removed = await doremon.sync_admin(target, False, update.effective_user.id)
    if not removed:
        return await update.message.reply_text("Ye ID additional admin list me nahi mili.", reply_markup=BACK_ADMIN)
    await update.message.reply_text("✅ Admin removed.", reply_markup=BACK_ADMIN)


async def w_setqr(update, context, extra):
    if not update.message.photo:
        context.user_data["await"] = ("setqr", None)
        return await update.message.reply_text("Please send a photo.")
    await set_setting("qr", update.message.photo[-1].file_id)
    await update.message.reply_text("✅ QR updated.", reply_markup=BACK_ADMIN)


def text_setter(key):
    async def w(update, context, extra):
        await set_setting(key, update.message.text_html or "")
        await update.message.reply_text("✅ Saved.", reply_markup=BACK_ADMIN)
    return w


AWAIT = {
    "topup_amount": w_topup_amount, "topup_shot": w_topup_shot, "editwallet": w_editwallet,
    "bulk": w_bulk, "search": w_search, "stock": w_stock, "broadcast": w_broadcast,
    "padd": w_padd, "pedit": w_pedit, "pprice": w_pprice, "refset": w_refset, "custom_qty": w_custom_qty, "adm_add": w_adm_add,
    "adm_rm": w_adm_rm, "setqr": w_setqr, "setsupport": text_setter("support"),
    "setchannels": text_setter("channels"), "settext": text_setter("welcome"),
}
ADMIN_AWAIT = set(AWAIT) - {"topup_amount", "topup_shot", "custom_qty"}


async def done(update: Update, context: ContextTypes.DEFAULT_TYPE):
    aw = context.user_data.get("await")
    if not aw or aw[0] != "stock":
        return await update.message.reply_text("No stock upload session is active.")
    count = context.user_data.pop("stock_upload_count", 0)
    context.user_data.pop("await", None)
    await update.message.reply_text(
        f"✅ Stock upload finished. Added {count} item(s) in this session.",
        reply_markup=BACK_ADMIN)


async def on_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    aw = context.user_data.get("await")
    if aw and aw[0] != "stock":
        context.user_data.pop("await", None)
    uid = update.effective_user.id
    if not aw and await doremon.should_handle_text(update):
        return
    if not aw and doremon.should_handle_media(update):
        return
    if not aw:
        return await update.message.reply_text("Use the menu 👇", reply_markup=main_menu(uid))
    kind, extra = aw
    if kind in ADMIN_AWAIT and not is_admin(uid):
        return
    await AWAIT[kind](update, context, extra)
    raise ApplicationHandlerStop


async def on_error(update, context: ContextTypes.DEFAULT_TYPE):
    log.error("Unhandled exception", exc_info=context.error)
    if isinstance(update, Update) and update.effective_chat:
        await safe_send(context.bot, update.effective_chat.id, "⚠️ Something went wrong. Please try again.")
    await safe_send(context.bot, OWNER_ID, f"⚠️ Error: <code>{escape(str(context.error))[:500]}</code>")


# --------------------------------------------------------------------------- #
async def post_init(app: Application):
    global pool, POLLING_LOCK_CONN
    pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=10)
    POLLING_LOCK_CONN = await pool.acquire()
    locked = await POLLING_LOCK_CONN.fetchval("SELECT pg_try_advisory_lock($1)", POLLING_LOCK_ID)
    if not locked:
        await pool.release(POLLING_LOCK_CONN)
        POLLING_LOCK_CONN = None
        await pool.close()
        pool = None
        raise RuntimeError("Another unified Rahu Ketu bot process already owns this database polling lock.")
    try:
        await pool.execute(SCHEMA)
        ADMINS.update(r["user_id"] for r in await pool.fetch("SELECT user_id FROM admins"))
        await app.bot.set_my_commands([
            BotCommand("start", "Main menu"), BotCommand("swiggy", "Swiggy order menu"),
            BotCommand("refund", "Request order refund"), BotCommand("cancelorder", "Request order cancellation"),
            BotCommand("rate", "Rate a completed order"), BotCommand("tip", "Request a tip"),
            BotCommand("admin", "Admin panel"), BotCommand("cancel", "Cancel current action"),
        ])
        await doremon.initialize_shared(app, OWNER_ID, ADMINS)
        log.info("Unified Rahu Ketu bot ready; single-poller lock acquired.")
    except Exception:
        await POLLING_LOCK_CONN.execute("SELECT pg_advisory_unlock($1)", POLLING_LOCK_ID)
        await pool.release(POLLING_LOCK_CONN)
        POLLING_LOCK_CONN = None
        await pool.close()
        pool = None
        raise


async def post_shutdown(app: Application):
    global pool, POLLING_LOCK_CONN
    try:
        await doremon.shutdown_shared()
    finally:
        if POLLING_LOCK_CONN is not None:
            try:
                await POLLING_LOCK_CONN.execute("SELECT pg_advisory_unlock($1)", POLLING_LOCK_ID)
            finally:
                await pool.release(POLLING_LOCK_CONN)
                POLLING_LOCK_CONN = None
        if pool is not None:
            await pool.close()
            pool = None


def main():
    app = (Application.builder().token(BOT_TOKEN).rate_limiter(AIORateLimiter(max_retries=3))
           .post_init(post_init).post_shutdown(post_shutdown).build())
    app.add_handler(TypeHandler(Update, pre_process), group=-1)
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("admin", admin_cmd))
    app.add_handler(CommandHandler("cancel", cancel))
    app.add_handler(CommandHandler("done", done))
    app.add_handler(CallbackQueryHandler(on_callback))
    app.add_handler(MessageHandler(
        (filters.TEXT | filters.PHOTO | filters.Document.ALL) & ~filters.COMMAND & filters.ChatType.PRIVATE,
        on_message))
    app.add_error_handler(on_error)
    app.run_polling(allowed_updates=Update.ALL_TYPES)


if __name__ == "__main__":
    main()