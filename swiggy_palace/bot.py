import os
import logging
from urllib.parse import urlparse
import asyncpg
from db import connect, init_database
from telegram import Update, ReplyKeyboardMarkup, KeyboardButton, InlineKeyboardMarkup, InlineKeyboardButton
from telegram.ext import Application, CommandHandler, MessageHandler, ConversationHandler, ContextTypes, CallbackQueryHandler, filters
from delivery_actions import delivery_callback
from admin_commands import quote as admin_quote, quoteaccept, quotenegotiate, reject as admin_reject, proofs as admin_proofs, verifyproof as admin_verifyproof, track as admin_track, handle_photo

logging.basicConfig(level=logging.INFO)
# Never log Telegram Bot API request URLs; they contain the bot token.
logging.getLogger('httpx').setLevel(logging.WARNING)
log = logging.getLogger("swiggy-palace")
TOKEN = os.environ["TELEGRAM_BOT_TOKEN"]
OWNER_ID = int(os.environ.get("OWNER_TELEGRAM_ID", "0"))
TERMS_VERSION = os.environ.get("TERMS_VERSION", "1")

CART, ADDRESS, QUANTITY, INSTRUCTIONS = range(4)
MENU = [
    [KeyboardButton("🛒 Place Order"), KeyboardButton("📦 My Orders")],
    [KeyboardButton("🎁 Offers"), KeyboardButton("🔄 Refresh Offers")],
    [KeyboardButton("💬 Live Chat"), KeyboardButton("🆘 Support")],
    [KeyboardButton("⭐ Rate Us"), KeyboardButton("💝 Tip")],
    [KeyboardButton("☎️ Contact"), KeyboardButton("❌ Cancel")],
]
KEYBOARD = ReplyKeyboardMarkup(MENU, resize_keyboard=True, is_persistent=True, input_field_placeholder="Choose an option…")

async def db():
    return await connect()

async def ensure_user(update: Update):
    u = update.effective_user
    conn = await db()
    try:
        row = await conn.fetchrow(
            """INSERT INTO users(telegram_id,full_name,username,terms_version)
               VALUES($1,$2,$3,$4)
               ON CONFLICT(telegram_id) DO UPDATE SET full_name=EXCLUDED.full_name,username=EXCLUDED.username
               RETURNING id,is_blocked""",
            u.id, u.full_name, u.username, TERMS_VERSION
        )
        return row
    finally:
        await conn.close()

async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    row = await ensure_user(update)
    if row["is_blocked"]:
        await update.message.reply_text("Your account is currently restricted. Contact support for help.", reply_markup=KEYBOARD)
        return ConversationHandler.END
    await update.message.reply_text(
        "Welcome to Doremoon Swiggy!\nSend your Swiggy cart and delivery-address links to request a manual order quote.\n\nPlease use the permanent menu below.",
        reply_markup=KEYBOARD
    )
    return ConversationHandler.END

async def place_order(update: Update, context: ContextTypes.DEFAULT_TYPE):
    row = await ensure_user(update)
    if row["is_blocked"]:
        await update.message.reply_text("Orders are unavailable for this account.", reply_markup=KEYBOARD)
        return ConversationHandler.END
    context.user_data.clear()
    await update.message.reply_text("Send your Swiggy cart link:")
    return CART

async def got_cart(update: Update, context: ContextTypes.DEFAULT_TYPE):
    context.user_data["cart"] = update.message.text.strip()
    await update.message.reply_text("Now send your Swiggy delivery address link:")
    return ADDRESS

async def got_address(update: Update, context: ContextTypes.DEFAULT_TYPE):
    context.user_data["address"] = update.message.text.strip()
    await update.message.reply_text("How many items/units? Send a number (minimum 1):")
    return QUANTITY

async def got_quantity(update: Update, context: ContextTypes.DEFAULT_TYPE):
    try:
        qty = int(update.message.text.strip())
        if qty < 1 or qty > 1000:
            raise ValueError()
    except ValueError:
        await update.message.reply_text("Please send a whole number from 1 to 1000.")
        return QUANTITY
    context.user_data["quantity"] = qty
    await update.message.reply_text("Any extra instructions or bulk-order details? Send text, or type NONE:")
    return INSTRUCTIONS

async def got_instructions(update: Update, context: ContextTypes.DEFAULT_TYPE):
    u = update.effective_user
    conn = await db()
    try:
        async with conn.transaction():
            user = await conn.fetchrow("SELECT id,is_blocked FROM users WHERE telegram_id=$1 FOR UPDATE", u.id)
            paused = await conn.fetchval("SELECT COALESCE((value #>> '{}')::boolean,FALSE) FROM app_settings WHERE key='pause_new_orders'")
            if paused:
                await update.message.reply_text("New orders are temporarily paused. Existing orders are unaffected.", reply_markup=KEYBOARD)
                return ConversationHandler.END
            if not user or user["is_blocked"]:
                await update.message.reply_text("Orders are unavailable for this account.", reply_markup=KEYBOARD)
                return ConversationHandler.END
            code = await conn.fetchval("SELECT 'ORD-' || lpad(nextval('orders_code_seq')::text,6,'0')") if await conn.fetchval("SELECT to_regclass('orders_code_seq')") else None
            if not code:
                code = "ORD-" + str(u.id) + "-" + str(int(update.message.date.timestamp()))
            order = await conn.fetchrow(
                """INSERT INTO orders(order_code,user_id,cart_url,address_url,quantity,instructions,bulk_order)
                   VALUES($1,$2,$3,$4,$5,$6,$7) RETURNING id,order_code""",
                code,user["id"],context.user_data["cart"],context.user_data["address"],
                context.user_data["quantity"],None if update.message.text.strip().upper()=="NONE" else update.message.text.strip(),
                context.user_data["quantity"] >= 10
            )
    except asyncpg.exceptions.UniqueViolationError:
        await update.message.reply_text("You already have an active order. Open My Orders to view it.", reply_markup=KEYBOARD)
        return ConversationHandler.END
    finally:
        await conn.close()
    summary = f"New order {order['order_code']} | Customer: {u.full_name}\nCart: {context.user_data['cart']}\nAddress: {context.user_data['address']}\nQuantity: {context.user_data['quantity']}\nInstructions: {update.message.text}"
    if OWNER_ID:
        await context.bot.send_message(OWNER_ID, summary)
    await update.message.reply_text(f"Order submitted: {order['order_code']}\nAn admin will review it and send a quotation.", reply_markup=KEYBOARD)
    context.user_data.clear()
    return ConversationHandler.END

async def my_orders(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = await ensure_user(update)
    conn = await db()
    try:
        rows = await conn.fetch("SELECT order_code,status,tracking_url,created_at FROM orders WHERE user_id=$1 ORDER BY id DESC LIMIT 10", user["id"])
    finally:
        await conn.close()
    if not rows:
        await update.message.reply_text("You do not have any orders yet.", reply_markup=KEYBOARD)
        return
    lines = [f"{r['order_code']} — {r['status']}" + (f"\nTracking: {r['tracking_url']}" if r["tracking_url"] else "") for r in rows]
    await update.message.reply_text("\n\n".join(lines), reply_markup=KEYBOARD)

async def offers(update: Update, context: ContextTypes.DEFAULT_TYPE):
    conn = await db()
    try:
        rows = await conn.fetch("""SELECT title,description FROM offers WHERE published=TRUE AND (starts_at IS NULL OR starts_at<=now()) AND (ends_at IS NULL OR ends_at>=now()) ORDER BY id DESC LIMIT 10""")
    finally:
        await conn.close()
    msg = "\n\n".join(f"🎁 {r['title']}\n{r['description']}" for r in rows) if rows else "No active offers right now. Please refresh later."
    await update.message.reply_text(msg, reply_markup=KEYBOARD)

async def live_chat(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = await ensure_user(update)
    conn = await db()
    try:
        conv = await conn.fetchrow("INSERT INTO conversations(user_id) VALUES($1) RETURNING id", user["id"])
    finally:
        await conn.close()
    context.user_data["conversation_id"] = conv["id"]
    await update.message.reply_text("Live chat opened. Send your message here; type /endchat to close.", reply_markup=KEYBOARD)

async def support(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = await ensure_user(update)
    conn = await db()
    try:
        ticket = await conn.fetchrow("INSERT INTO support_tickets(user_id,subject) VALUES($1,'Customer support request') ON CONFLICT DO NOTHING RETURNING id", user["id"])
    except asyncpg.exceptions.UniqueViolationError:
        ticket = None
    finally:
        await conn.close()
    await update.message.reply_text("Your support request is open. An admin will follow up here.", reply_markup=KEYBOARD)

async def contact(update: Update, context: ContextTypes.DEFAULT_TYPE):
    contact_value = os.environ.get("BUSINESS_CONTACT") or "Please use Live Chat or Support."
    await update.message.reply_text(f"Contact: {contact_value}", reply_markup=KEYBOARD)

async def cancel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    context.user_data.clear()
    await update.message.reply_text("Cancelled. Your menu is still available below.", reply_markup=KEYBOARD)
    return ConversationHandler.END

async def endchat(update: Update, context: ContextTypes.DEFAULT_TYPE):
    cid = context.user_data.pop("conversation_id", None)
    if cid:
        conn = await db()
        try:
            await conn.execute("UPDATE conversations SET status='CLOSED',closed_at=now() WHERE id=$1", cid)
        finally:
            await conn.close()
    await update.message.reply_text("Chat closed.", reply_markup=KEYBOARD)

async def route_chat(update: Update, context: ContextTypes.DEFAULT_TYPE):
    cid = context.user_data.get("conversation_id")
    if not cid:
        await update.message.reply_text("Choose an option from the menu below.", reply_markup=KEYBOARD)
        return
    conn = await db()
    try:
        await conn.execute("INSERT INTO messages(conversation_id,sender_id,sender_role,body) VALUES($1,$2,'CUSTOMER',$3)", cid, update.effective_user.id, update.message.text)
    finally:
        await conn.close()
    if OWNER_ID:
        await context.bot.send_message(OWNER_ID, f"Live chat | {update.effective_user.full_name} | conversation {cid}\n{update.message.text}")
    await update.message.reply_text("Message sent to support.", reply_markup=KEYBOARD)

async def admin_orders(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id != OWNER_ID:
        return
    conn = await db()
    try:
        rows = await conn.fetch("""SELECT o.order_code,u.full_name,o.status FROM orders o JOIN users u ON u.id=o.user_id ORDER BY o.id DESC LIMIT 15""")
    finally:
        await conn.close()
    await update.message.reply_text("\n".join(f"{r['order_code']} | {r['full_name']} | {r['status']}" for r in rows) or "No orders yet.")

async def post_init(app: Application):
    await init_database()
    conn = await db()
    try:
        await conn.execute("SELECT 1")
    finally:
        await conn.close()
    log.info("Doremoon Swiggy Telegram worker ready")

async def dispatch_notifications(context: ContextTypes.DEFAULT_TYPE):
    conn=await db()
    try:
        rows=await conn.fetch("SELECT n.id,n.order_id,n.message,u.telegram_id FROM notifications n JOIN users u ON u.id=n.user_id WHERE n.sent_at IS NULL ORDER BY n.id LIMIT 30")
        for row in rows:
            try:
                await context.bot.send_message(row["telegram_id"], "Order " + str(row["order_id"]) + ": " + row["message"], reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("Delivered ✅", callback_data="delivery:delivered:" + str(row["order_id"])), InlineKeyboardButton("Problem ❌", callback_data="delivery:problem:" + str(row["order_id"]))]]) if "Delivery reminder" in row["message"] else None)
                await conn.execute("UPDATE notifications SET sent_at=now() WHERE id=$1",row["id"])
            except Exception:
                log.exception("Could not deliver notification %s",row["id"])
    finally:
        await conn.close()

def build_application():
    app = Application.builder().token(TOKEN).build()
    order_flow = ConversationHandler(
        entry_points=[MessageHandler(filters.Regex("^🛒 Place Order$"), place_order)],
        states={
            CART:[MessageHandler(filters.TEXT & ~filters.COMMAND, got_cart)],
            ADDRESS:[MessageHandler(filters.TEXT & ~filters.COMMAND, got_address)],
            QUANTITY:[MessageHandler(filters.TEXT & ~filters.COMMAND, got_quantity)],
            INSTRUCTIONS:[MessageHandler(filters.TEXT & ~filters.COMMAND, got_instructions)],
        },
        fallbacks=[CommandHandler("cancel", cancel),MessageHandler(filters.Regex("^❌ Cancel$"),cancel)],
        allow_reentry=True,
    )
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("orders", admin_orders))
    app.add_handler(CommandHandler("quote", admin_quote))
    app.add_handler(CommandHandler("quoteaccept", quoteaccept))
    app.add_handler(CommandHandler("quotenegotiate", quotenegotiate))
    app.add_handler(CommandHandler("reject", admin_reject))
    app.add_handler(CommandHandler("proofs", admin_proofs))
    app.add_handler(CommandHandler("verifyproof", admin_verifyproof))
    app.add_handler(CommandHandler("track", admin_track))
    app.add_handler(MessageHandler(filters.PHOTO, handle_photo))
    app.add_handler(CommandHandler("endchat", endchat))
    app.add_handler(CallbackQueryHandler(delivery_callback, pattern="^delivery:"))
    app.add_handler(order_flow)
    app.add_handler(MessageHandler(filters.Regex("^📦 My Orders$"), my_orders))
    app.add_handler(MessageHandler(filters.Regex("^(🎁 Offers|🔄 Refresh Offers)$"), offers))
    app.add_handler(MessageHandler(filters.Regex("^💬 Live Chat$"), live_chat))
    app.add_handler(MessageHandler(filters.Regex("^🆘 Support$"), support))
    app.add_handler(MessageHandler(filters.Regex("^☎️ Contact$"), contact))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, route_chat))
    if app.job_queue:
        app.job_queue.run_repeating(dispatch_notifications, interval=15, first=10)
    return app

async def start_embedded_bot():
    telegram_app = build_application()
    await telegram_app.initialize()
    await post_init(telegram_app)
    if telegram_app.updater is None:
        raise RuntimeError("Telegram updater is unavailable")
    await telegram_app.updater.start_polling(drop_pending_updates=False)
    await telegram_app.start()
    log.info("Doremoon Swiggy Telegram polling started")
    return telegram_app

async def stop_embedded_bot(telegram_app):
    if telegram_app.updater and telegram_app.updater.running:
        await telegram_app.updater.stop()
    if telegram_app.running:
        await telegram_app.stop()
    await telegram_app.shutdown()

def main():
    app = build_application()
    app.run_polling(drop_pending_updates=False)

if __name__ == "__main__":
    main()
