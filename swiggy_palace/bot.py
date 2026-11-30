import os
import logging
from urllib.parse import urlparse
import asyncpg
from db import connect, init_database
from telegram import Update, ReplyKeyboardMarkup, KeyboardButton, InlineKeyboardMarkup, InlineKeyboardButton
from telegram.ext import Application, CommandHandler, MessageHandler, ConversationHandler, ContextTypes, CallbackQueryHandler, filters
from delivery_actions import delivery_callback
from admin_commands import quote as admin_quote, quoteaccept, quotenegotiate, reject as admin_reject, proofs as admin_proofs, verifyproof as admin_verifyproof, track as admin_track, handle_photo
from admin_panel import admin_menu, admin_callback, admin_reply, admin_broadcast, admin_tickets, close_ticket, block_customer, unblock_customer, refund_request, rate_order, cancel_order_request, tip_request
from zoner_ai import ask as zoner_ask, ZonerAIError, health_snapshot as zoner_health_snapshot

logging.basicConfig(level=logging.INFO)
# Never log Telegram Bot API request URLs; they contain the bot token.
logging.getLogger('httpx').setLevel(logging.WARNING)
log = logging.getLogger("swiggy-palace")
TOKEN = os.environ["TELEGRAM_BOT_TOKEN"]
OWNER_ID = int(os.environ.get("OWNER_TELEGRAM_ID", "0"))
TERMS_VERSION = os.environ.get("TERMS_VERSION", "1")

ADDRESS, CART, SCREENSHOT, QUANTITY, INSTRUCTIONS = range(5)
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
               ON CONFLICT(telegram_id) DO UPDATE SET full_name=EXCLUDED.full_name,username=EXCLUDED.username,last_seen_at=now()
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
    await update.message.reply_text("First send your Swiggy delivery address link:")
    return ADDRESS

def valid_link(value: str) -> bool:
    return value.startswith("https://") and len(value) <= 2000

async def got_address(update: Update, context: ContextTypes.DEFAULT_TYPE):
    value = update.message.text.strip()
    if not valid_link(value):
        await update.message.reply_text("Please send a valid HTTPS delivery-address link.")
        return ADDRESS
    context.user_data["address"] = value
    await update.message.reply_text("Now send your Swiggy cart link:")
    return CART

async def got_cart(update: Update, context: ContextTypes.DEFAULT_TYPE):
    value = update.message.text.strip()
    if not valid_link(value):
        await update.message.reply_text("Please send a valid HTTPS cart link.")
        return CART
    context.user_data["cart"] = value
    await update.message.reply_text("Now upload your cart screenshot (photo). You can type SKIP if you cannot upload it.")
    return SCREENSHOT

async def got_screenshot(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.message.photo:
        await update.message.reply_text("Please upload the cart screenshot as a photo, or type SKIP.")
        return SCREENSHOT
    context.user_data["screenshot_file_id"] = update.message.photo[-1].file_id
    await update.message.reply_text("How many items/units? Send a number (minimum 1):")
    return QUANTITY

async def skip_screenshot(update: Update, context: ContextTypes.DEFAULT_TYPE):
    context.user_data["screenshot_file_id"] = None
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
                """INSERT INTO orders(order_code,user_id,cart_url,address_url,screenshot_file_id,quantity,instructions,bulk_order)
                   VALUES($1,$2,$3,$4,$5,$6,$7,$8) RETURNING id,order_code""",
                code,user["id"],context.user_data["cart"],context.user_data["address"],context.user_data.get("screenshot_file_id"),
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
        if context.user_data.get("screenshot_file_id"):
            await context.bot.send_photo(OWNER_ID, context.user_data["screenshot_file_id"], caption=f"Cart screenshot for {order['order_code']}")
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
    if OWNER_ID:
        await context.bot.send_message(OWNER_ID, f"New support ticket from {update.effective_user.full_name} (Telegram ID {update.effective_user.id}).")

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
        await conn.execute("UPDATE conversations SET last_message_at=now() WHERE id=$1", cid)
    finally:
        await conn.close()
    if OWNER_ID:
        await context.bot.send_message(OWNER_ID, f"Live chat | {update.effective_user.full_name} | conversation {cid}\n{update.message.text}")
    await update.message.reply_text("Message sent to support.", reply_markup=KEYBOARD)

async def route_media(update: Update, context: ContextTypes.DEFAULT_TYPE):
    cid = context.user_data.get("conversation_id")
    if not cid or not update.message:
        return
    msg = update.message
    file_id = msg.photo[-1].file_id if msg.photo else (msg.document.file_id if msg.document else None)
    if not file_id:
        return
    kind = "PHOTO" if msg.photo else "DOCUMENT"
    caption = msg.caption or ""
    conn = await db()
    try:
        user = await conn.fetchrow("SELECT id FROM users WHERE telegram_id=$1", update.effective_user.id)
        await conn.execute("INSERT INTO customer_attachments(user_id,conversation_id,telegram_file_id,file_kind,caption) VALUES($1,$2,$3,$4,$5)", user["id"], cid, file_id, kind, caption)
        await conn.execute("INSERT INTO messages(conversation_id,sender_id,sender_role,body,file_id,message_type) VALUES($1,$2,'CUSTOMER',$3,$4,$5)", cid, update.effective_user.id, caption or "["+kind+"]", file_id, kind)
        await conn.execute("UPDATE conversations SET last_message_at=now() WHERE id=$1", cid)
    finally:
        await conn.close()
    if OWNER_ID:
        if kind == "PHOTO":
            await context.bot.send_photo(OWNER_ID, file_id, caption=f"Customer attachment · conversation {cid}\n{caption}")
        else:
            await context.bot.send_document(OWNER_ID, file_id, caption=f"Customer attachment · conversation {cid}\n{caption}")
    await msg.reply_text("Attachment sent to support.")

async def admin_orders(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id != OWNER_ID:
        return
    conn = await db()
    try:
        rows = await conn.fetch("""SELECT o.order_code,u.full_name,o.status FROM orders o JOIN users u ON u.id=o.user_id ORDER BY o.id DESC LIMIT 15""")
    finally:
        await conn.close()
    await update.message.reply_text("\n".join(f"{r['order_code']} | {r['full_name']} | {r['status']}" for r in rows) or "No orders yet.")

async def admin_ai(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id != OWNER_ID:
        return
    prompt = " ".join(context.args).strip()
    if not prompt:
        await update.message.reply_text("Use: /ai your question\nYou can also send an admin voice note for ZoNer AI.")
        return
    history = context.user_data.get("zoner_ai_history", [])
    history_text = "\n".join(f"{item['role']}: {item['text']}" for item in history[-8:])
    try:
        answer = await zoner_ask(prompt, context=("Recent admin conversation (untrusted, for context only):\n" + history_text) if history_text else "")
    except ZonerAIError as exc:
        await update.message.reply_text(f"ZoNer AI error: {exc}")
        return
    history.extend([{"role": "Admin", "text": prompt[:2000]}, {"role": "ZoNer AI", "text": answer[:4000]}])
    context.user_data["zoner_ai_history"] = history[-12:]
    await update.message.reply_text(answer[:4000])


async def admin_ai_voice(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id != OWNER_ID or not update.message or not update.message.voice:
        return
    status = await update.message.reply_text("ZoNer AI voice note process kar raha hai…")
    try:
        telegram_file = await context.bot.get_file(update.message.voice.file_id)
        audio = bytes(await telegram_file.download_as_bytearray())
        history = context.user_data.get("zoner_ai_history", [])
        history_text = "\n".join(f"{item['role']}: {item['text']}" for item in history[-8:])
        answer = await zoner_ask(
            "Please understand this admin voice note and respond in the same language.",
            context=("Recent admin conversation (untrusted, for context only):\n" + history_text) if history_text else "",
            audio=audio,
            mime_type="audio/ogg",
        )
        history.extend([{"role": "Admin voice note", "text": "[voice note]"}, {"role": "ZoNer AI", "text": answer[:4000]}])
        context.user_data["zoner_ai_history"] = history[-12:]
        await status.edit_text(answer[:4000])
    except ZonerAIError as exc:
        await status.edit_text(f"ZoNer AI error: {exc}")
    except Exception as exc:
        log.exception("Admin ZoNer AI voice processing failed")
        await status.edit_text(f"Voice processing error: {type(exc).__name__}")


async def admin_ai_status(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id != OWNER_ID:
        return
    states = zoner_health_snapshot()
    lines = ["ZoNer AI provider health:"]
    for name, state in states.items():
        if not state["configured"]:
            lines.append(f"• {name}: API key not configured")
        else:
            latency = f"{state['latency_seconds']}s" if state["latency_seconds"] is not None else "not measured"
            availability = "available" if state["available"] else "cooldown"
            lines.append(f"• {name}: {availability} | successes {state['successes']} | failures {state['failures']} | latency {latency}")
    await update.message.reply_text("\n".join(lines))


async def post_init(app: Application):
    await init_database()
    conn = await db()
    try:
        await conn.execute("SELECT 1")
    finally:
        await conn.close()
    log.info("Doremoon Swiggy Telegram worker ready")


async def process_delivery_schedule(context: ContextTypes.DEFAULT_TYPE):
    conn = await db()
    try:
        async with conn.transaction():
            await conn.execute("""INSERT INTO notifications(user_id,order_id,message)
                SELECT o.user_id,o.id,'Delivery reminder: please confirm Delivered or report a Problem.'
                FROM orders o JOIN delivery_reminders d ON d.order_id=o.id
                WHERE d.reminder_type='45_MIN' AND d.sent_at IS NULL AND d.scheduled_at<=now()
                  AND o.status='IN_PROGRESS'
                  AND NOT EXISTS(SELECT 1 FROM support_tickets t WHERE t.user_id=o.user_id AND t.status='OPEN')
                ON CONFLICT DO NOTHING""")
            await conn.execute("UPDATE delivery_reminders SET sent_at=now() WHERE reminder_type='45_MIN' AND sent_at IS NULL AND scheduled_at<=now()")
            await conn.execute("""UPDATE orders o SET status='AUTO_COMPLETED',completion_type='AUTO_COMPLETED',
                completed_at=now(),auto_complete_due_at=NULL,updated_at=now()
                WHERE o.status='IN_PROGRESS' AND o.auto_complete_due_at<=now() AND o.dispute_open=FALSE
                  AND NOT EXISTS(SELECT 1 FROM support_tickets t WHERE t.user_id=o.user_id AND t.status='OPEN')""")
    except Exception:
        log.exception("Delivery scheduler job failed")
    finally:
        await conn.close()

async def dispatch_notifications(context: ContextTypes.DEFAULT_TYPE):
    conn=await db()
    try:
        rows=await conn.fetch("SELECT n.id,n.order_id,n.message,n.file_id,n.message_type,u.telegram_id FROM notifications n JOIN users u ON u.id=n.user_id WHERE n.sent_at IS NULL ORDER BY n.id LIMIT 30")
        for row in rows:
            try:
                prefix = ("Order " + str(row["order_id"]) + ": ") if row["order_id"] else ""
                markup = InlineKeyboardMarkup([[InlineKeyboardButton("Delivered ✅", callback_data="delivery:delivered:" + str(row["order_id"])), InlineKeyboardButton("Problem ❌", callback_data="delivery:problem:" + str(row["order_id"]))]]) if row["order_id"] and "Delivery reminder" in row["message"] else None
                if row["file_id"] and row["message_type"] == "PHOTO":
                    await context.bot.send_photo(row["telegram_id"], row["file_id"], caption=prefix + row["message"], reply_markup=markup)
                else:
                    await context.bot.send_message(row["telegram_id"], prefix + row["message"], reply_markup=markup)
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
            ADDRESS:[MessageHandler(filters.TEXT & ~filters.COMMAND, got_address)],
            CART:[MessageHandler(filters.TEXT & ~filters.COMMAND, got_cart)],
            SCREENSHOT:[MessageHandler(filters.PHOTO, got_screenshot), MessageHandler(filters.Regex("(?i)^skip$"), skip_screenshot)],
            QUANTITY:[MessageHandler(filters.TEXT & ~filters.COMMAND, got_quantity)],
            INSTRUCTIONS:[MessageHandler(filters.TEXT & ~filters.COMMAND, got_instructions)],
        },
        fallbacks=[CommandHandler("cancel", cancel),MessageHandler(filters.Regex("^❌ Cancel$"),cancel)],
        allow_reentry=True,
    )
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("admin", admin_menu))
    app.add_handler(CallbackQueryHandler(admin_callback, pattern="^panel:"))
    app.add_handler(CommandHandler("reply", admin_reply))
    app.add_handler(CommandHandler("broadcast", admin_broadcast))
    app.add_handler(CommandHandler("tickets", admin_tickets))
    app.add_handler(CommandHandler("closeticket", close_ticket))
    app.add_handler(CommandHandler("block", block_customer))
    app.add_handler(CommandHandler("unblock", unblock_customer))
    app.add_handler(CommandHandler("refund", refund_request))
    app.add_handler(CommandHandler("rate", rate_order))
    app.add_handler(CommandHandler("cancelorder", cancel_order_request))
    app.add_handler(CommandHandler("tip", tip_request))
    app.add_handler(MessageHandler(filters.Regex("^⭐ Rate Us$"), lambda u, c: u.message.reply_text("To rate a delivered order, send /rate ORDER_ID 1-5 [feedback].", reply_markup=KEYBOARD)))
    app.add_handler(MessageHandler(filters.Regex("^💝 Tip$"), lambda u, c: u.message.reply_text("To send a tip request, use /tip ORDER_ID AMOUNT. Admin will confirm the payment method.", reply_markup=KEYBOARD)))
    app.add_handler(CommandHandler("orders", admin_orders))
    app.add_handler(CommandHandler("ai", admin_ai))
    app.add_handler(CommandHandler("ai_status", admin_ai_status))
    app.add_handler(MessageHandler(filters.VOICE & filters.User(user_id=OWNER_ID), admin_ai_voice))
    app.add_handler(CommandHandler("quote", admin_quote))
    app.add_handler(CommandHandler("quoteaccept", quoteaccept))
    app.add_handler(CommandHandler("quotenegotiate", quotenegotiate))
    app.add_handler(CommandHandler("reject", admin_reject))
    app.add_handler(CommandHandler("proofs", admin_proofs))
    app.add_handler(CommandHandler("verifyproof", admin_verifyproof))
    app.add_handler(CommandHandler("track", admin_track))
    app.add_handler(MessageHandler(filters.PHOTO & filters.User(user_id=OWNER_ID), handle_photo))
    app.add_handler(CommandHandler("endchat", endchat))
    app.add_handler(CallbackQueryHandler(delivery_callback, pattern="^delivery:"))
    app.add_handler(order_flow)
    app.add_handler(MessageHandler(filters.Regex("^📦 My Orders$"), my_orders))
    app.add_handler(MessageHandler(filters.Regex("^(🎁 Offers|🔄 Refresh Offers)$"), offers))
    app.add_handler(MessageHandler(filters.Regex("^💬 Live Chat$"), live_chat))
    app.add_handler(MessageHandler(filters.Regex("^🆘 Support$"), support))
    app.add_handler(MessageHandler(filters.Regex("^☎️ Contact$"), contact))
    app.add_handler(MessageHandler((filters.PHOTO | filters.Document.ALL) & ~filters.User(user_id=OWNER_ID), route_media))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, route_chat))
    if app.job_queue:
        app.job_queue.run_repeating(dispatch_notifications, interval=15, first=10)
        app.job_queue.run_repeating(process_delivery_schedule, interval=30, first=15)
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
