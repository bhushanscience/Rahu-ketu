import os
import asyncpg
from db import connect
from telegram import Update, InlineKeyboardMarkup, InlineKeyboardButton
from telegram.ext import ContextTypes

OWNER = int(os.environ.get("OWNER_TELEGRAM_ID", "0"))

def is_owner(update: Update) -> bool:
    return bool(OWNER and update.effective_user and update.effective_user.id == OWNER)

async def admin_menu(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await update.message.reply_text("This panel is restricted to authorized admins.")
        return
    keyboard = InlineKeyboardMarkup([
        [InlineKeyboardButton("📊 Dashboard", callback_data="panel:stats"), InlineKeyboardButton("📦 Orders", callback_data="panel:orders")],
        [InlineKeyboardButton("💳 Payment Proofs", callback_data="panel:proofs"), InlineKeyboardButton("🎫 Support Tickets", callback_data="panel:tickets")],
        [InlineKeyboardButton("👥 Customers", callback_data="panel:customers"), InlineKeyboardButton("📣 Broadcast Help", callback_data="panel:broadcast")],
    ])
    await update.message.reply_text("🍽️ SWIGGY PALACE — ADMIN CONTROL PANEL\nChoose a section:", reply_markup=keyboard)

async def admin_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not is_owner(update):
        await q.answer("Not authorized", show_alert=True)
        return
    await q.answer()
    c = await connect()
    try:
        if q.data == "panel:stats":
            row = await c.fetchrow("""SELECT count(*) total,
              count(*) FILTER(WHERE created_at::date=now()::date) today,
              count(*) FILTER(WHERE status NOT IN ('DELIVERED','AUTO_COMPLETED','CANCELLED','REJECTED')) active,
              count(*) FILTER(WHERE status IN ('DELIVERED','AUTO_COMPLETED')) completed FROM orders""")
            pending = await c.fetchval("SELECT count(*) FROM payment_proofs WHERE status='SUBMITTED'")
            tickets = await c.fetchval("SELECT count(*) FROM support_tickets WHERE status<>'CLOSED'")
            text = f"📊 Dashboard\nTotal orders: {row['total']}\nToday: {row['today']}\nActive: {row['active']}\nCompleted: {row['completed']}\nPending proofs: {pending}\nOpen tickets: {tickets}"
        elif q.data == "panel:orders":
            rows = await c.fetch("""SELECT o.id,o.order_code,o.status,u.full_name FROM orders o JOIN users u ON u.id=o.user_id ORDER BY o.id DESC LIMIT 15""")
            text = "📦 Recent Orders\n" + ("\n".join(f"{r['order_code']} | {r['full_name']} | {r['status']} | ID {r['id']}" for r in rows) if rows else "No orders yet.")
        elif q.data == "panel:proofs":
            rows = await c.fetch("""SELECT pp.id,p.order_id,p.kind,p.amount,pp.utr FROM payment_proofs pp JOIN payments p ON p.id=pp.payment_id WHERE pp.status='SUBMITTED' ORDER BY pp.id LIMIT 15""")
            text = "💳 Pending Payment Proofs\n" + ("\n".join(f"Proof {r['id']} | Order {r['order_id']} | {r['kind']} ₹{r['amount']} | UTR {r['utr'] or '-'}" for r in rows) if rows else "No pending proofs.")
            text += "\nUse /verifyproof PROOF_ID yes|no"
        elif q.data == "panel:tickets":
            rows = await c.fetch("""SELECT t.id,t.subject,t.status,u.full_name FROM support_tickets t JOIN users u ON u.id=t.user_id WHERE t.status<>'CLOSED' ORDER BY t.id DESC LIMIT 15""")
            text = "🎫 Open Tickets\n" + ("\n".join(f"#{r['id']} | {r['full_name']} | {r['status']} | {r['subject']}" for r in rows) if rows else "No open tickets.")
            text += "\nUse /closeticket TICKET_ID"
        elif q.data == "panel:customers":
            rows = await c.fetch("SELECT id,full_name,telegram_id,is_blocked FROM users ORDER BY id DESC LIMIT 15")
            text = "👥 Recent Customers\n" + ("\n".join(f"{r['id']} | {r['full_name']} | {r['telegram_id']} | {'BLOCKED' if r['is_blocked'] else 'ACTIVE'}" for r in rows) if rows else "No customers yet.")
            text += "\nUse /block USER_ID reason or /unblock USER_ID"
        else:
            text = "📣 Broadcast\nUse /broadcast Your message here\nFor all active customers, queued messages are delivered by the Telegram worker."
    finally:
        await c.close()
    await q.edit_message_text(text, reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("↻ Refresh Panel", callback_data=q.data)]]))

async def admin_reply(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update): return
    if len(context.args) < 2:
        await update.message.reply_text("Usage: /reply CONVERSATION_ID message")
        return
    try: cid = int(context.args[0])
    except ValueError:
        await update.message.reply_text("Invalid conversation ID.")
        return
    body = " ".join(context.args[1:]).strip()
    c = await connect()
    try:
        async with c.transaction():
            cv = await c.fetchrow("SELECT user_id FROM conversations WHERE id=$1 AND status='OPEN' FOR UPDATE", cid)
            if not cv:
                await update.message.reply_text("Open conversation not found.")
                return
            await c.execute("INSERT INTO messages(conversation_id,sender_id,sender_role,body) VALUES($1,$2,'ADMIN',$3)", cid, OWNER, body)
            await c.execute("UPDATE conversations SET last_message_at=now() WHERE id=$1", cid)
            await c.execute("INSERT INTO notifications(user_id,message) VALUES($1,$2)", cv["user_id"], "Support reply: " + body[:500])
    finally:
        await c.close()
    await update.message.reply_text("Reply queued for customer.")

async def admin_broadcast(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update): return
    message = " ".join(context.args).strip()
    if not message:
        await update.message.reply_text("Usage: /broadcast Your announcement")
        return
    c = await connect()
    try:
        async with c.transaction():
            batch = await c.fetchrow("INSERT INTO broadcast_batches(admin_id,message,audience) VALUES($1,$2,'ALL') RETURNING id", OWNER, message)
            count = await c.fetchval("SELECT count(*) FROM users WHERE is_blocked=FALSE")
            await c.execute("INSERT INTO notifications(user_id,message) SELECT id,$1 FROM users WHERE is_blocked=FALSE", message)
            await c.execute("UPDATE broadcast_batches SET recipient_count=$1 WHERE id=$2", count, batch["id"])
    finally:
        await c.close()
    await update.message.reply_text(f"Broadcast #{batch['id']} queued for {count} customers.")

async def admin_tickets(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update): return
    c = await connect()
    try:
        rows = await c.fetch("SELECT t.id,t.subject,t.status,u.full_name FROM support_tickets t JOIN users u ON u.id=t.user_id WHERE t.status<>'CLOSED' ORDER BY t.id DESC LIMIT 30")
    finally:
        await c.close()
    await update.message.reply_text("\n".join(f"#{r['id']} | {r['full_name']} | {r['status']} | {r['subject']}" for r in rows) or "No open tickets.")

async def close_ticket(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update): return
    if not context.args:
        await update.message.reply_text("Usage: /closeticket TICKET_ID")
        return
    try: tid = int(context.args[0])
    except ValueError: return
    c = await connect()
    try:
        row = await c.fetchrow("UPDATE support_tickets SET status='CLOSED',closed_at=now() WHERE id=$1 RETURNING user_id,order_id", tid)
        if row:
            await c.execute("INSERT INTO notifications(user_id,order_id,message) VALUES($1,$2,$3)", row["user_id"], row["order_id"], "Your support ticket has been closed. Reply to open a new request.")
    finally:
        await c.close()
    await update.message.reply_text("Ticket closed." if row else "Ticket not found.")

async def block_customer(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update): return
    if not context.args:
        await update.message.reply_text("Usage: /block USER_ID reason")
        return
    try: uid = int(context.args[0])
    except ValueError: return
    reason = " ".join(context.args[1:]) or "Admin restriction"
    c = await connect()
    try:
        row = await c.fetchrow("UPDATE users SET is_blocked=TRUE,block_reason=$2 WHERE id=$1 RETURNING telegram_id", uid, reason)
        if row: await c.execute("INSERT INTO customer_blocks(user_id,reason,blocked_by) VALUES($1,$2,$3) ON CONFLICT(user_id) DO UPDATE SET reason=EXCLUDED.reason,blocked_by=EXCLUDED.blocked_by,created_at=now()", uid, reason, OWNER)
    finally:
        await c.close()
    await update.message.reply_text("Customer blocked." if row else "Customer not found.")

async def unblock_customer(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update): return
    if not context.args:
        await update.message.reply_text("Usage: /unblock USER_ID")
        return
    try: uid = int(context.args[0])
    except ValueError: return
    c = await connect()
    try:
        row = await c.fetchrow("UPDATE users SET is_blocked=FALSE,block_reason=NULL WHERE id=$1 RETURNING id", uid)
        await c.execute("DELETE FROM customer_blocks WHERE user_id=$1", uid)
    finally:
        await c.close()
    await update.message.reply_text("Customer unblocked." if row else "Customer not found.")

async def refund_request(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if len(context.args) < 2:
        await update.message.reply_text("Usage: /refund ORDER_ID reason")
        return
    try: oid = int(context.args[0])
    except ValueError:
        await update.message.reply_text("Invalid order ID.")
        return
    reason = " ".join(context.args[1:]).strip()
    c = await connect()
    try:
        order = await c.fetchrow("SELECT o.id,o.order_code,o.user_id,u.telegram_id FROM orders o JOIN users u ON u.id=o.user_id WHERE o.id=$1", oid)
        if not order or order["telegram_id"] != update.effective_user.id:
            await update.message.reply_text("Order not found for your account.")
            return
        row = await c.fetchrow("INSERT INTO refund_requests(order_id,user_id,reason) VALUES($1,$2,$3) RETURNING id", oid, order["user_id"], reason)
    finally:
        await c.close()
    await update.message.reply_text(f"Refund request #{row['id']} submitted for {order['order_code']}. Admin will review it.")
    if OWNER:
        await context.bot.send_message(OWNER, f"New refund request #{row['id']} for {order['order_code']}: {reason}")

async def rate_order(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if len(context.args) < 2:
        await update.message.reply_text("Usage: /rate ORDER_ID 1-5 [feedback]")
        return
    try: oid = int(context.args[0]); rating = int(context.args[1])
    except ValueError:
        await update.message.reply_text("Invalid order ID or rating.")
        return
    if rating < 1 or rating > 5:
        await update.message.reply_text("Rating must be from 1 to 5.")
        return
    feedback = " ".join(context.args[2:]) or None
    c = await connect()
    try:
        order = await c.fetchrow("SELECT o.status,o.user_id,u.telegram_id FROM orders o JOIN users u ON u.id=o.user_id WHERE o.id=$1", oid)
        if not order or order["telegram_id"] != update.effective_user.id:
            await update.message.reply_text("Order not found for your account.")
            return
        if order["status"] not in {"DELIVERED","AUTO_COMPLETED"}:
            await update.message.reply_text("You can rate after delivery.")
            return
        review = await c.fetchrow("INSERT INTO reviews(order_id,user_id,rating,review_text) VALUES($1,$2,$3,$4) ON CONFLICT(order_id) DO NOTHING RETURNING id", oid, order["user_id"], rating, feedback)
    finally:
        await c.close()
    await update.message.reply_text("Thank you for your feedback." if review else "A review already exists for this order.")


async def cancel_order_request(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if len(context.args) < 1:
        await update.message.reply_text("Usage: /cancelorder ORDER_ID [reason]")
        return
    try: oid = int(context.args[0])
    except ValueError:
        await update.message.reply_text("Invalid order ID.")
        return
    reason = " ".join(context.args[1:]).strip() or "Customer requested cancellation"
    c = await connect()
    try:
        async with c.transaction():
            order = await c.fetchrow("SELECT o.id,o.order_code,o.user_id,o.status,u.telegram_id FROM orders o JOIN users u ON u.id=o.user_id WHERE o.id=$1 FOR UPDATE", oid)
            if not order or order["telegram_id"] != update.effective_user.id:
                await update.message.reply_text("Order not found for your account.")
                return
            if order["status"] in {"DELIVERED","AUTO_COMPLETED","CANCELLED","REJECTED"}:
                await update.message.reply_text("This order can no longer be cancelled.")
                return
            await c.execute("UPDATE orders SET status='CANCEL_REQUESTED',customer_cancel_reason=$2,updated_at=now() WHERE id=$1", oid, reason)
            await c.execute("INSERT INTO support_tickets(user_id,order_id,subject,priority) VALUES($1,$2,$3,'HIGH') ON CONFLICT DO NOTHING", order["user_id"], oid, "Cancellation request: "+reason)
    finally:
        await c.close()
    await update.message.reply_text("Cancellation request submitted. Admin will review it.")
    if OWNER:
        await context.bot.send_message(OWNER, f"Cancellation requested for {order['order_code']}: {reason}")

async def tip_request(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if len(context.args) < 2:
        await update.message.reply_text("Usage: /tip ORDER_ID AMOUNT")
        return
    try: oid = int(context.args[0]); amount = float(context.args[1])
    except ValueError:
        await update.message.reply_text("Invalid order ID or amount.")
        return
    if amount <= 0 or amount > 100000:
        await update.message.reply_text("Enter an amount greater than zero and no more than ₹100000.")
        return
    c = await connect()
    try:
        order = await c.fetchrow("SELECT o.id,o.order_code,o.user_id,u.telegram_id FROM orders o JOIN users u ON u.id=o.user_id WHERE o.id=$1", oid)
        if not order or order["telegram_id"] != update.effective_user.id:
            await update.message.reply_text("Order not found for your account.")
            return
        row = await c.fetchrow("INSERT INTO tips(order_id,user_id,amount) VALUES($1,$2,$3) RETURNING id", oid, order["user_id"], amount)
    finally:
        await c.close()
    await update.message.reply_text(f"Tip request #{row['id']} for ₹{amount:.2f} submitted. Admin will confirm the payment method.")
    if OWNER:
        await context.bot.send_message(OWNER, f"Tip request #{row['id']} | {order['order_code']} | ₹{amount:.2f}")
