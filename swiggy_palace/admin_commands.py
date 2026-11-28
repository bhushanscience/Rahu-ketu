import os
import asyncpg
from telegram import Update
from telegram.ext import ContextTypes

DB=os.environ["DATABASE_URL"]
OWNER=int(os.environ.get("OWNER_TELEGRAM_ID","0"))

async def _admin(update):
    return bool(OWNER and update.effective_user and update.effective_user.id==OWNER)

async def quote(update:Update,context:ContextTypes.DEFAULT_TYPE):
    if not await _admin(update): return
    if len(context.args)<3:
        await update.message.reply_text("Use /quote ORDER_ID FOOD_AMOUNT SERVICE_CHARGE"); return
    try: oid=int(context.args[0]); food=float(context.args[1]); fee=float(context.args[2])
    except ValueError: await update.message.reply_text("Invalid numbers."); return
    if food<0 or fee<0: await update.message.reply_text("Amounts cannot be negative."); return
    c=await asyncpg.connect(DB)
    try:
        async with c.transaction():
            o=await c.fetchrow("SELECT o.order_code,o.id,u.telegram_id,u.full_name FROM orders o JOIN users u ON u.id=o.user_id WHERE o.id=$1 FOR UPDATE",oid)
            if not o: await update.message.reply_text("Order not found."); return
            version=await c.fetchval("SELECT COALESCE(MAX(version),0)+1 FROM quotations WHERE order_id=$1",oid)
            total=food+fee
            await c.execute("INSERT INTO quotations(order_id,version,food_amount,service_charge,total,status,created_by) VALUES($1,$2,$3,$4,$5,'PENDING',$6)",oid,version,food,fee,total,OWNER)
            await c.execute("UPDATE orders SET status='QUOTED',service_charge_required=$2 WHERE id=$1",oid,fee>0)
    finally: await c.close()
    await context.bot.send_message(o["telegram_id"],"Quotation "+o["order_code"]+"\nFood: ₹"+str(food)+"\nService: ₹"+str(fee)+"\nTotal: ₹"+str(total)+"\nAccept with /quoteaccept "+str(oid)+" or negotiate with /quotenegotiate "+str(oid)+" AMOUNT")
    await update.message.reply_text("Quotation sent to "+o["full_name"]+".")

async def quoteaccept(update:Update,context:ContextTypes.DEFAULT_TYPE):
    if not context.args: return
    try: oid=int(context.args[0])
    except ValueError: return
    c=await asyncpg.connect(DB)
    try:
        owner=await c.fetchval("SELECT u.telegram_id FROM orders o JOIN users u ON u.id=o.user_id WHERE o.id=$1",oid)
        if owner!=update.effective_user.id: await update.message.reply_text("Not your order."); return
        q=await c.fetchrow("SELECT * FROM quotations WHERE order_id=$1 ORDER BY version DESC LIMIT 1",oid)
        if not q or q["status"]!="PENDING": await update.message.reply_text("No pending quote."); return
        await c.execute("UPDATE quotations SET status='ACCEPTED' WHERE id=$1",q["id"])
        await c.execute("UPDATE orders SET status='PAYMENT_PENDING' WHERE id=$1",oid)
    finally: await c.close()
    await update.message.reply_text("Quote accepted. Admin will issue the payment QR.")

async def quotenegotiate(update:Update,context:ContextTypes.DEFAULT_TYPE):
    if len(context.args)<2: await update.message.reply_text("Use /quotenegotiate ORDER_ID AMOUNT"); return
    try: oid=int(context.args[0]); amount=float(context.args[1])
    except ValueError: await update.message.reply_text("Invalid amount."); return
    c=await asyncpg.connect(DB)
    try:
        owner=await c.fetchval("SELECT u.telegram_id FROM orders o JOIN users u ON u.id=o.user_id WHERE o.id=$1",oid)
        if owner!=update.effective_user.id: await update.message.reply_text("Not your order."); return
        qid=await c.fetchval("SELECT id FROM quotations WHERE order_id=$1 ORDER BY version DESC LIMIT 1",oid)
        if not qid: await update.message.reply_text("No quote found."); return
        await c.execute("INSERT INTO order_negotiations(order_id,quotation_id,sender_id,proposed_total,message) VALUES($1,$2,$3,$4,'Customer counteroffer')",oid,qid,update.effective_user.id,amount)
    finally: await c.close()
    await update.message.reply_text("Counteroffer sent.")
    if OWNER: await context.bot.send_message(OWNER,"Counteroffer for order "+str(oid)+": ₹"+str(amount))

async def reject(update:Update,context:ContextTypes.DEFAULT_TYPE):
    if not await _admin(update): return
    if not context.args: await update.message.reply_text("Use /reject ORDER_ID [reason]"); return
    try: oid=int(context.args[0])
    except ValueError: return
    reason=" ".join(context.args[1:]) or "No reason supplied"
    c=await asyncpg.connect(DB)
    try:
        row=await c.fetchrow("UPDATE orders SET status='REJECTED',rejection_reason=$2 WHERE id=$1 RETURNING order_code,user_id",oid,reason)
        if row: uid=await c.fetchval("SELECT telegram_id FROM users WHERE id=$1",row["user_id"])
    finally: await c.close()
    if not row: await update.message.reply_text("Order not found."); return
    await context.bot.send_message(uid,"Order "+row["order_code"]+" was rejected: "+reason)
    await update.message.reply_text("Customer notified.")

async def proofs(update:Update,context:ContextTypes.DEFAULT_TYPE):
    if not await _admin(update): return
    c=await asyncpg.connect(DB)
    try: rows=await c.fetch("SELECT pp.id,pp.utr,p.order_id,p.kind,p.amount FROM payment_proofs pp JOIN payments p ON p.id=pp.payment_id WHERE pp.status='SUBMITTED' ORDER BY pp.id")
    finally: await c.close()
    await update.message.reply_text("\n".join("Proof "+str(x["id"])+" | Order "+str(x["order_id"])+" | "+x["kind"]+" ₹"+str(x["amount"])+" | UTR "+str(x["utr"] or "-") for x in rows) or "No pending proofs.")

async def verifyproof(update:Update,context:ContextTypes.DEFAULT_TYPE):
    if not await _admin(update): return
    if len(context.args)<2: await update.message.reply_text("Use /verifyproof PROOF_ID yes|no"); return
    try: pid=int(context.args[0])
    except ValueError: return
    approved=context.args[1].lower() in {"yes","y","approve"}
    c=await asyncpg.connect(DB)
    try:
        async with c.transaction():
            p=await c.fetchrow("SELECT pp.*,pay.id payment_id,pay.order_id FROM payment_proofs pp JOIN payments pay ON pay.id=pp.payment_id WHERE pp.id=$1 FOR UPDATE OF pp,pay",pid)
            if not p or p["status"]!="SUBMITTED": await update.message.reply_text("Pending proof not found."); return
            await c.execute("UPDATE payment_proofs SET status=$1,review_note='Telegram admin review' WHERE id=$2", "VERIFIED" if approved else "REJECTED",pid)
            if approved:
                await c.execute("UPDATE payments SET status='VERIFIED',verified_by=$2,verified_at=now() WHERE id=$1",p["payment_id"],OWNER)
                remaining=await c.fetchval("SELECT count(*) FROM payments WHERE order_id=$1 AND required=TRUE AND status<>'VERIFIED'",p["order_id"])
                if remaining==0: await c.execute("UPDATE orders SET status='PAID' WHERE id=$1",p["order_id"])
    finally: await c.close()
    await update.message.reply_text("Proof "+("verified." if approved else "rejected."))

async def track(update:Update,context:ContextTypes.DEFAULT_TYPE):
    if not await _admin(update): return
    if len(context.args)<2: await update.message.reply_text("Use /track ORDER_ID HTTPS_URL"); return
    try: oid=int(context.args[0])
    except ValueError: return
    url=context.args[1]
    if not url.startswith("https://"): await update.message.reply_text("Use HTTPS tracking link."); return
    c=await asyncpg.connect(DB)
    try:
        async with c.transaction():
            o=await c.fetchrow("SELECT o.*,u.telegram_id FROM orders o JOIN users u ON u.id=o.user_id WHERE o.id=$1 FOR UPDATE",oid)
            if not o: await update.message.reply_text("Order not found."); return
            unpaid=await c.fetchval("SELECT count(*) FROM payments WHERE order_id=$1 AND required=TRUE AND status<>'VERIFIED'",oid)
            if unpaid: await update.message.reply_text("Required payments are not verified."); return
            await c.execute("UPDATE orders SET tracking_url=$2,tracking_shared_at=now(),auto_complete_due_at=now()+interval '60 minutes',status='IN_PROGRESS' WHERE id=$1",oid,url)
            await c.execute("INSERT INTO delivery_reminders(order_id,reminder_type,scheduled_at) VALUES($1,'45_MIN',now()+interval '45 minutes') ON CONFLICT(order_id,reminder_type) DO UPDATE SET scheduled_at=EXCLUDED.scheduled_at,sent_at=NULL",oid)
    finally: await c.close()
    await context.bot.send_message(o["telegram_id"],"Tracking link: "+url)
    await update.message.reply_text("Tracking sent. 45/60-minute workflow scheduled.")
