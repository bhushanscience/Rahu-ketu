import asyncpg
from telegram import Update
from telegram.ext import ContextTypes

async def delivery_callback(update:Update,context:ContextTypes.DEFAULT_TYPE):
    q=update.callback_query
    await q.answer()
    try:
        _,choice,oid_text=q.data.split(":")
        oid=int(oid_text)
    except Exception:
        return
    result="DELIVERED" if choice=="delivered" else "PROBLEM"
    c=await asyncpg.connect(__import__("os").environ["DATABASE_URL"])
    try:
        async with c.transaction():
            row=await c.fetchrow("SELECT o.id,o.order_code,u.id user_id,u.telegram_id FROM orders o JOIN users u ON u.id=o.user_id WHERE o.id=$1 FOR UPDATE",oid)
            if not row or row["telegram_id"]!=q.from_user.id:
                await q.edit_message_text("This confirmation is not for your order.")
                return
            await c.execute("INSERT INTO delivery_confirmations(order_id,user_id,result) VALUES($1,$2,$3) ON CONFLICT(order_id) DO UPDATE SET result=EXCLUDED.result,created_at=now()",oid,row["user_id"],result)
            if result=="DELIVERED":
                await c.execute("UPDATE orders SET status='DELIVERED',customer_confirmed_delivery=TRUE,delivered_at=now(),auto_complete_due_at=NULL WHERE id=$1",oid)
            else:
                await c.execute("UPDATE orders SET status='DISPUTED',dispute_open=TRUE,auto_complete_due_at=NULL,paused_at=now() WHERE id=$1",oid)
                await c.execute("INSERT INTO support_tickets(user_id,order_id,subject) VALUES($1,$2,'Delivery issue') ON CONFLICT DO NOTHING",row["user_id"],oid)
    finally:
        await c.close()
    await q.edit_message_text("Your response for "+row["order_code"]+" is recorded: "+result+".")
    if __import__("os").environ.get("OWNER_TELEGRAM_ID"):
        await context.bot.send_message(int(__import__("os").environ["OWNER_TELEGRAM_ID"]), "Delivery response: "+row["order_code"]+" | "+result)
