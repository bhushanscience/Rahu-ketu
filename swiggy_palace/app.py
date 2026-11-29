import os
import asyncpg
import asyncio
from workflows import router as workflows_router
from admin_api import router as admin_router
from db import SCHEMA, init_database
from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field
import logging

log = logging.getLogger('doremoon-swiggy')

DATABASE_URL = os.environ["DATABASE_URL"]
ADMIN_API_TOKEN = os.environ.get("ADMIN_API_TOKEN", "")
app = FastAPI(title="Doremoon Swiggy API", version="0.2.0")
pool = None

async def delivery_scheduler():
    while True:
        try:
            async with pool.acquire() as c:
                # Reminders are queued only once and can be delivered by the Telegram worker.
                await c.execute("""INSERT INTO notifications(user_id,order_id,message)
                    SELECT o.user_id,o.id,'Delivery reminder: please confirm Delivered or report a Problem.'
                    FROM orders o JOIN delivery_reminders d ON d.order_id=o.id
                    WHERE d.reminder_type='45_MIN' AND d.sent_at IS NULL AND d.scheduled_at<=now()
                    AND o.status='IN_PROGRESS' AND NOT EXISTS(SELECT 1 FROM support_tickets t WHERE t.user_id=o.user_id AND t.status='OPEN')
                    ON CONFLICT DO NOTHING""")
                await c.execute("UPDATE delivery_reminders SET sent_at=now() WHERE reminder_type='45_MIN' AND sent_at IS NULL AND scheduled_at<=now()")
                await c.execute("""UPDATE orders o SET status='AUTO_COMPLETED',completion_type='AUTO_COMPLETED',completed_at=now(),auto_complete_due_at=NULL,updated_at=now()
                    WHERE o.status='IN_PROGRESS' AND o.auto_complete_due_at<=now() AND o.dispute_open=FALSE
                    AND NOT EXISTS(SELECT 1 FROM support_tickets t WHERE t.user_id=o.user_id AND t.status='OPEN')""")
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            raise
        except Exception:
            import logging; logging.exception('Delivery scheduler failure')
            await asyncio.sleep(30)

class StatusChange(BaseModel):
    status: str = Field(min_length=2, max_length=40)

@app.on_event("startup")
async def startup():
    global pool
    await init_database()
    pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5, server_settings={"search_path": SCHEMA})
    app.state.pool = pool
    app.state.delivery_task = asyncio.create_task(delivery_scheduler())
    app.state.telegram_app = None
    if os.environ.get("TELEGRAM_BOT_TOKEN"):
        from bot import start_embedded_bot
        app.state.telegram_app = await start_embedded_bot()
    else:
        log.warning("TELEGRAM_BOT_TOKEN is not configured; dashboard is running without Telegram polling")

@app.on_event("shutdown")
async def shutdown():
    if getattr(app.state, 'delivery_task', None):
        app.state.delivery_task.cancel()
    if getattr(app.state, "telegram_app", None):
        from bot import stop_embedded_bot
        await stop_embedded_bot(app.state.telegram_app)
    if pool:
        await pool.close()

def require_admin(token: str | None):
    if not ADMIN_API_TOKEN or token != ADMIN_API_TOKEN:
        raise HTTPException(status_code=401, detail="Admin authentication required")

app.include_router(workflows_router)
app.include_router(admin_router)

@app.get("/health")
async def health():
    async with pool.acquire() as c:
        await c.fetchval("SELECT 1")
    return {"ok": True, "service": "swiggy-palace"}

@app.get("/api/dashboard")
async def dashboard(x_admin_token: str | None = Header(default=None)):
    require_admin(x_admin_token)
    async with pool.acquire() as c:
        row = await c.fetchrow("""SELECT count(*) FILTER(WHERE created_at::date=now()::date) AS today_orders,
          count(*) FILTER(WHERE status NOT IN ('DELIVERED','AUTO_COMPLETED','CANCELLED','REJECTED')) AS active_orders,
          count(*) FILTER(WHERE status IN ('DELIVERED','AUTO_COMPLETED')) AS completed_orders FROM orders""")
        pending = await c.fetchval("SELECT count(*) FROM payments WHERE status='PENDING'")
    return {**dict(row), "pending_payments": pending}

@app.get("/api/orders")
async def orders(x_admin_token: str | None = Header(default=None)):
    require_admin(x_admin_token)
    async with pool.acquire() as c:
        rows = await c.fetch("""SELECT o.id,o.order_code,u.full_name,o.status,o.quantity,o.cart_url,o.address_url,o.tracking_url,o.created_at
          FROM orders o JOIN users u ON u.id=o.user_id ORDER BY o.created_at DESC LIMIT 100""")
    return [dict(r) for r in rows]

@app.post("/api/orders/{order_id}/status")
async def update_order_status(order_id: int, body: StatusChange, x_admin_token: str | None = Header(default=None)):
    require_admin(x_admin_token)
    allowed = {"ACCEPTED","REJECTED","AWAITING_DETAILS","QUOTED","PAYMENT_PENDING","PAID","IN_PROGRESS","DELIVERED","CANCELLED"}
    if body.status not in allowed:
        raise HTTPException(400, "Unsupported status")
    async with pool.acquire() as c:
        result = await c.execute("UPDATE orders SET status=$1,updated_at=now() WHERE id=$2", body.status, order_id)
    if result.endswith("0"):
        raise HTTPException(404, "Order not found")
    return {"ok": True}

@app.get("/api/offers")
async def get_offers(x_admin_token: str | None = Header(default=None)):
    require_admin(x_admin_token)
    async with pool.acquire() as c:
        rows = await c.fetch("SELECT id,title,description,published,starts_at,ends_at FROM offers ORDER BY id DESC")
    return [dict(r) for r in rows]

@app.get("/", response_class=HTMLResponse)
async def home():
    return "<!doctype html>\n<html lang=\"en\"><head><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width,initial-scale=1\"><title>Doremoon Swiggy Admin</title>\n<style>\n:root{color-scheme:dark;font-family:Inter,system-ui,sans-serif;background:#0d1117;color:#f4f6f8}\n*{box-sizing:border-box}body{margin:0;padding:22px 16px 100px;max-width:1100px;margin-inline:auto}\nheader{display:flex;justify-content:space-between;align-items:center;gap:12px}h1{font-size:22px;margin:4px 0}small,.muted{color:#9ba7b4}\ninput,button,select{font:inherit;border-radius:12px;border:1px solid #35404d;padding:11px;background:#161d27;color:#fff}\nbutton{cursor:pointer;background:#ef6b35;border:0;font-weight:650}.panel{background:#151c26;border:1px solid #293341;border-radius:16px;padding:16px;margin:14px 0}\n.grid{display:grid;grid-template-columns:repeat(3,1fr);gap:10px}.stat{font-size:24px;font-weight:750}.order{padding:12px 0;border-bottom:1px solid #2a3542}.order:last-child{border:0}\nnav{position:fixed;bottom:0;left:0;right:0;display:flex;justify-content:space-around;gap:4px;padding:10px max(8px,env(safe-area-inset-right)) calc(10px + env(safe-area-inset-bottom)) max(8px,env(safe-area-inset-left));background:#111923;border-top:1px solid #303b49;z-index:9}\nnav button{flex:1;background:#202b39;font-size:12px;padding:12px 4px}nav button.active{background:#ef6b35}\nsection{display:none}section.active{display:block}\n@media(max-width:540px){.grid{grid-template-columns:1fr 1fr}body{padding-top:14px}}\n</style></head><body>\n<header><div><h1>Doremoon Swiggy</h1><small>Order operations dashboard</small></div><button onclick=\"connect()\">Connect</button></header>\n<section id=\"home\" class=\"active\"><div class=\"panel\"><div class=\"muted\">Live overview</div><div class=\"grid\"><div><div class=\"stat\" id=\"today\">—</div><small>Today's orders</small></div><div><div class=\"stat\" id=\"active\">—</div><small>Active orders</small></div><div><div class=\"stat\" id=\"pending\">—</div><small>Pending payments</small></div></div></div></section>\n<section id=\"orders\"><div class=\"panel\"><h2>Orders</h2><div id=\"order-list\" class=\"muted\">Connect to load orders.</div></div></section>\n<section id=\"chat\"><div class=\"panel\"><h2>Live Chat</h2><p class=\"muted\">Real-time chat is not enabled in this first dashboard foundation.</p></div></section>\n<section id=\"offers\"><div class=\"panel\"><h2>Offers</h2><div id=\"offer-list\" class=\"muted\">Connect to load offers.</div></div></section>\n<section id=\"profile\"><div class=\"panel\"><h2>Admin access</h2><p class=\"muted\">Use the private ADMIN_API_TOKEN configured in hosting secrets. Do not share it.</p><button onclick=\"disconnect()\">Disconnect</button></div></section>\n<nav><button class=\"active\" onclick=\"tab('home',this)\">Home</button><button onclick=\"tab('orders',this)\">Orders</button><button onclick=\"tab('chat',this)\">Chat</button><button onclick=\"tab('offers',this)\">Offers</button><button onclick=\"tab('profile',this)\">Profile</button></nav>\n<script>\nlet token=sessionStorage.getItem('sp_admin_token')||'';\nfunction tab(id,el){document.querySelectorAll('section').forEach(s=>s.classList.remove('active'));document.getElementById(id).classList.add('active');document.querySelectorAll('nav button').forEach(b=>b.classList.remove('active'));el.classList.add('active')}\nfunction disconnect(){token='';sessionStorage.removeItem('sp_admin_token');document.getElementById('order-list').textContent='Disconnected.'}\nasync function api(path){const r=await fetch(path,{headers:{'X-Admin-Token':token}});if(!r.ok)throw Error((await r.json()).detail||'Request failed');return r.json()}\nasync function connect(){if(!token)token=prompt('Enter admin API token:')||'';if(!token)return;sessionStorage.setItem('sp_admin_token',token);try{const d=await api('/api/dashboard');document.getElementById('today').textContent=d.today_orders;document.getElementById('active').textContent=d.active_orders;document.getElementById('pending').textContent=d.pending_payments;const os=await api('/api/orders');document.getElementById('order-list').innerHTML=os.map(o=>'<div class=\"order\"><b>'+o.order_code+' | '+o.full_name+'</b><div class=\"muted\">'+o.status+' · Qty '+o.quantity+'</div></div>').join('')||'No orders yet';const offers=await api('/api/offers');document.getElementById('offer-list').innerHTML=offers.map(o=>'<div class=\"order\"><b>'+o.title+'</b><div class=\"muted\">'+o.description+'</div></div>').join('')||'No offers';}catch(e){alert(e.message);disconnect()}}\n</script></body></html>"
