import os
import asyncpg
from workflows import router as workflows_router
from admin_api import router as admin_router
from db import SCHEMA, init_database
from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field
import logging
from pathlib import Path

log = logging.getLogger('doremoon-swiggy')

DATABASE_URL = os.environ["DATABASE_URL"]
ADMIN_API_TOKEN = os.environ.get("ADMIN_API_TOKEN", "")
app = FastAPI(title="Doremoon Swiggy API", version="0.2.0")
pool = None

class StatusChange(BaseModel):
    status: str = Field(min_length=2, max_length=40)

@app.on_event("startup")
async def startup():
    global pool
    await init_database()
    pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5, server_settings={"search_path": SCHEMA})
    app.state.pool = pool
    app.state.telegram_app = None
    run_bot = os.environ.get("RUN_TELEGRAM_BOT", "true").strip().lower() in {"1", "true", "yes", "on"}
    if run_bot and os.environ.get("TELEGRAM_BOT_TOKEN"):
        from bot import start_embedded_bot
        app.state.telegram_app = await start_embedded_bot()
    else:
        log.info("Dashboard started without Telegram polling; the dedicated worker owns getUpdates")

@app.on_event("shutdown")
async def shutdown():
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
    dashboard = Path(__file__).with_name("dashboard.html")
    return dashboard.read_text(encoding="utf-8")
