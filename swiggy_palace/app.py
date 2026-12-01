import logging
import os
import threading
from fastapi import FastAPI
from fastapi.responses import PlainTextResponse

logging.basicConfig(level=logging.INFO)
app = FastAPI(title="Swiggy Palace Bot Health")
_bot_thread = None
RUN_TELEGRAM_BOT = os.getenv("RUN_TELEGRAM_BOT", "false").strip().lower() in {"1", "true", "yes", "on"}

@app.on_event("startup")
async def startup():
    global _bot_thread
    if not RUN_TELEGRAM_BOT:
        logging.info("Telegram polling disabled for dashboard service (RUN_TELEGRAM_BOT=false).")
        return
    from swiggy_palace_bot import main as run_telegram_bot
    _bot_thread = threading.Thread(target=run_telegram_bot, kwargs={"serve_health": False}, name="telegram-bot", daemon=True)
    _bot_thread.start()

@app.get("/", response_class=PlainTextResponse)
async def root():
    return "Swiggy Palace Bot is alive!"

@app.get("/health", response_class=PlainTextResponse)
async def health():
    return "OK"
