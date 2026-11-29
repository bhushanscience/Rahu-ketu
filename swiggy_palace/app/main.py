import logging
import threading

from fastapi import FastAPI
from fastapi.responses import PlainTextResponse

logging.basicConfig(level=logging.INFO)
app = FastAPI(title="Swiggy Palace Bot Health")
_bot_thread = None


@app.on_event("startup")
async def startup():
    global _bot_thread
    from swiggy_palace_bot import main as run_telegram_bot

    _bot_thread = threading.Thread(
        target=run_telegram_bot,
        kwargs={"serve_health": False},
        name="telegram-bot",
        daemon=True,
    )
    _bot_thread.start()


@app.get("/", response_class=PlainTextResponse)
async def root():
    return "Swiggy Palace Bot is alive!"


@app.get("/health", response_class=PlainTextResponse)
async def health():
    return "OK"
