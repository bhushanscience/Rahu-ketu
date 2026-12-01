import logging

from fastapi import FastAPI
from fastapi.responses import PlainTextResponse

logging.basicConfig(level=logging.INFO)

app = FastAPI(title="Swiggy Palace Health")


@app.get("/", response_class=PlainTextResponse)
async def root():
    return "Swiggy Palace health service is alive!"


@app.get("/health", response_class=PlainTextResponse)
async def health():
    return "OK"
