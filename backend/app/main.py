import os
from contextlib import asynccontextmanager

import httpx
from anthropic import AsyncAnthropic
from dotenv import load_dotenv
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.api import backtest, chat, company, news, predictions, prices, sectors
from app.db.session import DbPool
from app.ws import stream as ws_stream
from app.ws.broadcaster import Broadcaster

load_dotenv()


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.db_pool = DbPool(os.environ["DATABASE_URL"])
    await app.state.db_pool.open()

    app.state.broadcaster = Broadcaster(os.environ["REDIS_URL"])
    await app.state.broadcaster.start()

    # TAM THOI goi thang Anthropic API (khong qua Bedrock) - tai khoan AWS chua
    # duoc cap entitlement Bedrock cho model Claude (loi 403 "not available for
    # this account", da mo case AWS Support). Khi AWS cap xong, doi lai
    # AsyncAnthropicBedrockMantle(aws_region=...) nhu cu.
    app.state.anthropic_client = AsyncAnthropic(api_key=os.environ.get("ANTHROPIC_API_KEY"))

    # Mode "trading" cua chat (xem chat.py) dung router API tuong thich OpenAI thay vi
    # Anthropic/Bedrock o tren - ca 2 deu chua dung duoc luc trien khai (xem ghi chu
    # model/training/sentiment_labeling.py). Client rieng, KHONG thay the anthropic_client.
    app.state.llm_router_client = httpx.AsyncClient(
        base_url=os.environ.get("LLM_ROUTER_BASE_URL", ""),
        headers={"Authorization": f"Bearer {os.environ.get('LLM_ROUTER_API_KEY', '')}"},
        timeout=60.0,
    )

    yield

    await app.state.llm_router_client.aclose()
    await app.state.broadcaster.stop()
    await app.state.db_pool.close()


app = FastAPI(title="Stock Realtime API", lifespan=lifespan)

origins = [o for o in os.environ.get("CORS_ORIGINS", "").split(",") if o]
app.add_middleware(
    CORSMiddleware,
    allow_origins=origins or ["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(prices.router, prefix="/api")
app.include_router(sectors.router, prefix="/api")
app.include_router(news.router, prefix="/api")
app.include_router(predictions.router, prefix="/api")
app.include_router(company.router, prefix="/api")
app.include_router(chat.router, prefix="/api")
app.include_router(backtest.router, prefix="/api")
app.include_router(ws_stream.router)


@app.get("/health")
async def health():
    return {"status": "ok"}
