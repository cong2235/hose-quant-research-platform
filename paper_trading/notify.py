"""F2: gui canh bao Telegram - ban sao ton gian cua scheduler/notify.py, dung rieng
o day vi paper-trading-engine chay tren image/container doc lap (paper-trading.Dockerfile
khong copy thu muc scheduler/), khong the import chung module giua 2 service."""

import logging
import os

import httpx

log = logging.getLogger(__name__)

_API_URL = "https://api.telegram.org/bot{token}/sendMessage"


async def send_alert(message: str) -> None:
    token = os.environ.get("TELEGRAM_BOT_TOKEN")
    chat_id = os.environ.get("TELEGRAM_CHAT_ID")
    if not token or not chat_id:
        log.warning("chua cau hinh TELEGRAM_BOT_TOKEN/TELEGRAM_CHAT_ID, bo qua gui canh bao: %s", message)
        return
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(_API_URL.format(token=token), json={"chat_id": chat_id, "text": message})
            resp.raise_for_status()
    except Exception:
        log.exception("gui canh bao Telegram that bai (noi dung: %s)", message)
