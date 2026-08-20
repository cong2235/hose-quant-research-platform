"""F2 (Phase F, roadmap D-F): gui canh bao qua Telegram bot - kenh da chon cung nguoi
dung (setup nhanh nhat, khong can domain/SMTP). Dung chung cho ca 4 dieu kien canh bao:
circuit breaker trip, retrain that bai, mat ket noi DNSE keo dai, lech hieu suat live
vs backtest (xem _job_check_alerts). KHONG raise loi ra ngoai - gui canh bao that bai
khong duoc lam crash job dang chay (vd retrain that bai + gui Telegram cung that bai
se an mat log goc)."""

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
