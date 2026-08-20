"""Ten stream va consumer group dung chung toan he thong.
Moi service (ingestion, backend, model) import tu day thay vi hardcode string."""

from collections.abc import AsyncIterator

import redis.asyncio as redis
from redis import exceptions as redis_exceptions

STREAM_PRICES_RAW = "prices.raw"
STREAM_NEWS_RAW = "news.raw"
STREAM_PREDICTIONS = "predictions"
# Nen dang hinh thanh (chua dong) - CHI de UI hien thi lien tuc nhu san giao dich
# that, KHONG duoc bat/persister nao doc (chi Broadcaster) - xem publisher.py.
STREAM_PRICES_LIVE = "prices.live"


def features_stream(horizon: str) -> str:
    """vd: features.3d cho du doan 3-ngay"""
    return f"features.{horizon}"


CG_BAR_PERSISTER = "bar-persister-cg"
CG_NEWS_PERSISTER = "news-persister-cg"
CG_FEATURE_CONSUMER = "feature-cg"
CG_INFERENCE = "inference-cg"
CG_PAPER_TRADING = "paper-trading-cg"


def make_redis_client(url: str) -> redis.Redis:
    """socket_timeout=None la bat buoc cho blocking XREAD/XREADGROUP: mac dinh
    redis-py dat socket timeout ngan hon thoi gian BLOCK, khien client tu
    nem TimeoutError moi khi khong co message moi trong luc cho - lam crash
    consumer dang chay binh thuong (khong phai loi ket noi that)."""
    return redis.from_url(url, decode_responses=True, socket_timeout=None)


async def ensure_group(r: redis.Redis, stream: str, group: str) -> None:
    try:
        await r.xgroup_create(stream, group, id="0", mkstream=True)
    except redis_exceptions.ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise


async def consume_group(
    r: redis.Redis, stream: str, group: str, consumer: str, block_ms: int = 5000, count: int = 100
) -> AsyncIterator[tuple[str, dict]]:
    """Yield (message_id, fields) tu 1 consumer group, khong tu dong ACK -
    caller phai goi r.xack(stream, group, message_id) sau khi xu ly xong thanh cong.

    Doc id="0" (khong phai ">") o vong dau tien: neu service bi restart giua
    chung (crash, container recreate...), nhung message da giao cho DUNG TEN
    consumer nay o lan chay truoc nhung chua duoc ack se con "pending" mai mai
    va KHONG BAO GIO duoc XREADGROUP voi id=">" giao lai (">" chi tra ve message
    MOI). Phai chu dong doc lai/xu ly het backlog cua chinh minh truoc, roi moi
    chuyen sang cho message moi - neu khong, sau moi lan restart se co message
    bi "ket" vinh vien du khong co loi nao duoc log (rat kho nhan ra)."""
    import asyncio
    import logging

    log = logging.getLogger(__name__)

    await ensure_group(r, stream, group)

    # Phase 1: xu ly het pending cu cua chinh consumer nay (tu lan chay truoc, neu co)
    while True:
        try:
            resp = await r.xreadgroup(group, consumer, {stream: "0"}, count=count)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("mat ket noi Redis khi doc lai pending cu tren %s, thu lai sau 2s", stream)
            await asyncio.sleep(2)
            continue
        if not resp or not resp[0][1]:
            break
        for _stream_name, messages in resp:
            for message_id, fields in messages:
                yield message_id, fields

    # Phase 2: cho message moi nhu binh thuong
    while True:
        try:
            resp = await r.xreadgroup(group, consumer, {stream: ">"}, count=count, block=block_ms)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("mat ket noi Redis khi doc %s, thu lai sau 2s", stream)
            await asyncio.sleep(2)
            continue
        if not resp:
            continue
        for _stream_name, messages in resp:
            for message_id, fields in messages:
                yield message_id, fields
