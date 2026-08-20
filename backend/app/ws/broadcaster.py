"""1 task nen duy nhat XREAD prices.raw, prices.live va predictions, fan-out cho
tat ca client dang ket noi qua asyncio.Queue rieng moi connection. Day khong phai
1 he pub/sub thu hai - chi la 1 reader duy nhat cua Redis Streams cho ca 3 stream."""

import asyncio
import json
import logging

import redis.asyncio as redis

from streaming.redis_streams import STREAM_PREDICTIONS, STREAM_PRICES_LIVE, STREAM_PRICES_RAW, make_redis_client

log = logging.getLogger(__name__)


class Broadcaster:
    def __init__(self, redis_url: str):
        self._redis_url = redis_url
        self._redis: redis.Redis | None = None
        self._subscribers: set[asyncio.Queue] = set()
        self._task: asyncio.Task | None = None

    def subscribe(self) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue(maxsize=1000)
        self._subscribers.add(q)
        return q

    def unsubscribe(self, q: asyncio.Queue) -> None:
        self._subscribers.discard(q)

    async def start(self) -> None:
        self._redis = make_redis_client(self._redis_url)
        self._task = asyncio.create_task(self._run())

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()

    async def _run(self) -> None:
        # bat dau tu bay gio, khong doc lai lich su - moi stream co con tro rieng
        cursors = {STREAM_PRICES_RAW: "$", STREAM_PRICES_LIVE: "$", STREAM_PREDICTIONS: "$"}
        msg_type_of = {STREAM_PRICES_RAW: "bar", STREAM_PRICES_LIVE: "bar_live", STREAM_PREDICTIONS: "prediction"}

        while True:
            try:
                resp = await self._redis.xread(cursors, block=5000, count=100)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("loi doc prices.raw/predictions, thu lai sau 2s")
                await asyncio.sleep(2)
                continue

            if not resp:
                continue
            for stream_name, messages in resp:
                for message_id, fields in messages:
                    cursors[stream_name] = message_id
                    payload = json.dumps({"type": msg_type_of[stream_name], "data": fields})
                    for q in list(self._subscribers):
                        if q.full():
                            continue
                        q.put_nowait(payload)
