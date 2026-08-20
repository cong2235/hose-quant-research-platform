import asyncio
import logging

import redis.asyncio as redis

from sources.base import BarEvent, DataSource, NewsEvent
from streaming.redis_streams import STREAM_NEWS_RAW, STREAM_PRICES_LIVE, STREAM_PRICES_RAW

log = logging.getLogger(__name__)


def _bar_to_fields(bar: BarEvent) -> dict:
    fields = {
        "symbol": bar.symbol,
        "ts": bar.ts.isoformat(),
        "open": bar.open,
        "high": bar.high,
        "low": bar.low,
        "close": bar.close,
        "volume": bar.volume,
        "interval": bar.interval,
    }
    # Thong ke vi cau truc chi co tu nguon tick that (vd DNSESource) - vang mat
    # (None) o cac nguon khac nhu ReplaySource, khong dua field rong vao Redis.
    for key in (
        "trade_count", "avg_trade_size", "intra_bar_volatility", "order_flow_imbalance",
        "quote_spread", "quote_imbalance",
    ):
        value = getattr(bar, key)
        if value is not None:
            fields[key] = value
    return fields


def _news_to_fields(n: NewsEvent) -> dict:
    return {
        "url": n.url,
        "source": n.source,
        "title": n.title,
        "body": n.body,
        "published_at": n.published_at.isoformat(),
        "tickers": ",".join(n.tickers),
    }


class Publisher:
    """Doc tu 1 DataSource (bat ke replay/vnstock/broker that) va ghi vao Redis Streams.
    Day la diem duy nhat trong toan bo pipeline phu thuoc vao interface DataSource,
    khong bao gio phu thuoc truc tiep vao 1 implementation cu the."""

    def __init__(self, source: DataSource, redis_url: str):
        self._source = source
        self._redis_url = redis_url
        self._redis: redis.Redis | None = None

    async def _get_redis(self) -> redis.Redis:
        if self._redis is None:
            self._redis = redis.from_url(self._redis_url, decode_responses=True)
        return self._redis

    async def run(self) -> None:
        await self._source.connect()
        r = await self._get_redis()

        async def _pump_bars():
            async for bar in self._source.stream_bars():
                await r.xadd(STREAM_PRICES_RAW, _bar_to_fields(bar))
                log.debug("published bar %s@%s", bar.symbol, bar.ts)

        async def _pump_news():
            async for news in self._source.stream_news():
                await r.xadd(STREAM_NEWS_RAW, _news_to_fields(news))
                log.debug("published news %s", news.url)

        async def _pump_live_bars():
            # maxlen: chi UI can vai giay/phut gan nhat, khong can giu lich su -
            # tranh stream phinh to vi tan suat rat cao (moi tick 1 message).
            async for bar in self._source.stream_live_bars():
                await r.xadd(STREAM_PRICES_LIVE, _bar_to_fields(bar), maxlen=500, approximate=True)

        await asyncio.gather(_pump_bars(), _pump_news(), _pump_live_bars())
