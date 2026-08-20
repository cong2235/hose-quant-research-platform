"""Consumer group: prices.raw -> bang `bars` (idempotent qua PK symbol+interval+ts).

Dung ConnectionPool (khong phai 1 connection song suot doi service) - neu Postgres
restart va service chi giu 1 connection duy nhat, moi query sau do se loi
"connection is closed" vinh vien; pool tu ket noi lai duoc."""

import asyncio
import logging
import os
from datetime import datetime

from psycopg_pool import ConnectionPool

from streaming.redis_streams import CG_BAR_PERSISTER, STREAM_PRICES_RAW, consume_group, make_redis_client

log = logging.getLogger(__name__)


async def run(redis_url: str, dsn: str, consumer_name: str = "bar-persister-1") -> None:
    r = make_redis_client(redis_url)
    pool = ConnectionPool(dsn, min_size=1, max_size=5, kwargs={"autocommit": True})

    async for message_id, fields in consume_group(r, STREAM_PRICES_RAW, CG_BAR_PERSISTER, consumer_name):
        try:

            def _write():
                # 4 cot vi cau truc chi co tu nguon tick that (vd DNSESource) - vang
                # mat trong message Redis (vd tu ReplaySource) thi ghi NULL, khong bia 0.
                def _opt(key):
                    v = fields.get(key)
                    return float(v) if v not in (None, "") else None

                with pool.connection() as conn:
                    conn.execute(
                        """INSERT INTO bars (symbol, ts, interval, open, high, low, close, volume,
                                              trade_count, avg_trade_size, intra_bar_volatility, order_flow_imbalance,
                                              quote_spread, quote_imbalance)
                           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                           ON CONFLICT (symbol, interval, ts) DO UPDATE SET
                               open = EXCLUDED.open, high = EXCLUDED.high,
                               low = EXCLUDED.low, close = EXCLUDED.close,
                               volume = EXCLUDED.volume,
                               trade_count = EXCLUDED.trade_count,
                               avg_trade_size = EXCLUDED.avg_trade_size,
                               intra_bar_volatility = EXCLUDED.intra_bar_volatility,
                               order_flow_imbalance = EXCLUDED.order_flow_imbalance,
                               quote_spread = EXCLUDED.quote_spread,
                               quote_imbalance = EXCLUDED.quote_imbalance""",
                        (
                            fields["symbol"],
                            datetime.fromisoformat(fields["ts"]),
                            fields["interval"],
                            float(fields["open"]),
                            float(fields["high"]),
                            float(fields["low"]),
                            float(fields["close"]),
                            int(fields["volume"]),
                            int(fields["trade_count"]) if fields.get("trade_count") not in (None, "") else None,
                            _opt("avg_trade_size"),
                            _opt("intra_bar_volatility"),
                            _opt("order_flow_imbalance"),
                            _opt("quote_spread"),
                            _opt("quote_imbalance"),
                        ),
                    )

            await asyncio.to_thread(_write)
            await r.xack(STREAM_PRICES_RAW, CG_BAR_PERSISTER, message_id)
        except Exception:
            log.exception("loi ghi bar %s, khong ack, se retry", message_id)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(run(os.environ["REDIS_URL"], os.environ["DATABASE_URL"]))
