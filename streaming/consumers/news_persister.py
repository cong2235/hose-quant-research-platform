"""Consumer group: news.raw -> bang `news` + `news_tickers` (idempotent qua url UNIQUE)."""

import asyncio
import logging
import os
from datetime import datetime

from psycopg_pool import ConnectionPool

from streaming.redis_streams import CG_NEWS_PERSISTER, STREAM_NEWS_RAW, consume_group, make_redis_client

log = logging.getLogger(__name__)


async def run(redis_url: str, dsn: str, consumer_name: str = "news-persister-1") -> None:
    r = make_redis_client(redis_url)
    pool = ConnectionPool(dsn, min_size=1, max_size=5, kwargs={"autocommit": True})

    async for message_id, fields in consume_group(r, STREAM_NEWS_RAW, CG_NEWS_PERSISTER, consumer_name):
        try:
            tickers = [t for t in fields.get("tickers", "").split(",") if t]

            def _write():
                with pool.connection() as conn, conn.cursor() as cur:
                    cur.execute(
                        """INSERT INTO news (url, source, title, body, published_at, sentiment_score)
                           VALUES (%s, %s, %s, %s, %s, %s)
                           ON CONFLICT (url) DO NOTHING
                           RETURNING id""",
                        (
                            fields["url"],
                            fields["source"],
                            fields["title"],
                            fields.get("body"),
                            datetime.fromisoformat(fields["published_at"]),
                            float(fields["sentiment_score"]) if fields.get("sentiment_score") else None,
                        ),
                    )
                    row = cur.fetchone()
                    if row is None:
                        cur.execute("SELECT id FROM news WHERE url = %s", (fields["url"],))
                        row = cur.fetchone()
                    news_id = row[0]
                    for symbol in tickers:
                        cur.execute(
                            """INSERT INTO news_tickers (news_id, symbol)
                               SELECT %s, %s WHERE EXISTS (SELECT 1 FROM symbols WHERE symbol = %s)
                               ON CONFLICT DO NOTHING""",
                            (news_id, symbol, symbol),
                        )

            await asyncio.to_thread(_write)
            await r.xack(STREAM_NEWS_RAW, CG_NEWS_PERSISTER, message_id)
        except Exception:
            log.exception("loi ghi news %s, khong ack, se retry", message_id)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(run(os.environ["REDIS_URL"], os.environ["DATABASE_URL"]))
