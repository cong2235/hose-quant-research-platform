"""Refresh dinh ky lich su kien doanh nghiep (GDKHQ) cho tat ca ma. Chay hang ngay
qua scheduler.py (Phase 4) - o Phase 3 co the goi truc tiep 1 lan de co du lieu
train ban dau."""

import logging
import time

import psycopg
from vnai.beam.quota import RateLimitExceeded

from features.corporate_actions import fetch_events, upsert_corporate_actions

log = logging.getLogger(__name__)

_MIN_INTERVAL_SEC = 3.5  # giong nhip cua vnstock_source.py - cung 1 quota Guest 20 req/phut


def _call_with_rate_limit_retry(fn):
    # trung lap nho voi ingestion/sources/vnstock_source.py::_call_with_rate_limit_retry -
    # co y khong dung chung module de scheduler khong phai phu thuoc package ingestion.
    while True:
        try:
            return fn()
        except RateLimitExceeded as e:
            wait = (e.retry_after or 15) + 1
            log.warning("rate limit vnstock khi fetch corporate actions, cho %.0fs", wait)
            time.sleep(wait)


def run(dsn: str, symbols: list[str]) -> None:
    last_call = 0.0
    with psycopg.connect(dsn) as conn:
        for symbol in symbols:
            wait = _MIN_INTERVAL_SEC - (time.monotonic() - last_call)
            if wait > 0:
                time.sleep(wait)
            last_call = time.monotonic()

            try:
                events = _call_with_rate_limit_retry(lambda s=symbol: fetch_events(s))
            except Exception:
                log.exception("khong fetch duoc corporate actions cho %s, bo qua", symbol)
                continue

            n = upsert_corporate_actions(conn, symbol, events)
            log.info("corporate actions %s: %d su kien", symbol, n)


if __name__ == "__main__":
    import os

    from dotenv import load_dotenv

    load_dotenv()
    logging.basicConfig(level=logging.INFO)

    import sys

    sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "ingestion"))
    from sources.vnstock_source import load_sectors_config

    cfg = load_sectors_config(os.path.join(os.path.dirname(__file__), "..", "..", "ingestion", "config", "sectors.yaml"))
    all_symbols = [t for sector in cfg["sectors"].values() for t in sector["tickers"]]
    run(os.environ["DATABASE_URL"], all_symbols)
