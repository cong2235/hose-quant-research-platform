"""Nguon du lieu lich su/delayed qua thu vien vnstock (khong can tai khoan
o che do Guest, gioi han 20 request/phut - xem README vnstock).
Dung cho: (1) backfill lich su vao Postgres, (2) sau nay co the dung nhu
1 DataSource that neu can poll gia delay thay vi chi replay.

CANH BAO: vnstock chi cap phep dung cho ca nhan/nghien cuu, khong thuong mai
(xem giay phep cua du an). Khong khuyen nghi dung truc tiep cho giao dich that."""

import asyncio
import logging
import time
from collections.abc import AsyncIterator
from datetime import date, datetime, timedelta, timezone

import psycopg
import yaml
from vnai.beam.quota import RateLimitExceeded
from vnstock import Market, Trading, Vnstock
from vnstock.api.quote import Quote

from sources.base import BarEvent, DataSource, NewsEvent

log = logging.getLogger(__name__)

_MIN_INTERVAL_SEC = 7.0  # thuc te 1 lan goi equity()+ohlcv() ton ~2 request (khong
# phai 1 nhu tuong ban dau) - 3.5s (~17 "lan goi"/phut = ~34 request/phut) da vuot
# han Guest 20 request/phut, gay "Process terminated" giua chung khi backfill nhieu
# ma lien tuc (xem phat hien thuc te khi backfill 43 ma - moi 10 ma la dung).


def _call_with_rate_limit_retry(fn, *args, **kwargs):
    """vnstock tinh quota theo cua so truot nen ngay ca khi giu nhip <20 req/phut
    van co the bi RateLimitExceeded o Guest tier - cho theo retry_after roi thu lai
    thay vi bo qua ma CP (bo qua se lam mat du lieu backfill)."""
    while True:
        try:
            return fn(*args, **kwargs)
        except RateLimitExceeded as e:
            wait = (e.retry_after or 15) + 1
            log.warning("rate limit vnstock, cho %.0fs roi thu lai", wait)
            time.sleep(wait)


def load_sectors_config(path: str) -> dict:
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f)


def _load_exchange_map() -> dict[str, str]:
    """San giao dich THAT tung ma (HOSE/HNX/UPCOM) - can chinh xac cho feature bien do
    tran/san (moi san co bien do dao dong khac nhau: HOSE +-7%, HNX +-10%, UPCoM +-15%).
    Da xac nhan thuc te (thang 7/2026): 42/43 ma la HOSE, RIENG PVS la HNX - truoc day
    hard-code toan bo 'HOSE' se sai cho PVS."""
    try:
        stock = Vnstock().stock(symbol="VCB", source="VCI")
        df = _call_with_rate_limit_retry(stock.listing.symbols_by_exchange)
        return dict(zip(df["symbol"], df["exchange"]))
    except Exception:
        log.exception("khong lay duoc danh sach san giao dich, dung fallback HOSE cho tat ca")
        return {}


def backfill_history(
    dsn: str,
    sectors_config_path: str,
    start: str,
    end: str,
) -> None:
    """Chay 1 lan: dam bao symbols ton tai + tai OHLCV lich su daily vao bang `bars`."""
    cfg = load_sectors_config(sectors_config_path)
    market = Market()
    exchange_map = _load_exchange_map()
    last_call = 0.0

    with psycopg.connect(dsn) as conn:
        for sector_code, sector in cfg["sectors"].items():
            for symbol in sector["tickers"]:
                exchange = exchange_map.get(symbol, "HOSE")
                conn.execute(
                    """INSERT INTO symbols (symbol, name, sector, exchange)
                       VALUES (%s, %s, %s, %s)
                       ON CONFLICT (symbol) DO UPDATE SET sector = EXCLUDED.sector, exchange = EXCLUDED.exchange""",
                    (symbol, symbol, sector_code, exchange),
                )
                conn.commit()

                wait = _MIN_INTERVAL_SEC - (time.monotonic() - last_call)
                if wait > 0:
                    time.sleep(wait)
                last_call = time.monotonic()

                try:
                    df = _call_with_rate_limit_retry(
                        # count mac dinh cua vnstock la 100 - se am tham cat bot lich su
                        # neu khong tang len, bat ke start/end yeu cau rong hon.
                        lambda: market.equity(symbol=symbol).ohlcv(start=start, end=end, count=2000)
                    )
                except Exception:
                    log.exception("backfill that bai cho %s, bo qua", symbol)
                    continue

                rows = [
                    (
                        symbol,
                        row["time"],
                        "1d",
                        float(row["open"]),
                        float(row["high"]),
                        float(row["low"]),
                        float(row["close"]),
                        int(row["volume"]),
                    )
                    for _, row in df.iterrows()
                ]
                with conn.cursor() as cur:
                    cur.executemany(
                        """INSERT INTO bars (symbol, ts, interval, open, high, low, close, volume)
                           VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                           ON CONFLICT (symbol, interval, ts) DO UPDATE SET
                               open = EXCLUDED.open, high = EXCLUDED.high,
                               low = EXCLUDED.low, close = EXCLUDED.close,
                               volume = EXCLUDED.volume""",
                        rows,
                    )
                conn.commit()
                log.info("backfill %s: %d dong", symbol, len(rows))


def backfill_index(dsn: str, index_symbol: str, start: str, end: str) -> None:
    """Backfill rieng cho chi so (VNINDEX...) - dung Market().index() thay vi .equity(),
    can cho feature relative-strength-vs-VNINDEX o Phase 3."""
    market = Market()
    with psycopg.connect(dsn) as conn:
        conn.execute(
            """INSERT INTO symbols (symbol, name, sector, exchange)
               VALUES (%s, %s, 'index', 'HOSE')
               ON CONFLICT (symbol) DO NOTHING""",
            (index_symbol, index_symbol),
        )
        conn.commit()

        df = _call_with_rate_limit_retry(
            lambda: market.index(symbol=index_symbol).ohlcv(start=start, end=end, count=2000)
        )
        rows = [
            (
                index_symbol,
                row["time"],
                "1d",
                float(row["open"]),
                float(row["high"]),
                float(row["low"]),
                float(row["close"]),
                int(row["volume"]),
            )
            for _, row in df.iterrows()
        ]
        with conn.cursor() as cur:
            cur.executemany(
                """INSERT INTO bars (symbol, ts, interval, open, high, low, close, volume)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                   ON CONFLICT (symbol, interval, ts) DO UPDATE SET
                       open = EXCLUDED.open, high = EXCLUDED.high,
                       low = EXCLUDED.low, close = EXCLUDED.close,
                       volume = EXCLUDED.volume""",
                rows,
            )
        conn.commit()
        log.info("backfill index %s: %d dong", index_symbol, len(rows))


def _insert_bars(conn: psycopg.Connection, symbol: str, interval: str, df) -> int:
    # vnstock tra "time" cho nen phut (interval='1m') la GIO VN LOCAL (naive,
    # KHONG co tzinfo) - da xac nhan thuc te: dong cuoi 1 phien luon co time=14:45
    # (dung gio dong cua VN, khong phai UTC). BAT BUOC tz_localize/tz_convert truoc
    # khi ghi vao cot TIMESTAMPTZ, neu khong psycopg se hieu nham gia tri naive nay
    # la UTC (lech ~7 tieng so voi that, tung gay nen phut sai gio/sai ngay).
    ts_utc = df["time"].dt.tz_localize("Asia/Ho_Chi_Minh").dt.tz_convert("UTC")
    rows = [
        (
            symbol,
            ts,
            interval,
            float(row["open"]),
            float(row["high"]),
            float(row["low"]),
            float(row["close"]),
            int(row["volume"]),
        )
        for ts, (_, row) in zip(ts_utc, df.iterrows())
    ]
    with conn.cursor() as cur:
        cur.executemany(
            """INSERT INTO bars (symbol, ts, interval, open, high, low, close, volume)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
               ON CONFLICT (symbol, interval, ts) DO UPDATE SET
                   open = EXCLUDED.open, high = EXCLUDED.high,
                   low = EXCLUDED.low, close = EXCLUDED.close,
                   volume = EXCLUDED.volume""",
            rows,
        )
    conn.commit()
    return len(rows)


def backfill_intraday_history(
    dsn: str,
    sectors_config_path: str,
    days: int = 90,
    index_symbol: str = "VNINDEX",
) -> None:
    """Chay 1 lan: tai nen phut (1m) cho toan bo ma trong sectors.yaml + chi so.
    vnstock (Quote(symbol, source='VCI').history(interval='1m')) da xac nhan thuc te
    chi giu ~168 phien gan nhat cho nen phut (khong sau nhu nen ngay) - `days` chi la
    gioi han tren, thuc te tra ve co the it hon neu vnstock khong con giu du lieu.
    Dung API `Quote` truc tiep (khong phai Vnstock().stock().quote nhu backfill_history())
    vi wrapper Vnstock().stock() da bi danh dau deprecated va khi gap rate limit se
    hard-exit ca process (khong nem duoc exception de retry) - da xac nhan thuc te."""
    cfg = load_sectors_config(sectors_config_path)
    end = date.today().isoformat()
    start = (date.today() - timedelta(days=days)).isoformat()
    last_call = 0.0

    with psycopg.connect(dsn) as conn:
        symbols = [t for sector in cfg["sectors"].values() for t in sector["tickers"]]
        for symbol in [*symbols, index_symbol]:
            wait = _MIN_INTERVAL_SEC - (time.monotonic() - last_call)
            if wait > 0:
                time.sleep(wait)
            last_call = time.monotonic()

            try:
                df = _call_with_rate_limit_retry(
                    lambda s=symbol: Quote(symbol=s, source="VCI").history(start=start, end=end, interval="1m")
                )
            except Exception:
                log.exception("backfill intraday that bai cho %s, bo qua (co the vnstock khong ho tro nen phut cho ma nay)", symbol)
                continue

            if df is None or df.empty:
                log.warning("backfill intraday: %s khong co du lieu nen phut", symbol)
                continue

            n = _insert_bars(conn, symbol, "1m", df)
            log.info("backfill intraday %s: %d dong", symbol, n)


def poll_foreign_flow(dsn: str, symbols: list[str]) -> int:
    """Phase F1: snapshot khoi ngoai HIEN TAI (price_board) cho toan bo symbols trong 1
    lan goi (khong can rate-limit tung ma nhu OHLCV, day la 1 request duy nhat) - ghi
    de (upsert) vao foreign_flow theo (symbol, ngay VN hom nay). Goi 1 lan/ngay (xem
    scheduler.py::_job_foreign_flow) - goi nhieu lan/ngay se chi ghi de cung 1 dong
    (khong tich luy sai), vi PRIMARY KEY la (symbol, trading_date)."""
    from datetime import datetime as _dt
    from zoneinfo import ZoneInfo

    trading = Trading(source="VCI", symbol=symbols[0])
    df = _call_with_rate_limit_retry(trading.price_board, symbols)
    df.columns = ["_".join(c) for c in df.columns]
    today = _dt.now(ZoneInfo("Asia/Ho_Chi_Minh")).date()

    rows = []
    for _, row in df.iterrows():
        symbol = row.get("listing_symbol")
        buy_value = row.get("match_foreign_buy_value")
        sell_value = row.get("match_foreign_sell_value")
        if symbol is None or buy_value is None or sell_value is None:
            continue
        rows.append(
            (
                symbol, today, float(buy_value) - float(sell_value),
                row.get("match_current_room"), row.get("match_total_room"),
            )
        )

    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.executemany(
                """INSERT INTO foreign_flow (symbol, trading_date, fr_net_value, fr_current_room, fr_total_room)
                   VALUES (%s, %s, %s, %s, %s)
                   ON CONFLICT (symbol, trading_date) DO UPDATE SET
                       fr_net_value = EXCLUDED.fr_net_value,
                       fr_current_room = EXCLUDED.fr_current_room,
                       fr_total_room = EXCLUDED.fr_total_room,
                       fetched_at = now()""",
                rows,
            )
        conn.commit()
    return len(rows)


def poll_daily_bars(dsn: str, redis_url: str, symbols: list[str], index_symbol: str = "VNINDEX") -> int:
    """Lay OHLCV ngay HOM NAY that qua vnstock cho toan bo symbols + chi so, ghi vao
    Postgres (bars, giong backfill_history) VA publish len Redis (prices.raw) de
    feature-consumer/inference-service nhan duoc ngay - THAY THE cho ReplaySource
    (du lieu phat lai, xem docker-compose.prod.yml::ingestion "Phase 6 chua lam") vi
    day gio da co nguon that. Goi 1 lan/ngay (xem scheduler.py::_job_daily_bars) -
    goi nhieu lan/ngay chi ghi de cung dong (upsert theo symbol+interval+ts), khong
    tich luy sai. Rate-limit giong backfill_history (Guest tier vnstock)."""
    import redis as redis_sync

    from streaming.redis_streams import STREAM_PRICES_RAW

    today = date.today().isoformat()
    market = Market()
    r = redis_sync.Redis.from_url(redis_url, decode_responses=True)
    last_call = 0.0
    published = 0

    try:
        with psycopg.connect(dsn) as conn:
            for symbol in [*symbols, index_symbol]:
                wait = _MIN_INTERVAL_SEC - (time.monotonic() - last_call)
                if wait > 0:
                    time.sleep(wait)
                last_call = time.monotonic()

                is_index = symbol == index_symbol
                try:
                    df = _call_with_rate_limit_retry(
                        lambda s=symbol, idx=is_index: (
                            market.index(symbol=s) if idx else market.equity(symbol=s)
                        ).ohlcv(start=today, end=today)
                    )
                except Exception:
                    log.exception("poll daily bar that bai cho %s, bo qua", symbol)
                    continue
                if df is None or df.empty:
                    # binh thuong neu goi truoc khi du lieu EOD duoc cong bo xong -
                    # lan chay ngay hom sau se tu dien lai (upsert theo ts).
                    continue

                # QUAN TRONG: nen NGAY (khac nen phut) - vnstock tra "time" voi gio co
                # dinh 07:00 (KHONG phai gio VN local nhu nen phut, da xac nhan thuc
                # te qua raw response). backfill_history() (dung nguon that cho lich
                # su) ghi thang gia tri nay vao TIMESTAMPTZ MA KHONG tz_localize -
                # Postgres/psycopg hieu naive datetime la UTC truc tiep, cho ra dung
                # quy uoc "07:00 UTC" da co san trong toan bo bars lich su. Neu dung
                # _insert_bars() (tz_localize Asia/Ho_Chi_Minh nhu nen phut) se lech
                # 7 tieng ve "00:00 UTC", tao dong TRUNG NGAY nhung KHAC ts voi lich
                # su - da xac nhan that qua 1 lan chay thu, PHAI giu dung insert rieng
                # o day thay vi goi _insert_bars() de khop voi quy uoc cu.
                last = df.iloc[-1]
                ts_utc = last["time"].to_pydatetime().replace(tzinfo=timezone.utc)
                with conn.cursor() as cur:
                    cur.execute(
                        """INSERT INTO bars (symbol, ts, interval, open, high, low, close, volume)
                           VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                           ON CONFLICT (symbol, interval, ts) DO UPDATE SET
                               open = EXCLUDED.open, high = EXCLUDED.high,
                               low = EXCLUDED.low, close = EXCLUDED.close,
                               volume = EXCLUDED.volume""",
                        (symbol, ts_utc, "1d", float(last["open"]), float(last["high"]),
                         float(last["low"]), float(last["close"]), int(last["volume"])),
                    )
                conn.commit()
                r.xadd(
                    STREAM_PRICES_RAW,
                    {
                        "symbol": symbol,
                        "ts": ts_utc.isoformat(),
                        "open": float(last["open"]),
                        "high": float(last["high"]),
                        "low": float(last["low"]),
                        "close": float(last["close"]),
                        "volume": int(last["volume"]),
                        "interval": "1d",
                    },
                )
                published += 1
    finally:
        r.close()

    return published


class VnstockSource(DataSource):
    """DataSource wrapper quanh vnstock cho truong hop can poll gia 'hien tai'
    (delayed) thay vi phat lai lich su. Chua dung o Phase 1 (dung ReplaySource),
    de san cho truong hop can 1 nguon 'gan-realtime' mien phi truoc khi co broker."""

    def __init__(self, symbols: list[str], poll_interval_sec: float = 10.0):
        self._symbols = symbols
        self._poll_interval = poll_interval_sec
        self._market: Market | None = None

    async def connect(self) -> None:
        self._market = Market()

    async def stream_bars(self) -> AsyncIterator[BarEvent]:
        assert self._market is not None, "goi connect() truoc"
        while True:
            for symbol in self._symbols:
                try:
                    df = self._market.equity(symbol=symbol).ohlcv(start=_today(), end=_today())
                except Exception:
                    log.exception("khong lay duoc gia %s", symbol)
                    continue
                if df.empty:
                    continue
                last = df.iloc[-1]
                yield BarEvent(
                    symbol=symbol,
                    ts=datetime.fromisoformat(str(last["time"])),
                    open=float(last["open"]),
                    high=float(last["high"]),
                    low=float(last["low"]),
                    close=float(last["close"]),
                    volume=int(last["volume"]),
                    interval="1d",
                )
                await asyncio.sleep(_MIN_INTERVAL_SEC)
            await asyncio.sleep(self._poll_interval)

    async def stream_news(self) -> AsyncIterator[NewsEvent]:
        # Tin tuc do ingestion/news/crawler.py dam nhiem rieng, khong qua VnstockSource.
        return
        yield  # pragma: no cover - giu ham la async generator hop le


def _today() -> str:
    return datetime.now().strftime("%Y-%m-%d")
