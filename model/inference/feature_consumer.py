"""Consumer group: prices.raw -> features.<horizon>. Tinh feature realtime bang
CUNG build_feature_frame() dung boi training (train/serve parity - xem pipeline.py).

Vi 2 consumer (bar_persister va feature_consumer) doc cung stream nhung khac
consumer group, moi ben xu ly doc lap - de tranh race dieu kien "bar moi nhat
chua kip ghi vao DB truoc khi feature_consumer doc", feature_consumer tu ghep
bar vua nhan tu chinh message Redis vao cuoi cua so du lieu lay tu DB, khong
phu thuoc bar_persister da ghi xong hay chua.

Dung ConnectionPool (khong phai 1 connection song suot doi service) vi neu
Postgres restart (vd container recreate) va service giu 1 connection duy nhat,
moi query sau do se loi "connection is closed" vinh vien - pool tu ket noi lai."""

import asyncio
import logging
import os
from datetime import datetime, timedelta

import pandas as pd
from psycopg_pool import ConnectionPool

from features.corporate_actions import load_events
from features.horizons import HORIZONS
from features.pipeline import build_feature_row
from features.relative_strength import sector_aggregate
from streaming.redis_streams import (
    CG_FEATURE_CONSUMER,
    STREAM_PRICES_RAW,
    consume_group,
    features_stream,
    make_redis_client,
)

log = logging.getLogger(__name__)

# Du cho window 20-26 dong + buffer, khong can toan bo lich su. Bar ngay: 120 ngay lich.
# Bar phut: thi truong VN ~250 phut/phien, 5 ngay ~1250 dong la du du cho window 20.
_LOOKBACK_DAYS = {"1d": 120, "1m": 5}
_MACRO_LOOKBACK_DAYS = 30  # macro luon daily, chi can du cho pct_change(5)

# ma noi bo cua tung yeu to vi mo -> key dung trong build_feature_row(macro_bars=...)
_MACRO_KEYS = {"XAUUSD": "gold", "WTI": "oil", "USDVND": "usdvnd"}


def _load_symbol_sector(pool: ConnectionPool) -> dict[str, str]:
    with pool.connection() as conn, conn.cursor() as cur:
        cur.execute("SELECT symbol, sector FROM symbols WHERE sector NOT IN ('index', 'macro')")
        return dict(cur.fetchall())


def _load_symbol_exchange(pool: ConnectionPool) -> dict[str, str]:
    with pool.connection() as conn, conn.cursor() as cur:
        cur.execute("SELECT symbol, exchange FROM symbols")
        return dict(cur.fetchall())


_BAR_COLUMNS = [
    "ts", "open", "high", "low", "close", "volume",
    "trade_count", "avg_trade_size", "intra_bar_volatility", "order_flow_imbalance",
    "quote_spread", "quote_imbalance",
]


def _load_recent_bars(pool: ConnectionPool, symbol: str, interval: str, since: datetime) -> pd.DataFrame:
    with pool.connection() as conn, conn.cursor() as cur:
        cur.execute(
            f"""SELECT {", ".join(_BAR_COLUMNS)} FROM bars
               WHERE symbol = %s AND interval = %s AND ts >= %s ORDER BY ts""",
            (symbol, interval, since),
        )
        rows = cur.fetchall()
    df = pd.DataFrame(rows, columns=_BAR_COLUMNS)
    if not df.empty:
        df["ts"] = pd.to_datetime(df["ts"], utc=True)
        # Phan lon NULL (chi DNSE co) - psycopg tra None lam pandas suy dtype "object",
        # khien LightGBM tu choi voi "pandas dtypes must be int, float or bool".
        for col in (
            "trade_count", "avg_trade_size", "intra_bar_volatility", "order_flow_imbalance",
            "quote_spread", "quote_imbalance",
        ):
            df[col] = df[col].astype("float64")
    return df


def _load_foreign_flow(pool: ConnectionPool, symbol: str) -> pd.DataFrame:
    with pool.connection() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT trading_date, fr_net_value FROM foreign_flow WHERE symbol = %s ORDER BY trading_date",
            (symbol,),
        )
        rows = cur.fetchall()
    return pd.DataFrame(rows, columns=["trading_date", "fr_net_value"])


def _load_news(pool: ConnectionPool, symbol: str, since: datetime) -> pd.DataFrame:
    with pool.connection() as conn, conn.cursor() as cur:
        cur.execute(
            """SELECT n.published_at AS ts, n.sentiment_score
               FROM news n JOIN news_tickers nt ON nt.news_id = n.id
               WHERE nt.symbol = %s AND n.published_at >= %s ORDER BY n.published_at""",
            (symbol, since),
        )
        rows = cur.fetchall()
    df = pd.DataFrame(rows, columns=["ts", "sentiment_score"])
    if not df.empty:
        df["ts"] = pd.to_datetime(df["ts"], utc=True)
    return df


def _bar_field_to_row(fields: dict) -> dict:
    row = {
        "ts": pd.Timestamp(fields["ts"], tz="UTC") if pd.Timestamp(fields["ts"]).tzinfo is None else pd.Timestamp(fields["ts"]),
        "open": float(fields["open"]),
        "high": float(fields["high"]),
        "low": float(fields["low"]),
        "close": float(fields["close"]),
        "volume": int(float(fields["volume"])),
    }
    # Vi cau truc tu tick that - chi co trong message tu DNSESource, vang mat
    # (vd tu ReplaySource) thi de NaN, khong bia 0.0 (xem pipeline.py).
    for key in (
        "trade_count", "avg_trade_size", "intra_bar_volatility", "order_flow_imbalance",
        "quote_spread", "quote_imbalance",
    ):
        row[key] = float(fields[key]) if fields.get(key) not in (None, "") else float("nan")
    return row


async def run(redis_url: str, dsn: str, horizon_label: str) -> None:
    spec = HORIZONS[horizon_label]
    r = make_redis_client(redis_url)
    pool = ConnectionPool(dsn, min_size=1, max_size=5, kwargs={"autocommit": True})
    sector_of = await asyncio.to_thread(_load_symbol_sector, pool)
    exchange_of = await asyncio.to_thread(_load_symbol_exchange, pool)
    since = datetime.utcnow() - timedelta(days=_LOOKBACK_DAYS[spec.interval])
    # 1 consumer group rieng cho tung horizon (xem streaming/redis_streams.py::CG_FEATURE_CONSUMER)
    # nhung ca 2 (bar ngay + bar phut) cung di qua chung stream prices.raw - phai loc theo interval,
    # neu khong se tinh nham feature ngay tren bar phut (hoac nguoc lai).
    consumer_group = f"{CG_FEATURE_CONSUMER}-{horizon_label}"

    async for message_id, fields in consume_group(r, STREAM_PRICES_RAW, consumer_group, f"feature-consumer-{horizon_label}-1"):
        if fields.get("interval") != spec.interval:
            await r.xack(STREAM_PRICES_RAW, consumer_group, message_id)
            continue

        symbol = fields["symbol"]
        sector = sector_of.get(symbol)
        if sector is None:
            # VNINDEX hoac ma khong thuoc sector nao duoc theo doi - khong can tinh feature/du doan
            await r.xack(STREAM_PRICES_RAW, consumer_group, message_id)
            continue

        try:

            def _build():
                bars_df = _load_recent_bars(pool, symbol, spec.interval, since)
                current = _bar_field_to_row(fields)
                if bars_df.empty or bars_df["ts"].max() < current["ts"]:
                    bars_df = pd.concat([bars_df, pd.DataFrame([current])], ignore_index=True)

                index_bars = _load_recent_bars(pool, "VNINDEX", spec.interval, since)
                sector_symbols = [s for s, sec in sector_of.items() if sec == sector]
                return_wide = {}
                volume_wide = {}
                for s in sector_symbols:
                    sb = _load_recent_bars(pool, s, spec.interval, since)
                    if sb.empty:
                        continue
                    sb = sb.set_index("ts")
                    return_wide[s] = sb["close"].pct_change(5)
                    volume_wide[s] = (sb["volume"] - sb["volume"].rolling(20).mean()) / sb["volume"].rolling(20).std()
                sector_return_wide = sector_aggregate(pd.DataFrame(return_wide), sector_of)
                sector_volume_wide = sector_aggregate(pd.DataFrame(volume_wide), sector_of)

                news_df = _load_news(pool, symbol, since)
                with pool.connection() as conn:
                    corp_actions_df = load_events(conn, symbol)

                macro_since = datetime.utcnow() - timedelta(days=_MACRO_LOOKBACK_DAYS)
                macro_bars = {
                    key: _load_recent_bars(pool, macro_symbol, "1d", macro_since)
                    for macro_symbol, key in _MACRO_KEYS.items()
                }

                return build_feature_row(
                    bars_df=bars_df,
                    sector=sector,
                    index_bars_df=index_bars if not index_bars.empty else pd.DataFrame(columns=["ts", "close"]),
                    sector_return_wide=sector_return_wide,
                    sector_volume_zscore_wide=sector_volume_wide,
                    sector_of=sector_of,
                    symbol=symbol,
                    news_df=news_df,
                    corp_actions_df=corp_actions_df,
                    corp_action_lookahead=spec.corp_action_lookahead,
                    macro_bars=macro_bars,
                    exchange=exchange_of.get(symbol, "HOSE"),
                    foreign_flow_df=_load_foreign_flow(pool, symbol),
                )

            feature_row = await asyncio.to_thread(_build)
            payload = {
                "symbol": symbol,
                "sector": sector,
                "as_of_ts": feature_row["ts"].isoformat(),
                "last_close": fields["close"],  # can cho service.py tinh predicted_price = last_close*(1+return)
            }
            for col, val in feature_row.items():
                if col in ("ts", "sector"):
                    continue
                payload[col] = "" if pd.isna(val) else str(val)
            await r.xadd(features_stream(horizon_label), payload)
            await r.xack(STREAM_PRICES_RAW, consumer_group, message_id)
        except Exception:
            log.exception("loi tinh feature cho %s, khong ack, se retry", symbol)


if __name__ == "__main__":
    from dotenv import load_dotenv

    load_dotenv()
    logging.basicConfig(level=logging.INFO)
    asyncio.run(
        run(
            os.environ["REDIS_URL"],
            os.environ["DATABASE_URL"],
            horizon_label=os.environ.get("PREDICTION_HORIZON", "3d"),
        )
    )
