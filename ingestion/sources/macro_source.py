"""Nguon du lieu vi mo toan cau (vang, dau, ty gia USD/VND) qua yfinance - vnstock
khong co du lieu hang hoa/ty gia quoc te (da xac nhan thuc te), can nguon rieng.

Luu vao chung bang `bars` (interval='1d' co dinh - cac yeu to nay von di chuyen
cham, khong can granularity phut) voi ma tuong trung MACRO_SYMBOLS, sector='macro'
de tai su dung nguyen schema/pipeline hien co thay vi tao bang moi. Cac noi liet
ke ma co phieu (backend/app/api/sectors.py, dataset.py, feature_consumer.py) phai
loc them `sector != 'macro'` de khong hien thi nham nhu 1 ma co phieu chon duoc."""

import logging

import psycopg
import yfinance as yf

log = logging.getLogger(__name__)

# ten noi bo -> ma yfinance. Gold/oil la future (gia lien tuc, khong het han nhu
# hop dong that vi yfinance tu noi chuoi cac ky han gan nhat).
MACRO_SYMBOLS = {
    "XAUUSD": "GC=F",  # gia vang the gioi (USD/oz)
    "WTI": "CL=F",  # dau tho WTI (USD/thung)
    "USDVND": "USDVND=X",  # ty gia USD/VND
}


def backfill_macro_history(dsn: str, start: str, end: str) -> None:
    with psycopg.connect(dsn) as conn:
        for local_symbol, yf_symbol in MACRO_SYMBOLS.items():
            conn.execute(
                """INSERT INTO symbols (symbol, name, sector, exchange)
                   VALUES (%s, %s, 'macro', 'GLOBAL')
                   ON CONFLICT (symbol) DO NOTHING""",
                (local_symbol, local_symbol),
            )
            conn.commit()

            try:
                df = yf.Ticker(yf_symbol).history(start=start, end=end, interval="1d")
            except Exception:
                log.exception("khong lay duoc du lieu macro cho %s (%s)", local_symbol, yf_symbol)
                continue

            if df.empty:
                log.warning("macro %s (%s) tra ve rong", local_symbol, yf_symbol)
                continue

            rows = [
                (
                    local_symbol,
                    ts.to_pydatetime(),
                    "1d",
                    float(row["Open"]),
                    float(row["High"]),
                    float(row["Low"]),
                    float(row["Close"]),
                    int(row["Volume"]) if row["Volume"] == row["Volume"] else 0,  # NaN check (vd USDVND ko co volume)
                )
                for ts, row in df.iterrows()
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
            log.info("backfill macro %s: %d dong", local_symbol, len(rows))


def refresh_macro_latest(dsn: str, days: int = 7) -> None:
    """Chay hang ngay (scheduler) de cap nhat vai ngay gan nhat - du bu cho
    ngay nghi/du lieu tre cong bo, ON CONFLICT DO UPDATE nen goi lai an toan."""
    from datetime import date, timedelta

    end = date.today().isoformat()
    start = (date.today() - timedelta(days=days)).isoformat()
    backfill_macro_history(dsn, start, end)
