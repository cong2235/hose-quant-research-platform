"""Dieu chinh gia lui (backward adjustment) theo su kien doanh nghiep (GDKHQ co
tuc/quyen). Day la lop du lieu quyet dinh (khong phai model ML) giai quyet van
de: gia giam co hoc ngay GDKHQ khong phai la giam gia tri thuc cua co phieu.

Nguon du lieu: vnstock Company(symbol, source='VCI').events() - da test thuc te
co du cot event_code/category/exright_date/value_per_share/exercise_ratio."""

from datetime import date, timedelta

import pandas as pd
import psycopg
from vnstock import Company

_ADJUSTMENT_FLOOR = 0.5  # phong ho du lieu bat thuong (vd value_per_share loi) lam factor am/qua nho


def fetch_events(symbol: str) -> pd.DataFrame:
    """Lay su kien GDKHQ (co tuc/phat hanh them) cho 1 ma, bo qua cac loai
    su kien khac (giao dich noi bo...) khong lien quan dieu chinh gia."""
    company = Company(symbol=symbol, source="VCI")
    df = company.events()
    if df.empty or "category" not in df.columns:
        return pd.DataFrame(
            columns=["event_code", "category", "exright_date", "record_date", "payout_date", "value_per_share", "exercise_ratio"]
        )

    df = df[df["category"] == "DIVIDEND"].copy()
    # schema events() co the khac nhau giua cac ma (thieu cot neu loai su kien do
    # chua tung xay ra voi ma nay) - dam bao du cot truoc khi xu ly tiep.
    expected_cols = ["event_code", "category", "exright_date", "record_date", "payout_date", "value_per_share", "exercise_ratio"]
    df = df.reindex(columns=expected_cols)

    for col in ("exright_date", "record_date", "payout_date"):
        # tz-aware UTC de so sanh duoc voi bars.ts (TIMESTAMPTZ tu Postgres cung la UTC)
        df[col] = pd.to_datetime(df[col], errors="coerce").dt.tz_localize("UTC")
    df = df.dropna(subset=["exright_date"])
    return df[expected_cols]


def upsert_corporate_actions(conn: psycopg.Connection, symbol: str, events_df: pd.DataFrame) -> int:
    if events_df.empty:
        return 0
    count = 0
    with conn.cursor() as cur:
        for _, ev in events_df.iterrows():
            cur.execute(
                """INSERT INTO corporate_actions
                       (symbol, event_code, category, exright_date, record_date, payout_date,
                        value_per_share, exercise_ratio)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                   ON CONFLICT (symbol, event_code, exright_date) DO UPDATE SET
                       value_per_share = EXCLUDED.value_per_share,
                       exercise_ratio = EXCLUDED.exercise_ratio,
                       fetched_at = now()""",
                (
                    symbol,
                    ev["event_code"],
                    ev["category"],
                    ev["exright_date"].date(),
                    ev["record_date"].date() if pd.notna(ev["record_date"]) else None,
                    ev["payout_date"].date() if pd.notna(ev["payout_date"]) else None,
                    float(ev["value_per_share"]) if pd.notna(ev["value_per_share"]) else None,
                    float(ev["exercise_ratio"]) if pd.notna(ev["exercise_ratio"]) else None,
                ),
            )
            count += 1
    conn.commit()
    return count


def load_events(conn: psycopg.Connection, symbol: str) -> pd.DataFrame:
    df = pd.read_sql(
        """SELECT exright_date, value_per_share, exercise_ratio
           FROM corporate_actions WHERE symbol = %(symbol)s ORDER BY exright_date""",
        conn,
        params={"symbol": symbol},
        parse_dates=["exright_date"],
    )
    df["exright_date"] = df["exright_date"].dt.tz_localize("UTC")
    return df


def _event_ratio(value_per_share: float | None, exercise_ratio: float | None, prev_close: float) -> float | None:
    if value_per_share and value_per_share > 0 and prev_close > 0:
        return max(1 - value_per_share / prev_close, _ADJUSTMENT_FLOOR)
    if exercise_ratio and exercise_ratio > 0:
        return 1 / (1 + exercise_ratio)
    return None


def compute_adjustment_factors(bars_df: pd.DataFrame, events_df: pd.DataFrame) -> pd.Series:
    """bars_df: cot ts (sap xep tang dan), close - cho 1 ma.
    events_df: cot exright_date, value_per_share, exercise_ratio.
    Tra ve Series he so dieu chinh lui, cung do dai/thu tu voi bars_df, nhan
    truc tiep vao close tho de ra adjusted close."""
    bars_sorted = bars_df.sort_values("ts").reset_index(drop=True)
    factors = pd.Series(1.0, index=bars_sorted.index)

    for _, ev in events_df.iterrows():
        prior_mask = bars_sorted["ts"] < ev["exright_date"]
        if not prior_mask.any():
            continue
        prev_close = bars_sorted.loc[prior_mask, "close"].iloc[-1]
        r = _event_ratio(ev.get("value_per_share"), ev.get("exercise_ratio"), prev_close)
        if r is None:
            continue
        factors.loc[prior_mask] *= r

    factors.index = bars_sorted["ts"]
    return factors


def get_adjusted_close(bars_df: pd.DataFrame, events_df: pd.DataFrame) -> pd.Series:
    factors = compute_adjustment_factors(bars_df, events_df)
    bars_sorted = bars_df.sort_values("ts").set_index("ts")
    return bars_sorted["close"] * factors


def is_corporate_action_day(dates: pd.Series, events_df: pd.DataFrame) -> pd.Series:
    if events_df.empty:
        return pd.Series(False, index=dates.index)
    exright_dates = set(events_df["exright_date"].dt.date)
    return dates.dt.date.isin(exright_dates)


def upcoming_corp_action(conn: psycopg.Connection, symbol: str, as_of_ts: date, horizon_days: int) -> dict | None:
    with conn.cursor() as cur:
        cur.execute(
            """SELECT exright_date, value_per_share, exercise_ratio FROM corporate_actions
               WHERE symbol = %s AND exright_date > %s AND exright_date <= %s
               ORDER BY exright_date ASC LIMIT 1""",
            (symbol, as_of_ts, as_of_ts + timedelta(days=horizon_days)),
        )
        row = cur.fetchone()
    if row is None:
        return None
    exright_date, value_per_share, exercise_ratio = row
    return {"exright_date": exright_date, "value_per_share": value_per_share, "exercise_ratio": exercise_ratio}
