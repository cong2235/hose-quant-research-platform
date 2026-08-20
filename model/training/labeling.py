"""Nhan forward-N-trading-day tren ADJUSTED close (khong phai raw close) - day
la diem sua loi chinh cho van de GDKHQ: neu dung raw close, 1 dot GDKHQ binh
thuong se bi gan nham la 'down' du gia tri thuc khong doi."""

import pandas as pd

from features import indicators
from features.corporate_actions import get_adjusted_close


def compute_labels(
    bars_df: pd.DataFrame,
    corp_actions_df: pd.DataFrame,
    horizon_bars: int,
    atr_multiplier: float = 0.5,
) -> pd.DataFrame:
    """bars_df: ts,open,high,low,close,volume 1 ma, sap xep tang dan.
    Tra ve DataFrame: ts, target_ts, forward_return (tren adjusted close), label (up/down/flat).
    horizon_bars: dich theo VI TRI (khong phai lich ngay) - hoat dong dung cho ca bar
    ngay lan bar phut, vi chi don gian la "N dong tiep theo trong chuoi da sap xep".
    Cac dong khong du du lieu tuong lai (horizon_bars cuoi chuoi) se co label=NaN,
    can loai bo o dataset.py truoc khi train."""
    bars = bars_df.sort_values("ts").reset_index(drop=True)
    adjusted_close = get_adjusted_close(bars, corp_actions_df).reset_index(drop=True)
    atr_pct = indicators.atr_pct(bars["high"], bars["low"], bars["close"])

    forward_close = adjusted_close.shift(-horizon_bars)
    forward_return = forward_close / adjusted_close - 1
    target_ts = bars["ts"].shift(-horizon_bars)

    threshold = (atr_pct * atr_multiplier).clip(lower=1e-4)  # tranh nguong = 0 lam moi bien dong nho cung thanh up/down

    label = pd.Series(pd.NA, index=bars.index, dtype="object")
    valid = forward_return.notna() & threshold.notna()
    label[valid & (forward_return > threshold)] = "up"
    label[valid & (forward_return < -threshold)] = "down"
    label[valid & (forward_return.abs() <= threshold)] = "flat"

    return pd.DataFrame(
        {
            "ts": bars["ts"],
            "target_ts": target_ts,
            "forward_return": forward_return,
            "label": label,
        }
    )
