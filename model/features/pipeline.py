"""build_feature_frame() la noi DUY NHAT tinh feature - dataset.py (train) va
feature_consumer.py (serve) deu goi ham nay, khong tu tinh rieng. Neu 2 noi lech
nhau du chi 1 cot, model se sai lech am tham khong bao loi (xem plan Phase 3/4).

Thiet ke: tinh vector hoa cho CA CHUOI (khong phai tung dong), vi indicators.py
da vector hoa san bang pandas. dataset.py goi 1 lan/ma tren toan bo lich su;
feature_consumer.py goi voi 1 cua so gan nhat roi lay dong cuoi (build_feature_row)."""

from datetime import timedelta

import numpy as np
import pandas as pd

from features import indicators
from features.corporate_actions import is_corporate_action_day
from features.relative_strength import relative_strength_vs_index, sector_metric_for_symbol
from features.schema import FEATURE_COLUMNS


_PRICE_BAND_PCT = {"HOSE": 0.07, "HNX": 0.10, "UPCOM": 0.15}


def build_feature_frame(
    bars_df: pd.DataFrame,
    sector: str,
    index_bars_df: pd.DataFrame,
    sector_return_wide: pd.DataFrame,
    sector_volume_zscore_wide: pd.DataFrame,
    sector_of: dict[str, str],
    symbol: str,
    news_df: pd.DataFrame,
    corp_actions_df: pd.DataFrame,
    corp_action_lookahead: timedelta,
    macro_bars: dict[str, pd.DataFrame] | None = None,
    exchange: str = "HOSE",
    foreign_flow_df: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """bars_df: ts,open,high,low,close,volume cua 1 ma, da sap xep tang dan.
    index_bars_df: cung dang cho VNINDEX. sector_return_wide/sector_volume_zscore_wide:
    index=ts, columns=sector, gia tri trung binh nganh (tinh 1 lan cho toan bo dataset,
    truyen vao day de tranh tinh lai moi ma). news_df: cot ts, sentiment_score.
    corp_actions_df: cot exright_date, value_per_share, exercise_ratio (cua rieng symbol).
    corp_action_lookahead: cua so nhin truoc GDKHQ (doc lap voi horizon du doan - xem
    model/features/horizons.py - vi ngay GDKHQ chi co do phan giai theo ngay).
    macro_bars: dict {"gold","oil","usdvnd"} -> DataFrame (ts, close) LUON O DAILY,
    dung chung cho moi ma/horizon - cac yeu to vi mo di chuyen cham, khong can bar phut
    (xem ingestion/sources/macro_source.py). ffill ve dung ts cua bars_df.
    exchange: 'HOSE'/'HNX'/'UPCOM' (cot symbols.exchange trong DB) - quyet dinh bien do
    tran/san dung cho ceiling_floor_position, mac dinh 'HOSE' neu khong ro.
    foreign_flow_df: cot trading_date, fr_net_value (VND, rieng cua symbol) - xem
    ingestion/sources/vnstock_source.py::poll_foreign_flow. Luon o daily (giong
    macro_bars) nen ffill ve dung ts cua bars_df; None/rong -> NaN (khong backfill
    duoc lich su, xem ghi chu trong schema.py).
    Tra ve DataFrame index=ts, cot dung FEATURE_COLUMNS."""
    bars = bars_df.sort_values("ts").reset_index(drop=True)
    ts = bars["ts"]
    ts_index = pd.DatetimeIndex(ts)  # .values tren cot tz-aware co the lam mat tz -> dung Index rieng khi reindex
    close = bars["close"]

    out = pd.DataFrame(index=bars.index)
    out["ts"] = ts

    out["return_1d"] = close.pct_change(1)
    out["return_5d"] = close.pct_change(5)
    out["return_20d"] = close.pct_change(20)
    out["ma_5"] = indicators.moving_average(close, 5) / close - 1
    out["ma_20"] = indicators.moving_average(close, 20) / close - 1
    out["rsi_14"] = indicators.rsi(close, 14)
    macd_df = indicators.macd(close)
    out["macd"] = macd_df["macd"]
    out["macd_signal"] = macd_df["macd_signal"]
    out["macd_hist"] = macd_df["macd_hist"]
    out["bollinger_position"] = indicators.bollinger_position(close)
    out["atr_pct"] = indicators.atr_pct(bars["high"], bars["low"], close)

    # Vi cau truc tu tick that - chi bar nguon DNSESource co, cac cot nay se la
    # NaN (khong phai 0.0) cho du lieu backfill/replay neu bars_df khong co cot
    # tuong ung (vd dataset train tren nen ngay) - xem model/features/schema.py.
    for col in (
        "trade_count", "avg_trade_size", "intra_bar_volatility", "order_flow_imbalance",
        "quote_spread", "quote_imbalance",
    ):
        out[col] = bars[col] if col in bars.columns else np.nan
    out["volume_zscore_20"] = indicators.volume_zscore(bars["volume"])
    turnover = bars["close"] * bars["volume"]
    out["turnover_log_20d"] = np.log1p(turnover.rolling(20, min_periods=1).mean())

    # gia tham chieu = dong cua phien TRUOC (xap xi - bo qua dieu chinh GDKHQ rieng, da
    # co is_corp_action_day/expected_corp_action_pct cover rieng phan do). Ngoai [0,1]
    # (vd ngay reset tham chieu do GDKHQ) van giu nguyen, khong clip - ban than la tin
    # hieu co ich (bao hieu 1 buoc nhay lon bat thuong).
    band_pct = _PRICE_BAND_PCT.get(exchange, _PRICE_BAND_PCT["HOSE"])
    ref_close = close.shift(1)
    ceiling = ref_close * (1 + band_pct)
    floor = ref_close * (1 - band_pct)
    out["ceiling_floor_position"] = (close - floor) / (ceiling - floor)

    sector_return_series = sector_metric_for_symbol(sector_return_wide, sector_of, symbol).reindex(ts_index)
    out["sector_avg_return_5d"] = sector_return_series.values
    sector_vol_series = sector_metric_for_symbol(sector_volume_zscore_wide, sector_of, symbol).reindex(ts_index)
    out["sector_volume_zscore_20"] = sector_vol_series.values

    index_close = index_bars_df.sort_values("ts").set_index("ts")["close"]
    # .astype(float) truoc reindex - index_bars_df RONG (vd VNINDEX chua co nen phut that,
    # DNSESource khong subscribe chi so - xem ingestion/main.py::_all_symbols(), chi lay
    # ticker tu sectors.yaml) se cho pct_change() tren Series RONG dtype=object, reindex()
    # giu nguyen dtype object thay vi float64 - LightGBM tu choi voi "pandas dtypes must
    # be int, float or bool" (da xac nhan thuc te). Ep kieu de luon la NaN dang float khi
    # thieu du lieu chi so, khong lam crash training.
    index_return_5d = index_close.pct_change(5).astype(float).reindex(ts_index)
    out["relative_strength_vs_index_5d"] = relative_strength_vs_index(
        pd.Series(out["return_5d"].values, index=ts_index), index_return_5d
    ).values

    if not news_df.empty:
        news_indexed = news_df.set_index("ts").sort_index()
        # Gop truoc theo ts (co the trung nhau - nhieu tin cung 1 khoanh khac, da gap
        # thuc te sau khi them nguon VnExpress + crawl nhanh hon 30 phut - Phase G) -
        # .reindex() ben duoi BAT BUOC index nguon la duy nhat, neu khong loi "cannot
        # reindex on an axis with duplicate labels". Dung tong diem + tong so tin roi
        # chia (khong phai mean-of-mean) de rolling mean 3D van chinh xac tuyet doi.
        news_agg = news_indexed.groupby(level=0)["sentiment_score"].agg(_sum="sum", _count="count")
        rolling_sum = news_agg["_sum"].rolling("3D").sum()
        rolling_count = news_agg["_count"].rolling("3D").sum()
        rolling_sentiment = rolling_sum / rolling_count
        out["news_sentiment_mean_3d"] = rolling_sentiment.reindex(ts_index, method="ffill").values
        out["news_count_3d"] = rolling_count.reindex(ts_index, method="ffill").fillna(0).values

        # Phase G4: news_sentiment_mean_3d/news_count_3d deu mac dinh 0 khi khong co tin
        # - model KHONG phan biet duoc "ma nay thuc su trung tinh" voi "ma nay CHUA TUNG
        # co tin nao" (da xac nhan thuc te: 36/43 ma chua co tin nao tinh den 29/07). So
        # ngay ke tu tin gan nhat, dung sentinel 9999 giong days_since_last_corp_action
        # (model da quen xu ly kieu missing-signal nay).
        last_news_ts = pd.Series(news_agg.index, index=news_agg.index).reindex(ts_index, method="ffill")
        days_since_news = (ts_index.values - last_news_ts.values) / np.timedelta64(1, "D")
        out["days_since_last_news"] = pd.Series(days_since_news, index=ts_index).fillna(9999).values
    else:
        out["news_sentiment_mean_3d"] = 0.0
        out["news_count_3d"] = 0.0
        out["days_since_last_news"] = 9999.0

    macro_bars = macro_bars or {}
    for feature_name, key in (("gold_return_5d", "gold"), ("oil_return_5d", "oil"), ("usdvnd_return_5d", "usdvnd")):
        macro_df = macro_bars.get(key)
        if macro_df is not None and not macro_df.empty:
            macro_close = macro_df.sort_values("ts").set_index("ts")["close"]
            macro_return_5d = macro_close.pct_change(5)
            # macro luon o daily, bars_df co the la phut - ffill gia tri ngay gan nhat
            # ve dung ts cua bars_df (dung nhu cach xu ly news_sentiment_mean_3d o tren).
            out[feature_name] = macro_return_5d.reindex(ts_index, method="ffill").values
        else:
            out[feature_name] = 0.0

    if foreign_flow_df is not None and not foreign_flow_df.empty:
        ff = foreign_flow_df.sort_values("trading_date").copy()
        ff_ts = pd.to_datetime(ff["trading_date"])
        if ts_index.tz is not None:
            ff_ts = ff_ts.dt.tz_localize(ts_index.tz)
        # turnover CA NGAY (tong, khong phai 1 bar) - dung normalizer khop voi fr_net_value
        # (cung la tong ca ngay tu price_board) ca khi bars_df la nen phut (horizon 15m).
        daily_turnover = turnover.groupby(ts.dt.date).sum()
        ff["turnover"] = ff["trading_date"].map(daily_turnover)
        ff["fr_ratio"] = ff["fr_net_value"] / ff["turnover"].replace(0, np.nan)
        fr_ratio_by_ts = pd.Series(ff["fr_ratio"].values, index=ff_ts).sort_index()
        fr_ratio_5d = fr_ratio_by_ts.rolling(5, min_periods=1).mean()
        out["foreign_net_ratio_5d"] = fr_ratio_5d.reindex(ts_index, method="ffill").values
    else:
        out["foreign_net_ratio_5d"] = np.nan

    out["is_corp_action_day"] = is_corporate_action_day(ts, corp_actions_df).astype(int).values

    if not corp_actions_df.empty:
        exright_dates = corp_actions_df["exright_date"].sort_values()
        days_since = []
        upcoming_within_horizon = []
        expected_pct = []
        for t in ts:
            past = exright_dates[exright_dates <= t]
            days_since.append((t - past.iloc[-1]).days if not past.empty else 9999)

            future = corp_actions_df[
                (corp_actions_df["exright_date"] > t)
                & (corp_actions_df["exright_date"] <= t + corp_action_lookahead)
            ]
            if future.empty:
                upcoming_within_horizon.append(0)
                expected_pct.append(0.0)
            else:
                ev = future.iloc[0]
                upcoming_within_horizon.append(1)
                if pd.notna(ev.get("value_per_share")) and ev["value_per_share"] > 0:
                    row_close = bars.loc[bars["ts"] == t, "close"]
                    ref_close = row_close.iloc[0] if not row_close.empty else close.iloc[-1]
                    expected_pct.append(-ev["value_per_share"] / ref_close if ref_close else 0.0)
                elif pd.notna(ev.get("exercise_ratio")) and ev["exercise_ratio"] > 0:
                    expected_pct.append(-ev["exercise_ratio"] / (1 + ev["exercise_ratio"]))
                else:
                    expected_pct.append(0.0)
        out["days_since_last_corp_action"] = days_since
        out["upcoming_corp_action_within_horizon"] = upcoming_within_horizon
        out["expected_corp_action_pct"] = expected_pct
    else:
        out["days_since_last_corp_action"] = 9999
        out["upcoming_corp_action_within_horizon"] = 0
        out["expected_corp_action_pct"] = 0.0

    out["sector"] = sector
    return out[["ts", *FEATURE_COLUMNS, "sector"]]


def build_feature_row(*args, **kwargs) -> pd.Series:
    """Dung cho serving realtime: goi build_feature_frame voi 1 cua so du lieu
    gan nhat, lay dong cuoi cung (as_of moi nhat)."""
    frame = build_feature_frame(*args, **kwargs)
    return frame.iloc[-1]
