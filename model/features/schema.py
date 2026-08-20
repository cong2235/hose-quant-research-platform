"""Thu tu cot feature CHUAN - dung chung boi dataset.py (train) va feature_consumer.py
(serve) qua pipeline.py, tranh lech train/serve (rui ro cao nhat cua Phase 3/4)."""

import numpy as np

FEATURE_COLUMNS: list[str] = [
    # gia/ky thuat
    "return_1d",
    "return_5d",
    "return_20d",
    "ma_5",
    "ma_20",
    "rsi_14",
    "macd",
    "macd_signal",
    "macd_hist",
    "bollinger_position",
    "atr_pct",
    "volume_zscore_20",
    # thanh khoan (turnover = gia*khoi luong, log1p vi trai rong nhieu bac do lon giua
    # blue-chip/penny - xem paper_trading/config.py::MIN_AVG_TURNOVER_VND cho ly do)
    "turnover_log_20d",
    # vi tri gia trong bien do tran/san THEO SAN (HOSE +-7%, HNX +-10%, UPCoM +-15%) -
    # 0=dang o san, 1=dang o tran, 0.5=dung gia tham chieu - dac thu VN ("tim tran"/"xanh san")
    "ceiling_floor_position",
    # tuong quan nganh / thi truong
    "sector_avg_return_5d",
    "sector_volume_zscore_20",
    "relative_strength_vs_index_5d",
    # tin tuc
    "news_sentiment_mean_3d",
    "news_count_3d",
    # Phase G4: phan biet "chua tung co tin" (9999) voi "co tin, trung tinh" (gan 0) -
    # xem ghi chu trong pipeline.py.
    "days_since_last_news",
    # vi mo toan cau (vang/dau/ty gia - xem ingestion/sources/macro_source.py)
    "gold_return_5d",
    "oil_return_5d",
    "usdvnd_return_5d",
    # su kien doanh nghiep (GDKHQ)
    "is_corp_action_day",
    "days_since_last_corp_action",
    "upcoming_corp_action_within_horizon",
    "expected_corp_action_pct",
    # vi cau truc tu tick that (chi co gia tri tu bar nguon DNSESource, NaN o du
    # lieu backfill/replay - xem ingestion/sources/dnse_source.py) - LightGBM tu
    # hoc huong xu ly thieu du lieu qua split mac dinh, khong can fillna thu cong.
    "trade_count",
    "avg_trade_size",
    "intra_bar_volatility",
    "order_flow_imbalance",
    # spread/mat can bang so lenh (bid/ask that, kenh top_price.G1.json) - cung ly
    # do NaN o du lieu backfill/replay nhu tren.
    "quote_spread",
    "quote_imbalance",
    # khoi ngoai (Phase F1 - xem ingestion/sources/vnstock_source.py::poll_foreign_flow).
    # CHI co du lieu TU LUC bat dau poll (khong backfill duoc lich su - ban vnstock dang
    # dung chua ho tro foreign_trade() lich su cho VCI) - se la NaN cho toan bo du lieu
    # truoc thoi diem deploy Phase F1, LightGBM xu ly thieu du lieu tu nhien nhu cac
    # cot vi cau truc tick o tren, khong can fillna thu cong.
    "foreign_net_ratio_5d",
]

CATEGORICAL_COLUMNS: list[str] = ["sector"]

ALL_MODEL_COLUMNS = FEATURE_COLUMNS + CATEGORICAL_COLUMNS


def enforce_quantile_order(p10: np.ndarray, p50: np.ndarray, p90: np.ndarray) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """3 model quantile train doc lap co the cho ket qua bat cheo thu tu (vd p10>p50) -
    sap xep lai tung diem du lieu de dam bao p10<=p50<=p90 truoc khi hien thi/luu."""
    stacked = np.vstack([p10, p50, p90])
    sorted_stacked = np.sort(stacked, axis=0)
    return sorted_stacked[0], sorted_stacked[1], sorted_stacked[2]
