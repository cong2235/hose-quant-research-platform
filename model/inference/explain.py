"""Giai thich du doan bang feature contribution co san cua LightGBM
(pred_contrib=True, tuong thich SHAP) - KHONG dung LLM de tranh rui ro "bia"
ly do nghe hop ly nhung sai cho 1 he thong lien quan tai chinh."""

from typing import Callable

import numpy as np
import pandas as pd

_CORP_ACTION_MIN_PCT = 0.005  # 0.5% - nguong de gan cau giai thich GDKHQ


def _fmt_pct(x: float) -> str:
    return f"{x * 100:.1f}%"


def _tpl_rsi_14(value: float, contrib: float) -> str:
    if value >= 70:
        return f"RSI đang ở vùng quá mua ({value:.0f})"
    if value <= 30:
        return f"RSI đang ở vùng quá bán ({value:.0f})"
    return f"RSI ở mức trung tính ({value:.0f})"


def _tpl_macd_hist(value: float, contrib: float) -> str:
    return "Xu hướng MACD đang nghiêng tăng" if value > 0 else "Xu hướng MACD đang nghiêng giảm"


def _tpl_bollinger_position(value: float, contrib: float) -> str:
    if value >= 0.9:
        return "Giá đang tiệm cận dải trên Bollinger (có thể quá mua ngắn hạn)"
    if value <= 0.1:
        return "Giá đang tiệm cận dải dưới Bollinger (có thể quá bán ngắn hạn)"
    return "Giá đang ở giữa dải Bollinger"


def _tpl_volume_zscore_20(value: float, contrib: float) -> str:
    # "20 khoang gan nhat" thay vi "20 phien" - cau nay dung chung cho ca model
    # ngay (20 phien) va model phut (20 bar phut), tranh ghi sai don vi thoi gian.
    if value >= 2:
        return "Khối lượng giao dịch cao bất thường so với 20 khoảng gần nhất"
    if value <= -2:
        return "Khối lượng giao dịch thấp bất thường so với 20 khoảng gần nhất"
    return "Khối lượng giao dịch trong ngưỡng bình thường"


def _tpl_sector_avg_return_5d(value: float, contrib: float) -> str:
    direction = "tích cực" if value > 0 else "tiêu cực"
    return f"Xu hướng chung của nhóm ngành đang {direction} ({_fmt_pct(value)} gần đây)"


def _tpl_relative_strength_vs_index_5d(value: float, contrib: float) -> str:
    direction = "mạnh hơn" if value > 0 else "yếu hơn"
    return f"Cổ phiếu đang diễn biến {direction} so với VN-Index ({_fmt_pct(value)})"


def _tpl_news_sentiment_mean_3d(value: float, contrib: float) -> str:
    if value > 0.15:
        return "Tin tức gần đây (3 ngày) mang sắc thái tích cực"
    if value < -0.15:
        return "Tin tức gần đây (3 ngày) mang sắc thái tiêu cực"
    return "Tin tức gần đây không có sắc thái rõ rệt"


def _tpl_atr_pct(value: float, contrib: float) -> str:
    return f"Biến động giá (ATR) đang ở mức {_fmt_pct(value)} giá trị cổ phiếu"


def _tpl_gold_return_5d(value: float, contrib: float) -> str:
    direction = "tăng" if value > 0 else "giảm"
    return f"Giá vàng thế giới đang {direction} {_fmt_pct(abs(value))} trong 5 phiên gần đây"


def _tpl_oil_return_5d(value: float, contrib: float) -> str:
    direction = "tăng" if value > 0 else "giảm"
    return f"Giá dầu WTI đang {direction} {_fmt_pct(abs(value))} trong 5 phiên gần đây"


def _tpl_usdvnd_return_5d(value: float, contrib: float) -> str:
    direction = "tăng" if value > 0 else "giảm"
    return f"Tỷ giá USD/VND đang {direction} {_fmt_pct(abs(value))} trong 5 phiên gần đây"


def _tpl_generic(feature_name: str, value: float, contrib: float) -> str:
    direction = "ủng hộ" if contrib > 0 else "kéo giảm"
    return f"Yếu tố {feature_name} ({value:.3g}) đang {direction} dự đoán"


_TEMPLATES: dict[str, Callable[[float, float], str]] = {
    "rsi_14": _tpl_rsi_14,
    "macd_hist": _tpl_macd_hist,
    "bollinger_position": _tpl_bollinger_position,
    "volume_zscore_20": _tpl_volume_zscore_20,
    "sector_avg_return_5d": _tpl_sector_avg_return_5d,
    "relative_strength_vs_index_5d": _tpl_relative_strength_vs_index_5d,
    "news_sentiment_mean_3d": _tpl_news_sentiment_mean_3d,
    "atr_pct": _tpl_atr_pct,
    "gold_return_5d": _tpl_gold_return_5d,
    "oil_return_5d": _tpl_oil_return_5d,
    "usdvnd_return_5d": _tpl_usdvnd_return_5d,
}


def _render_sentence(feature_name: str, value, contrib: float) -> str:
    if pd.isna(value):
        return _tpl_generic(feature_name, 0.0, contrib)
    template = _TEMPLATES.get(feature_name)
    if template is not None:
        return template(float(value), contrib)
    return _tpl_generic(feature_name, float(value), contrib)


def explain_prediction(
    classifier,
    X_row: pd.DataFrame,
    feature_columns: list[str],
    class_labels: list[str],
    predicted_class_idx: int,
    feature_row: pd.Series,
    top_n: int = 3,
) -> dict:
    """X_row: 1 dong DataFrame (dung dtype categorical nhu luc train).
    feature_row: Series feature goc (chua ep dtype) de doc gia tri that hien thi trong cau."""
    n_features = X_row.shape[1]
    contrib = classifier.predict(X_row, pred_contrib=True)  # (1, n_classes*(n_features+1))
    contrib = np.asarray(contrib).reshape(len(class_labels), n_features + 1)[predicted_class_idx, :-1]

    columns = list(X_row.columns)
    order = np.argsort(-np.abs(contrib))[:top_n]

    top_features = []
    sentences = []
    for idx in order:
        col = columns[idx]
        value = feature_row.get(col)
        c = float(contrib[idx])
        top_features.append({"feature": col, "contribution": c, "value": None if pd.isna(value) else float(value)})
        sentences.append(_render_sentence(col, value, c))

    corp_action_note = None
    if feature_row.get("upcoming_corp_action_within_horizon") == 1:
        expected_pct = feature_row.get("expected_corp_action_pct", 0.0) or 0.0
        if abs(expected_pct) >= _CORP_ACTION_MIN_PCT:
            corp_action_note = (
                "Phần lớn mức thay đổi giá dự kiến đến từ điều chỉnh kỹ thuật ngày GDKHQ sắp tới "
                f"(ước tính {_fmt_pct(expected_pct)}), không phản ánh biến động giá trị thực."
            )

    return {"top_features": top_features, "sentences": sentences, "corp_action_note": corp_action_note}
