"""Metric danh gia model: macro/per-sector F1 cho classifier, pinball loss +
quantile coverage cho 3 model bien do. Dung cho ca train.py (bao cao) va
challenger_eval.py (Phase 4, cong promote)."""

import numpy as np
import pandas as pd
from sklearn.metrics import confusion_matrix, f1_score


def classification_report(y_true, y_pred, sectors) -> dict:
    y_true = pd.Series(y_true).reset_index(drop=True)
    y_pred = pd.Series(y_pred).reset_index(drop=True)
    sectors = pd.Series(sectors).reset_index(drop=True)

    macro_f1 = f1_score(y_true, y_pred, average="macro")
    per_sector_f1 = {}
    for sector in sectors.unique():
        mask = sectors == sector
        if mask.sum() > 0:
            per_sector_f1[sector] = f1_score(y_true[mask], y_pred[mask], average="macro")
    labels = sorted(set(y_true) | set(y_pred))
    cm = confusion_matrix(y_true, y_pred, labels=labels).tolist()
    return {"macro_f1": macro_f1, "per_sector_f1": per_sector_f1, "confusion_matrix": cm, "labels": labels}


def pinball_loss(y_true: np.ndarray, y_pred: np.ndarray, alpha: float) -> float:
    diff = y_true - y_pred
    return float(np.mean(np.maximum(alpha * diff, (alpha - 1) * diff)))


def quantile_coverage(y_true: np.ndarray, p10: np.ndarray, p90: np.ndarray) -> dict:
    """Ty le thuc te nam duoi p10 phai ~10%, tren p90 phai ~10% neu quantile
    duoc hieu chuan dung. Lech nhieu (vd <5% hoac >20%) la dau hieu model chua tin cay."""
    below_p10 = float(np.mean(y_true < p10))
    above_p90 = float(np.mean(y_true > p90))
    within_band = float(np.mean((y_true >= p10) & (y_true <= p90)))
    return {"below_p10_rate": below_p10, "above_p90_rate": above_p90, "within_band_rate": within_band}
