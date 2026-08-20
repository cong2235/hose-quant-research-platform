"""Cong promote: challenger chi thay champion khi thang ro tren cung validation
set moi (macro-F1 delta >= nguong) VA khong lam te han ro ret nganh nao -
tranh flip-flop model theo nhieu ngau nhien."""

import logging

import pandas as pd

from evaluation.metrics import classification_report, pinball_loss, quantile_coverage
from features.schema import enforce_quantile_order
from registry.registry import ModelBundle
from training.train import _prepare_X

log = logging.getLogger(__name__)


def _score_bundle(bundle: ModelBundle, val_df: pd.DataFrame, sector_dtype: pd.CategoricalDtype) -> dict:
    # BAT BUOC dung dung feature_columns cua CHINH bundle nay (khong phai schema hien
    # tai) - champion cu co the da train truoc khi co feature moi (vd them yeu to vi mo),
    # dung schema hien tai se lam LightGBM bao loi lech so cot khi cham diem champion cu.
    X_val = _prepare_X(val_df, sector_dtype, bundle.feature_columns, bundle.categorical_columns)
    proba = bundle.classifier.predict(X_val)
    pred_label = [bundle.class_labels[i] for i in proba.argmax(axis=1)]
    report = classification_report(val_df["label"].values, pred_label, val_df["sector"])

    p10, p50, p90 = enforce_quantile_order(
        bundle.q10.predict(X_val), bundle.q50.predict(X_val), bundle.q90.predict(X_val)
    )
    y_ret = val_df["forward_return"].values
    return {
        "macro_f1": report["macro_f1"],
        "per_sector_f1": {k: float(v) for k, v in report["per_sector_f1"].items()},
        "pinball_p50": pinball_loss(y_ret, p50, 0.5),
        "coverage": quantile_coverage(y_ret, p10, p90),
    }


def evaluate_challenger(
    champion_bundle: ModelBundle | None,
    challenger_bundle: ModelBundle,
    val_df: pd.DataFrame,
    sector_dtype: pd.CategoricalDtype,
    min_improvement: float,
) -> dict:
    challenger_scores = _score_bundle(challenger_bundle, val_df, sector_dtype)

    if champion_bundle is None:
        return {
            "promote": True,
            "reason": "chua co champion - tu dong promote model dau tien",
            "champion_scores": None,
            "challenger_scores": challenger_scores,
        }

    champion_scores = _score_bundle(champion_bundle, val_df, sector_dtype)
    f1_delta = challenger_scores["macro_f1"] - champion_scores["macro_f1"]

    worse_sectors = [
        sector
        for sector, f1 in challenger_scores["per_sector_f1"].items()
        if f1 < champion_scores["per_sector_f1"].get(sector, 0.0) - min_improvement
    ]

    promote = f1_delta >= min_improvement and not worse_sectors
    reason = (
        "thang ro va khong te hon nganh nao"
        if promote
        else f"khong dat nguong cai thien (delta={f1_delta:.4f}) hoac te hon o: {worse_sectors}"
    )
    return {
        "promote": promote,
        "reason": reason,
        "f1_delta": f1_delta,
        "worse_sectors": worse_sectors,
        "champion_scores": champion_scores,
        "challenger_scores": challenger_scores,
    }
