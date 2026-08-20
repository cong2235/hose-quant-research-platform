"""Random search sieu tham so cho classifier (huong up/down/flat) - chay THU
CONG (khong phai 1 phan cua retrain hang tuan tu dong) de tim bo tham so tot
hon cho _DEFAULT_LGB_PARAMS trong train.py. Diem theo macro-F1 tren validation
(dung metric ma challenger_eval.py dung de promote, khong phai multi_logloss
noi bo cua LightGBM) va dung CUNG class weighting (_inverse_freq_weights) nhu
train_classifier() de ket qua tim duoc phan anh dung dieu kien train that."""

import logging
import random

import lightgbm as lgb

from evaluation.metrics import classification_report
from features.horizons import HORIZONS
from training.dataset import build_dataset, walk_forward_split
from training.train import CLASS_LABELS, _inverse_freq_weights, _LABEL_TO_IDX, _prepare_X, make_sector_dtype

log = logging.getLogger(__name__)

_PARAM_GRID = {
    "num_leaves": [15, 31, 63, 127],
    "min_data_in_leaf": [20, 50, 100, 200],
    "learning_rate": [0.01, 0.03, 0.05, 0.1],
    "feature_fraction": [0.6, 0.8, 1.0],
    "bagging_fraction": [0.6, 0.8, 1.0],
    "lambda_l1": [0.0, 0.1, 1.0],
    "lambda_l2": [0.0, 0.1, 1.0],
}


def _sample_params(rng: random.Random) -> dict:
    params = {name: rng.choice(choices) for name, choices in _PARAM_GRID.items()}
    if params["bagging_fraction"] < 1.0:
        params["bagging_freq"] = 1
    params["verbose"] = -1
    return params


def _score(params: dict, train_df, val_df, sector_dtype) -> float:
    X_train, X_val = _prepare_X(train_df, sector_dtype), _prepare_X(val_df, sector_dtype)
    y_train = train_df["label"].map(_LABEL_TO_IDX)
    y_val = val_df["label"].map(_LABEL_TO_IDX)
    weight = _inverse_freq_weights(y_train)

    dtrain = lgb.Dataset(X_train, label=y_train, weight=weight, categorical_feature=["sector"], free_raw_data=False)
    dval = lgb.Dataset(X_val, label=y_val, reference=dtrain, free_raw_data=False)

    lgb_params = {**params, "objective": "multiclass", "num_class": len(CLASS_LABELS), "metric": "multi_logloss"}
    booster = lgb.train(
        lgb_params, dtrain, valid_sets=[dval], num_boost_round=500,
        callbacks=[lgb.early_stopping(30, verbose=False), lgb.log_evaluation(0)],
    )
    proba = booster.predict(X_val)
    pred_label = [CLASS_LABELS[i] for i in proba.argmax(axis=1)]
    report = classification_report(val_df["label"].values, pred_label, val_df["sector"])
    return report["macro_f1"]


def run_search(dsn: str, horizon_label: str, n_trials: int = 20, seed: int = 42) -> dict:
    spec = HORIZONS[horizon_label]
    dataset = build_dataset(dsn, horizon_label)
    train_df, val_df = walk_forward_split(dataset, val_days=spec.val_days)
    sector_dtype = make_sector_dtype(dataset)

    rng = random.Random(seed)
    trials = []
    best_params, best_f1 = None, -1.0
    for i in range(n_trials):
        params = _sample_params(rng)
        f1 = _score(params, train_df, val_df, sector_dtype)
        trials.append({"params": params, "macro_f1": f1})
        log.info("trial %d/%d macro_f1=%.4f params=%s", i + 1, n_trials, f1, params)
        if f1 > best_f1:
            best_params, best_f1 = params, f1

    return {"best_params": best_params, "best_f1": best_f1, "trials": trials}


if __name__ == "__main__":
    import os
    import sys

    from dotenv import load_dotenv

    load_dotenv()
    logging.basicConfig(level=logging.INFO)

    horizon = sys.argv[1] if len(sys.argv) > 1 else os.environ.get("PREDICTION_HORIZON", "3d")
    n_trials = int(sys.argv[2]) if len(sys.argv) > 2 else 20
    result = run_search(os.environ["DATABASE_URL"], horizon, n_trials=n_trials)
    log.info("KET QUA TOT NHAT: macro_f1=%.4f params=%s", result["best_f1"], result["best_params"])
