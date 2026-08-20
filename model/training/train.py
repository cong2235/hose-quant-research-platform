"""Train classifier (huong) + 3 model quantile (bien do) tren CUNG 1 feature set,
dong goi chung 1 ModelBundle - xem ly do bundling trong plan (tranh badge huong
va con so bien do den tu 2 phien ban model khac nhau)."""

import pandas as pd
import lightgbm as lgb

from features.schema import CATEGORICAL_COLUMNS, FEATURE_COLUMNS
from registry.registry import ModelBundle

CLASS_LABELS = ["down", "flat", "up"]
_LABEL_TO_IDX = {label: i for i, label in enumerate(CLASS_LABELS)}

_DEFAULT_LGB_PARAMS = {
    "learning_rate": 0.05,
    "num_leaves": 31,
    "min_data_in_leaf": 50,
    "verbose": -1,
}

# Tham so rieng cho CLASSIFIER (huong up/down/flat) - tim qua random search
# (xem tuning.py, cham theo macro-F1 tren validation, dung chung class weighting
# voi train_classifier()). KHONG dung cho 3 model quantile (bien do) vi la bai
# toan khac (hoi quy, khong phai phan loai) - quantile van dung _DEFAULT_LGB_PARAMS.
# Horizon chua co trong dict nay (vd them horizon moi) se fallback ve _DEFAULT_LGB_PARAMS.
_CLASSIFIER_PARAMS_BY_HORIZON: dict[str, dict] = {
    "3d": {  # tuning.py 15 trial: macro_f1 0.3378 (champion cu) -> 0.3751
        "learning_rate": 0.1,
        # 14/08: siet lai tu num_leaves=127/feature_fraction=1.0/lambda_l2=0.0 (tuning.py
        # cu, chay tren du lieu con lan replay gia) - voi du lieu that con it (con dang
        # tich luy), to hop cu qua phuc tap + KHONG regularize + luon dung 100% feature
        # moi tree de 3 feature vi mo (gold/oil/usdvnd) tuong quan cao lan at het tin hieu
        # rieng tung ma (da xac nhan thuc te: ~50%+ trong so feature importance don vao
        # 3 cot nay). Giam do phuc tap + them L2 + gioi han feature/tree de buoc model
        # hoc them tu cac feature khac, giam qua khop tren mau nho.
        "num_leaves": 31,
        "min_data_in_leaf": 50,
        "feature_fraction": 0.7,
        "bagging_fraction": 0.8,
        "bagging_freq": 1,
        "lambda_l1": 0.0,
        "lambda_l2": 1.0,
        "verbose": -1,
    },
    "15m": {  # tuning.py 15 trial: macro_f1 0.4088 (champion cu) -> 0.4113 (gan bang, da gan nguong tran)
        "learning_rate": 0.05,
        "num_leaves": 15,
        "min_data_in_leaf": 20,
        "feature_fraction": 0.6,
        "bagging_fraction": 0.6,
        "bagging_freq": 1,
        "lambda_l1": 0.0,
        "lambda_l2": 1.0,
        "verbose": -1,
    },
}


def make_sector_dtype(full_dataset: pd.DataFrame) -> pd.CategoricalDtype:
    """1 dtype categorical co dinh cho toan bo sector xuat hien trong dataset -
    dam bao train/val/serve ma hoa category giong nhau (khong lech ma so)."""
    return pd.CategoricalDtype(categories=sorted(full_dataset["sector"].dropna().unique()))


def _prepare_X(
    df: pd.DataFrame,
    sector_dtype: pd.CategoricalDtype,
    feature_columns: list[str] = FEATURE_COLUMNS,
    categorical_columns: list[str] = CATEGORICAL_COLUMNS,
) -> pd.DataFrame:
    """feature_columns/categorical_columns mac dinh la schema HIEN TAI (dung khi train
    challenger moi) - nhung khi CHAM DIEM lai 1 bundle CU (vd champion truoc do trong
    challenger_eval.py) BAT BUOC phai truyen dung bundle.feature_columns cua chinh bundle
    do, vi schema co the da doi (vd them feature moi) khien so cot khong con khop voi
    luc bundle do duoc train - LightGBM se bao loi cung "so feature khong khop" ngay lap tuc."""
    X = df[feature_columns + categorical_columns].copy()
    X["sector"] = X["sector"].astype(sector_dtype)
    return X


def _inverse_freq_weights(y: pd.Series) -> pd.Series:
    """Trong so nghich dao tan suat lop, chuan hoa ve trung binh = 1 - bu lech
    class (vd 'down' chiem qua nua du lieu) de model khong chi thien vi hoc lop
    da so, quan trong vi macro-F1 (metric promote) tinh deu cho ca 3 lop."""
    counts = y.value_counts()
    weight_per_class = len(y) / (len(counts) * counts)
    return y.map(weight_per_class)


# He so nhan them cho dong tung bi champion truoc do du doan SAI trong thuc te (xem
# dataset.py::_load_mistake_flags, doi chieu predictions_log vs label_actuals) - buoc
# model "chu y" nhieu hon vao dung cho no tung nham, kieu boosting. Chi anh huong toi
# phan du lieu da tung co du doan song (thuong la vai tuan/thang gan nhat).
_MISTAKE_BOOST = 2.0


def train_classifier(
    train_df: pd.DataFrame,
    val_df: pd.DataFrame,
    sector_dtype: pd.CategoricalDtype,
    params: dict | None = None,
    class_weight: bool = True,
) -> lgb.Booster:
    X_train, X_val = _prepare_X(train_df, sector_dtype), _prepare_X(val_df, sector_dtype)
    y_train = train_df["label"].map(_LABEL_TO_IDX)
    y_val = val_df["label"].map(_LABEL_TO_IDX)
    train_weight = _inverse_freq_weights(y_train) if class_weight else pd.Series(1.0, index=y_train.index)
    if "was_mistake" in train_df.columns:
        train_weight = train_weight * train_df["was_mistake"].map({True: _MISTAKE_BOOST, False: 1.0})

    dtrain = lgb.Dataset(
        X_train, label=y_train, weight=train_weight, categorical_feature=CATEGORICAL_COLUMNS, free_raw_data=False
    )
    dval = lgb.Dataset(X_val, label=y_val, reference=dtrain, free_raw_data=False)

    lgb_params = {
        **_DEFAULT_LGB_PARAMS,
        "objective": "multiclass",
        "num_class": len(CLASS_LABELS),
        "metric": "multi_logloss",
        **(params or {}),
    }
    return lgb.train(
        lgb_params, dtrain, valid_sets=[dval], num_boost_round=500,
        callbacks=[lgb.early_stopping(30, verbose=False), lgb.log_evaluation(0)],
    )


def train_quantile(
    train_df: pd.DataFrame,
    val_df: pd.DataFrame,
    sector_dtype: pd.CategoricalDtype,
    alpha: float,
    params: dict | None = None,
) -> lgb.Booster:
    X_train, X_val = _prepare_X(train_df, sector_dtype), _prepare_X(val_df, sector_dtype)
    y_train, y_val = train_df["forward_return"], val_df["forward_return"]

    dtrain = lgb.Dataset(X_train, label=y_train, categorical_feature=CATEGORICAL_COLUMNS, free_raw_data=False)
    dval = lgb.Dataset(X_val, label=y_val, reference=dtrain, free_raw_data=False)

    lgb_params = {
        **_DEFAULT_LGB_PARAMS,
        "objective": "quantile",
        "alpha": alpha,
        "metric": "quantile",
        **(params or {}),
    }
    return lgb.train(
        lgb_params, dtrain, valid_sets=[dval], num_boost_round=500,
        callbacks=[lgb.early_stopping(30, verbose=False), lgb.log_evaluation(0)],
    )


def train_model(
    train_df: pd.DataFrame,
    val_df: pd.DataFrame,
    sector_dtype: pd.CategoricalDtype,
    horizon_label: str,
    atr_multiplier: float,
    params: dict | None = None,
) -> ModelBundle:
    classifier_params = {
        **_CLASSIFIER_PARAMS_BY_HORIZON.get(horizon_label, _DEFAULT_LGB_PARAMS),
        **(params or {}),
    }
    classifier = train_classifier(train_df, val_df, sector_dtype, classifier_params)
    q10 = train_quantile(train_df, val_df, sector_dtype, 0.1, params)
    q50 = train_quantile(train_df, val_df, sector_dtype, 0.5, params)
    q90 = train_quantile(train_df, val_df, sector_dtype, 0.9, params)

    return ModelBundle(
        classifier=classifier,
        q10=q10,
        q50=q50,
        q90=q90,
        feature_columns=FEATURE_COLUMNS,
        categorical_columns=CATEGORICAL_COLUMNS,
        sector_categories=list(sector_dtype.categories),
        class_labels=CLASS_LABELS,
        label_config={"horizon_label": horizon_label, "atr_multiplier": atr_multiplier},
    )
