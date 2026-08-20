"""Cham diem 1 model challenger (khong phai champion) tren feature MOI NHAT hien co cho
tung ma, ghi vao predictions_log - KHONG publish len stream 'predictions' nen
paper-trading-engine se KHONG BAO GIO thay/hanh dong theo du doan cua challenger nay,
champion van la model DUY NHAT dieu khien giao dich that. Muc dich: tich luy du doan song
song cua champion (qua inference-service that) va challenger (qua module nay) tren CUNG
1 du lieu real-time, de sau vai tuan co the doi chieu ca 2 voi label_actuals that va so
sanh chinh xac thuc te - dang tin cay hon nhieu so voi 1 lan danh gia tren tap val nho
(xem retrain_job.py::evaluate_challenger, dat biet khi val chi co vai ngay du lieu).

Goi 1 lan/ngay (xem scheduler.py), khong phai 1 service thuong truc - horizon 3d chi co
du lieu moi 1 lan/ngay nen khong can chay lien tuc, tiet kiem RAM (may production dang rat
sat RAM, xem infra/ops.env.local ghi chu)."""

import json
import logging

import numpy as np
import pandas as pd
import psycopg
import redis as redis_sync

from features.horizons import target_ts_for
from features.schema import enforce_quantile_order
from registry.registry import load_bundle
from streaming.redis_streams import features_stream

log = logging.getLogger(__name__)


def _latest_features_by_symbol(redis_url: str, horizon_label: str, scan_count: int = 3000) -> dict[str, dict]:
    """Doc nguoc stream features.<horizon>, giu lai message MOI NHAT cho moi ma (khong
    dung consumer group - chi doc snapshot hien tai, khong anh huong offset cua
    inference-service that dang dung group rieng tren cung stream nay)."""
    r = redis_sync.Redis.from_url(redis_url, decode_responses=True)
    try:
        entries = r.xrevrange(features_stream(horizon_label), count=scan_count)
    finally:
        r.close()
    latest: dict[str, dict] = {}
    for _message_id, fields in entries:
        symbol = fields.get("symbol")
        if symbol and symbol not in latest:
            latest[symbol] = fields
    return latest


def run_shadow_scoring(dsn: str, redis_url: str, horizon_label: str, model_id: str) -> int:
    with psycopg.connect(dsn) as conn:
        row = conn.execute(
            "SELECT artifact_path FROM model_registry WHERE model_id = %s", (model_id,)
        ).fetchone()
    if row is None:
        raise ValueError(f"model {model_id} khong ton tai trong model_registry")
    bundle = load_bundle(row[0])

    latest_by_symbol = _latest_features_by_symbol(redis_url, horizon_label)
    sector_dtype = pd.CategoricalDtype(categories=bundle.sector_categories)
    scored = 0

    with psycopg.connect(dsn) as conn:
        for symbol, fields in latest_by_symbol.items():
            row_dict = {}
            for col in bundle.feature_columns:
                v = fields.get(col, "")
                row_dict[col] = float(v) if v not in ("", None) else float("nan")
            X_row = pd.DataFrame([row_dict])
            X_row["sector"] = pd.Series([fields.get("sector")], dtype=sector_dtype)

            proba = bundle.classifier.predict(X_row)[0]
            p10_arr = bundle.q10.predict(X_row)
            p50_arr = bundle.q50.predict(X_row)
            p90_arr = bundle.q90.predict(X_row)
            p10_arr, p50_arr, p90_arr = enforce_quantile_order(p10_arr, p50_arr, p90_arr)
            p10, p50, p90 = float(p10_arr[0]), float(p50_arr[0]), float(p90_arr[0])

            pred_idx = int(np.argmax(proba))
            predicted_class = bundle.class_labels[pred_idx]
            class_probs = {label: float(proba[i]) for i, label in enumerate(bundle.class_labels)}

            as_of_ts = pd.Timestamp(fields["as_of_ts"])
            target_ts = target_ts_for(horizon_label, as_of_ts.to_pydatetime())
            last_close = float(fields["last_close"])

            with conn.cursor() as cur:
                cur.execute(
                    """INSERT INTO predictions_log
                           (model_id, symbol, horizon, as_of_ts, target_ts, predicted_class, class_probs,
                            predicted_return_p10, predicted_return_p50, predicted_return_p90,
                            predicted_price_p10, predicted_price_p50, predicted_price_p90, explanation)
                       VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                       ON CONFLICT (model_id, symbol, horizon, as_of_ts) DO NOTHING""",
                    (
                        model_id, symbol, horizon_label, as_of_ts.to_pydatetime(), target_ts,
                        predicted_class, json.dumps(class_probs), p10, p50, p90,
                        last_close * (1 + p10), last_close * (1 + p50), last_close * (1 + p90),
                        # PHAI khop dung shape voi explain_prediction() (model/inference/explain.py) -
                        # backend/frontend doc predictions_log KHONG loc theo model_id (chi lay
                        # as_of_ts moi nhat, xem backend/app/api/predictions.py), nen dong shadow
                        # nay CO THE bi tra ve thay du doan champion that - thieu "sentences" da
                        # gay crash frontend that (PredictionExplanation.tsx doc .sentences.length).
                        json.dumps({"top_features": [], "sentences": [], "corp_action_note": None, "shadow": True}),
                    ),
                )
            conn.commit()
            scored += 1

    return scored
