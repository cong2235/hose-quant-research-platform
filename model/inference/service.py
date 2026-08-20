"""Consumer group: features.<horizon> -> champion model -> predictions_log +
stream predictions. Day la noi duy nhat chay inference that (khong tinh lai
feature - da lam o feature_consumer.py, dam bao train/serve parity)."""

import asyncio
import json
import logging
import os
import time

import numpy as np
import pandas as pd
from psycopg_pool import ConnectionPool

from features.horizons import target_ts_for
from features.schema import enforce_quantile_order
from inference.explain import explain_prediction
from registry.registry import get_champion_row, load_bundle
from streaming.redis_streams import CG_INFERENCE, STREAM_PREDICTIONS, consume_group, features_stream, make_redis_client

log = logging.getLogger(__name__)

_CHAMPION_REFRESH_SEC = 60  # cho phep promote co hieu luc ma khong can restart service
_MESSAGE_TIMEOUT_SEC = 30  # 1 message treo qua lau (vd pool het connection) khong duoc lam ket toan bo consumer


class ChampionCache:
    def __init__(self, horizon: str):
        self._horizon = horizon
        self._bundle = None
        self._model_id: str | None = None
        self._last_check = 0.0

    def get(self, pool: ConnectionPool):
        now = time.monotonic()
        if self._bundle is None or (now - self._last_check) > _CHAMPION_REFRESH_SEC:
            with pool.connection() as conn:
                row = get_champion_row(conn, self._horizon)
            self._last_check = now
            if row is None:
                return None, None
            model_id, artifact_path = row
            if model_id != self._model_id:
                self._bundle = load_bundle(artifact_path)
                self._model_id = model_id
                log.info("da nap champion %s cho horizon %s", model_id, self._horizon)
        return self._model_id, self._bundle


def _row_from_fields(fields: dict, feature_columns: list[str]) -> dict:
    row = {}
    for col in feature_columns:
        v = fields.get(col, "")
        row[col] = float(v) if v not in ("", None) else float("nan")
    return row


async def _process_message(
    r, pool: ConnectionPool, cache: ChampionCache, stream_name: str, horizon_label: str, message_id: str, fields: dict
) -> None:
    model_id, bundle = await asyncio.to_thread(cache.get, pool)
    if bundle is None:
        log.warning("chua co champion cho horizon %s, bo qua", horizon_label)
        await r.xack(stream_name, CG_INFERENCE, message_id)
        return

    symbol = fields["symbol"]
    sector = fields["sector"]
    as_of_ts = pd.Timestamp(fields["as_of_ts"])
    last_close = float(fields["last_close"])

    row_dict = _row_from_fields(fields, bundle.feature_columns)
    X_row = pd.DataFrame([row_dict])
    sector_dtype = pd.CategoricalDtype(categories=bundle.sector_categories)
    X_row["sector"] = pd.Series([sector], dtype=sector_dtype)

    def _predict():
        proba = bundle.classifier.predict(X_row)[0]
        p10 = bundle.q10.predict(X_row)
        p50 = bundle.q50.predict(X_row)
        p90 = bundle.q90.predict(X_row)
        return proba, p10, p50, p90

    proba, p10_arr, p50_arr, p90_arr = await asyncio.to_thread(_predict)
    pred_idx = int(np.argmax(proba))
    predicted_class = bundle.class_labels[pred_idx]
    class_probs = {label: float(proba[i]) for i, label in enumerate(bundle.class_labels)}

    p10_arr, p50_arr, p90_arr = enforce_quantile_order(p10_arr, p50_arr, p90_arr)
    p10, p50, p90 = float(p10_arr[0]), float(p50_arr[0]), float(p90_arr[0])

    explanation = await asyncio.to_thread(
        explain_prediction, bundle.classifier, X_row, bundle.feature_columns, bundle.class_labels, pred_idx, pd.Series(row_dict)
    )

    target_ts = target_ts_for(horizon_label, as_of_ts.to_pydatetime())

    price_p10 = last_close * (1 + p10)
    price_p50 = last_close * (1 + p50)
    price_p90 = last_close * (1 + p90)

    def _persist():
        with pool.connection() as conn, conn.cursor() as cur:
            cur.execute(
                """INSERT INTO predictions_log
                       (model_id, symbol, horizon, as_of_ts, target_ts, predicted_class, class_probs,
                        predicted_return_p10, predicted_return_p50, predicted_return_p90,
                        predicted_price_p10, predicted_price_p50, predicted_price_p90, explanation)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                   ON CONFLICT (model_id, symbol, horizon, as_of_ts) DO NOTHING""",
                (
                    model_id,
                    symbol,
                    horizon_label,
                    as_of_ts,
                    target_ts,
                    predicted_class,
                    json.dumps(class_probs),
                    p10,
                    p50,
                    p90,
                    price_p10,
                    price_p50,
                    price_p90,
                    json.dumps(explanation, ensure_ascii=False),
                ),
            )

    await asyncio.to_thread(_persist)

    stream_payload = {
        "symbol": symbol,
        "horizon": horizon_label,
        "model_id": model_id,
        "as_of_ts": as_of_ts.isoformat(),
        "target_ts": target_ts.isoformat(),
        "predicted_class": predicted_class,
        "prob_up": str(class_probs.get("up", 0.0)),
        "prob_flat": str(class_probs.get("flat", 0.0)),
        "prob_down": str(class_probs.get("down", 0.0)),
        "predicted_return_p10": str(p10),
        "predicted_return_p50": str(p50),
        "predicted_return_p90": str(p90),
        "predicted_price_p10": str(price_p10),
        "predicted_price_p50": str(price_p50),
        "predicted_price_p90": str(price_p90),
        "explanation": json.dumps(explanation, ensure_ascii=False),
    }
    await r.xadd(STREAM_PREDICTIONS, stream_payload)
    await r.xack(stream_name, CG_INFERENCE, message_id)


async def run(redis_url: str, dsn: str, horizon_label: str) -> None:
    r = make_redis_client(redis_url)
    pool = ConnectionPool(dsn, min_size=1, max_size=5, kwargs={"autocommit": True})
    cache = ChampionCache(horizon_label)
    stream_name = features_stream(horizon_label)

    async for message_id, fields in consume_group(r, stream_name, CG_INFERENCE, "inference-1"):
        try:
            await asyncio.wait_for(
                _process_message(r, pool, cache, stream_name, horizon_label, message_id, fields),
                timeout=_MESSAGE_TIMEOUT_SEC,
            )
        except asyncio.TimeoutError:
            log.error("message %s xu ly qua %ss, bo qua vong nay, se retry", message_id, _MESSAGE_TIMEOUT_SEC)
        except Exception:
            log.exception("loi inference cho message %s, khong ack, se retry", message_id)


if __name__ == "__main__":
    from dotenv import load_dotenv

    load_dotenv()
    logging.basicConfig(level=logging.INFO)
    asyncio.run(run(os.environ["REDIS_URL"], os.environ["DATABASE_URL"], os.environ.get("PREDICTION_HORIZON", "3d")))
