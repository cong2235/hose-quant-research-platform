"""Entrypoint retrain hang tuan: train challenger tren cua so du lieu moi nhat,
so voi champion hien tai, chi promote neu thang ro (xem challenger_eval.py)."""

import logging
import os
import uuid

import psycopg

from features.horizons import HORIZONS
from registry.registry import get_champion_row, load_bundle, promote, register_model, save_bundle
from training.challenger_eval import evaluate_challenger
from training.dataset import build_dataset, walk_forward_split
from training.train import make_sector_dtype, train_model

log = logging.getLogger(__name__)


def run(
    dsn: str,
    horizon_label: str,
    atr_multiplier: float = 0.5,
    val_days: int | None = None,
    min_improvement: float | None = None,
    registry_root: str | None = None,
    lookback_days: int | None = None,
) -> tuple[str, dict]:
    min_improvement = min_improvement if min_improvement is not None else float(os.environ.get("RETRAIN_MIN_IMPROVEMENT", 0.02))
    registry_root = registry_root or os.environ.get("MODEL_REGISTRY_PATH", "model/registry/models")
    val_days = val_days if val_days is not None else HORIZONS[horizon_label].val_days

    dataset = build_dataset(dsn, horizon_label, lookback_days=lookback_days)
    train_df, val_df = walk_forward_split(dataset, val_days=val_days)
    sector_dtype = make_sector_dtype(dataset)

    challenger_bundle = train_model(train_df, val_df, sector_dtype, horizon_label, atr_multiplier)

    with psycopg.connect(dsn) as conn:
        champion_row = get_champion_row(conn, horizon_label)
        champion_bundle = load_bundle(champion_row[1]) if champion_row is not None else None

        eval_result = evaluate_challenger(champion_bundle, challenger_bundle, val_df, sector_dtype, min_improvement)

        model_id = f"lgb-{horizon_label}-{uuid.uuid4().hex[:8]}"
        artifact_path = os.path.join(registry_root, model_id)
        save_bundle(challenger_bundle, artifact_path)

        register_model(
            conn,
            model_id,
            horizon_label,
            train_df["ts"].min(),
            train_df["ts"].max(),
            val_df["ts"].min(),
            val_df["ts"].max(),
            {"atr_multiplier": atr_multiplier},
            eval_result["challenger_scores"],
            artifact_path,
            status="challenger",
        )

        if eval_result["promote"]:
            promote(conn, model_id, horizon_label)
            log.info("PROMOTED %s (%s): %s", model_id, horizon_label, eval_result["reason"])
        else:
            log.info("challenger %s KHONG duoc promote: %s", model_id, eval_result["reason"])

    return model_id, eval_result


if __name__ == "__main__":
    from dotenv import load_dotenv

    load_dotenv()
    logging.basicConfig(level=logging.INFO)
    _lookback_raw = os.environ.get("RETRAIN_LOOKBACK_DAYS")
    run(
        os.environ["DATABASE_URL"],
        os.environ.get("PREDICTION_HORIZON", "3d"),
        lookback_days=int(_lookback_raw) if _lookback_raw else None,
    )
