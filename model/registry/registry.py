"""Luu/doc ModelBundle (classifier + 3 quantile regressor bundle chung 1 model_id)
va quan ly trang thai champion/challenger/retired trong Postgres."""

import json
import os
from dataclasses import dataclass, field
from datetime import datetime

import lightgbm as lgb
import psycopg


@dataclass
class ModelBundle:
    classifier: lgb.Booster
    q10: lgb.Booster
    q50: lgb.Booster
    q90: lgb.Booster
    feature_columns: list[str]
    categorical_columns: list[str]
    sector_categories: list[str]  # danh sach category co dinh dung luc train - bat buoc de encode giong het luc serve
    class_labels: list[str]  # thu tu lop cua classifier.predict(), vd ['down','flat','up']
    label_config: dict = field(default_factory=dict)  # horizon_label, atr_multiplier


def save_bundle(bundle: ModelBundle, artifact_dir: str) -> None:
    os.makedirs(artifact_dir, exist_ok=True)
    bundle.classifier.save_model(os.path.join(artifact_dir, "classifier.txt"))
    bundle.q10.save_model(os.path.join(artifact_dir, "quantile_p10.txt"))
    bundle.q50.save_model(os.path.join(artifact_dir, "quantile_p50.txt"))
    bundle.q90.save_model(os.path.join(artifact_dir, "quantile_p90.txt"))
    with open(os.path.join(artifact_dir, "feature_schema.json"), "w", encoding="utf-8") as f:
        json.dump(
            {
                "feature_columns": bundle.feature_columns,
                "categorical_columns": bundle.categorical_columns,
                "sector_categories": bundle.sector_categories,
                "class_labels": bundle.class_labels,
                "label_config": bundle.label_config,
            },
            f,
            ensure_ascii=False,
            indent=2,
        )


def load_bundle(artifact_dir: str) -> ModelBundle:
    with open(os.path.join(artifact_dir, "feature_schema.json"), encoding="utf-8") as f:
        schema = json.load(f)
    return ModelBundle(
        classifier=lgb.Booster(model_file=os.path.join(artifact_dir, "classifier.txt")),
        q10=lgb.Booster(model_file=os.path.join(artifact_dir, "quantile_p10.txt")),
        q50=lgb.Booster(model_file=os.path.join(artifact_dir, "quantile_p50.txt")),
        q90=lgb.Booster(model_file=os.path.join(artifact_dir, "quantile_p90.txt")),
        feature_columns=schema["feature_columns"],
        categorical_columns=schema["categorical_columns"],
        sector_categories=schema["sector_categories"],
        class_labels=schema["class_labels"],
        label_config=schema["label_config"],
    )


def register_model(
    conn: psycopg.Connection,
    model_id: str,
    horizon: str,
    train_start: datetime,
    train_end: datetime,
    val_start: datetime,
    val_end: datetime,
    params: dict,
    metrics: dict,
    artifact_path: str,
    status: str = "challenger",
) -> None:
    conn.execute(
        """INSERT INTO model_registry
               (model_id, horizon, train_start, train_end, val_start, val_end, params, metrics, status, artifact_path)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
        (
            model_id,
            horizon,
            train_start,
            train_end,
            val_start,
            val_end,
            json.dumps(params),
            json.dumps(metrics),
            status,
            artifact_path,
        ),
    )
    conn.commit()


def get_champion_row(conn: psycopg.Connection, horizon: str) -> tuple[str, str] | None:
    """Tra ve (model_id, artifact_path) cua champion hien tai cho horizon, hoac None."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT model_id, artifact_path FROM model_registry WHERE horizon = %s AND status = 'champion'",
            (horizon,),
        )
        return cur.fetchone()


def get_champion(conn: psycopg.Connection, horizon: str) -> ModelBundle | None:
    row = get_champion_row(conn, horizon)
    if row is None:
        return None
    _, artifact_path = row
    return load_bundle(artifact_path)


def promote(conn: psycopg.Connection, model_id: str, horizon: str) -> None:
    """Transactional: dung 1 champion/horizon - champion cu (neu co) chuyen thanh retired."""
    with conn.transaction():
        conn.execute(
            "UPDATE model_registry SET status = 'retired' WHERE horizon = %s AND status = 'champion'",
            (horizon,),
        )
        conn.execute("UPDATE model_registry SET status = 'champion' WHERE model_id = %s", (model_id,))


def retire(conn: psycopg.Connection, model_id: str) -> None:
    conn.execute("UPDATE model_registry SET status = 'retired' WHERE model_id = %s", (model_id,))
    conn.commit()
