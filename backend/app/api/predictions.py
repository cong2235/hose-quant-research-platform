import json

from fastapi import APIRouter, Query, Request

router = APIRouter()


@router.get("/predictions/latest")
async def get_latest_predictions(
    request: Request,
    symbols: str = Query(..., description="Danh sach ma cach nhau boi dau phay, vd MWG,VCB,ACB"),
    horizon: str = "3d",
):
    """Du doan gan nhat + gia dong cua gan nhat cho nhieu ma cung luc - dung cho
    watchlist strip (tranh phai goi /api/predictions/{symbol} rieng cho tung ma)."""
    symbol_list = [s.strip().upper() for s in symbols.split(",") if s.strip()]
    if not symbol_list:
        return []

    pool = request.app.state.db_pool.pool
    async with pool.connection() as conn, conn.cursor() as cur:
        await cur.execute(
            """SELECT DISTINCT ON (p.symbol)
                      p.symbol, p.as_of_ts, p.predicted_class, p.predicted_return_p50,
                      (SELECT b.close FROM bars b
                       WHERE b.symbol = p.symbol AND b.interval = %s
                       ORDER BY b.ts DESC LIMIT 1) AS last_close
               FROM predictions_log p
               WHERE p.symbol = ANY(%s) AND p.horizon = %s
               ORDER BY p.symbol, p.as_of_ts DESC""",
            (
                {"3d": "1d", "15m": "1m"}.get(horizon, "1d"),
                symbol_list,
                horizon,
            ),
        )
        rows = await cur.fetchall()

    return [
        {
            "symbol": r[0],
            "as_of_ts": r[1].isoformat(),
            "predicted_class": r[2],
            "predicted_return_p50": r[3],
            "last_close": r[4],
        }
        for r in rows
    ]


@router.get("/predictions/opportunities")
async def get_opportunities(
    request: Request,
    horizon: str = "15m",
    direction: str = Query("up", pattern="^(up|down)$"),
    min_confidence: float = Query(0.6, ge=0.0, le=1.0),
    limit: int = Query(20, le=100),
):
    """Xep hang co hoi giao dich: lay du doan MOI NHAT cho MOI ma, chi giu ma co
    huong du doan khop `direction` va do tin cay (xac suat cua chinh lop du doan)
    >= nguong, sap xep giam dan theo do tin cay. Da doi chieu thuc te qua
    label_actuals: nguong tin cay >=0.6 -> accuracy that ~71%, >=0.8 -> ~89% (model
    calibrate tot - xac suat tu bao kha khop voi ty le dung thuc te), nen loc theo
    nguong nay co y nghia thuc chat, khong phai chi so ao."""
    pool = request.app.state.db_pool.pool
    async with pool.connection() as conn, conn.cursor() as cur:
        await cur.execute(
            """SELECT symbol, as_of_ts, target_ts, predicted_class, confidence,
                      predicted_return_p10, predicted_return_p50, predicted_return_p90,
                      predicted_price_p10, predicted_price_p50, predicted_price_p90
               FROM (
                   SELECT DISTINCT ON (p.symbol)
                          p.symbol, p.as_of_ts, p.target_ts, p.predicted_class,
                          (p.class_probs ->> p.predicted_class)::float AS confidence,
                          p.predicted_return_p10, p.predicted_return_p50, p.predicted_return_p90,
                          p.predicted_price_p10, p.predicted_price_p50, p.predicted_price_p90
                   FROM predictions_log p
                   WHERE p.horizon = %s
                   ORDER BY p.symbol, p.as_of_ts DESC
               ) latest
               WHERE predicted_class = %s AND confidence >= %s
               ORDER BY confidence DESC
               LIMIT %s""",
            (horizon, direction, min_confidence, limit),
        )
        rows = await cur.fetchall()

    return [
        {
            "symbol": r[0],
            "as_of_ts": r[1].isoformat(),
            "target_ts": r[2].isoformat(),
            "predicted_class": r[3],
            "confidence": r[4],
            "predicted_return_p10": r[5],
            "predicted_return_p50": r[6],
            "predicted_return_p90": r[7],
            "predicted_price_p10": r[8],
            "predicted_price_p50": r[9],
            "predicted_price_p90": r[10],
        }
        for r in rows
    ]


@router.get("/predictions/{symbol}/accuracy")
async def get_prediction_accuracy(
    symbol: str,
    request: Request,
    horizon: str = "3d",
    limit: int = Query(50, le=500),
):
    """% du doan dung huong (predicted_class == actual_class) trong `limit` lan
    du doan gan nhat DA CO ket qua thuc te (label_actuals, dien boi scheduler)."""
    pool = request.app.state.db_pool.pool
    async with pool.connection() as conn, conn.cursor() as cur:
        await cur.execute(
            """SELECT p.predicted_class, a.actual_class
               FROM predictions_log p
               JOIN label_actuals a
                   ON a.symbol = p.symbol AND a.horizon = p.horizon AND a.as_of_ts = p.as_of_ts
               WHERE p.symbol = %s AND p.horizon = %s
               ORDER BY p.as_of_ts DESC LIMIT %s""",
            (symbol.upper(), horizon, limit),
        )
        rows = await cur.fetchall()

    total = len(rows)
    correct = sum(1 for predicted, actual in rows if predicted == actual)
    return {
        "total": total,
        "correct": correct,
        "accuracy": (correct / total) if total > 0 else None,
    }


@router.get("/predictions/{symbol}")
async def get_predictions(
    symbol: str,
    request: Request,
    horizon: str = "3d",
    limit: int = Query(20, le=200),
):
    pool = request.app.state.db_pool.pool
    async with pool.connection() as conn, conn.cursor() as cur:
        await cur.execute(
            """SELECT as_of_ts, target_ts, predicted_class, class_probs,
                      predicted_return_p10, predicted_return_p50, predicted_return_p90,
                      predicted_price_p10, predicted_price_p50, predicted_price_p90, explanation
               FROM predictions_log
               WHERE symbol = %s AND horizon = %s
               ORDER BY as_of_ts DESC LIMIT %s""",
            (symbol.upper(), horizon, limit),
        )
        rows = await cur.fetchall()

    rows.reverse()
    return [
        {
            "as_of_ts": r[0].isoformat(),
            "target_ts": r[1].isoformat(),
            "predicted_class": r[2],
            "class_probs": r[3],
            "predicted_return_p10": r[4],
            "predicted_return_p50": r[5],
            "predicted_return_p90": r[6],
            "predicted_price_p10": r[7],
            "predicted_price_p50": r[8],
            "predicted_price_p90": r[9],
            "explanation": r[10],
        }
        for r in rows
    ]
