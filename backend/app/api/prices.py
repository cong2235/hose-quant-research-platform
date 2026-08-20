from fastapi import APIRouter, Query, Request

router = APIRouter()


@router.get("/prices/{symbol}")
async def get_prices(
    symbol: str,
    request: Request,
    interval: str = "1d",
    limit: int = Query(300, le=2000),
):
    pool = request.app.state.db_pool.pool
    async with pool.connection() as conn, conn.cursor() as cur:
        await cur.execute(
            """SELECT ts, open, high, low, close, volume FROM bars
               WHERE symbol = %s AND interval = %s
               ORDER BY ts DESC LIMIT %s""",
            (symbol.upper(), interval, limit),
        )
        rows = await cur.fetchall()

    rows.reverse()
    return [
        {
            "time": r[0].isoformat(),
            "open": r[1],
            "high": r[2],
            "low": r[3],
            "close": r[4],
            "volume": r[5],
        }
        for r in rows
    ]
