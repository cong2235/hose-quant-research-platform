from fastapi import APIRouter, Request

router = APIRouter()


@router.get("/sectors")
async def get_sectors(request: Request):
    pool = request.app.state.db_pool.pool
    async with pool.connection() as conn, conn.cursor() as cur:
        await cur.execute(
            """SELECT sector, array_agg(symbol ORDER BY symbol) AS symbols
               FROM symbols WHERE sector NOT IN ('index', 'macro') GROUP BY sector ORDER BY sector"""
        )
        rows = await cur.fetchall()

    return [{"sector": r[0], "symbols": r[1]} for r in rows]
