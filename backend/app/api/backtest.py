"""Mo phong (paper trading) tren du lieu LICH SU DA CO KET QUA THAT (predictions_log
+ label_actuals) - khong dat lenh that, chi tinh toan lai/lo neu DA theo dung tin
hieu he thong dua ra. Dung de danh gia chien luoc TRUOC khi dung tien that."""

from fastapi import APIRouter, Query, Request

router = APIRouter()


_DEFAULT_ROUNDTRIP_FEE_PCT = 0.0015 + 0.0015 + 0.001  # mua+ban+thue TNCN ban - xem paper_trading/config.py


@router.get("/backtest/paper-trading")
async def backtest_paper_trading(
    request: Request,
    horizon: str = "15m",
    min_confidence: float = Query(0.6, ge=0.0, le=1.0),
    starting_capital: float = Query(100_000_000, gt=0),
    bet_amount: float = Query(2_000_000, gt=0),
    roundtrip_fee_pct: float = Query(_DEFAULT_ROUNDTRIP_FEE_PCT, ge=0.0),
):
    """Voi MOI du doan da co ket qua that (label_actuals), neu predicted_class la
    'up' hoac 'down' (bo qua 'flat' - khong co tin hieu giao dich) VA do tin cay
    (xac suat cua chinh lop du doan) >= nguong: "dau tu" dung bet_amount theo huong
    do (up=mua/long, down=ban khong/short). Lai/lo = bet_amount * loi nhuan thuc te
    (dao dau neu short) TRU phi round-trip (mua+ban+thue ban - roundtrip_fee_pct,
    mac dinh khop config.py cua paper trading engine that). Moi lenh doc lap, KHONG
    gioi han tong von kha dung (da xac nhan voi nguoi dung - de don gian, khong mo
    phong xung dot von khi nhieu lenh trung thoi diem). "Penalty" cho lenh thua CHINH
    LA khoan lo thuc te, khong cong them phat rieng.

    LUU Y quan trong: du doan lich su den tu NHIEU phien ban model khac nhau qua
    thoi gian (model da duoc retrain/promote nhieu lan) - day la mo phong "neu ban
    da theo dung tin hieu he thong thuc te tung dua ra", KHONG phai hieu suat rieng
    cua champion hien tai."""
    pool = request.app.state.db_pool.pool
    async with pool.connection() as conn, conn.cursor() as cur:
        await cur.execute(
            """SELECT p.as_of_ts, p.predicted_class,
                      (p.class_probs ->> p.predicted_class)::float AS confidence,
                      a.actual_return
               FROM predictions_log p
               JOIN label_actuals a
                   ON a.symbol = p.symbol AND a.horizon = p.horizon AND a.as_of_ts = p.as_of_ts
               WHERE p.horizon = %s AND p.predicted_class IN ('up', 'down')
               ORDER BY p.as_of_ts ASC""",
            (horizon,),
        )
        rows = await cur.fetchall()

    daily: dict[str, dict] = {}
    total_trades = 0
    total_wins = 0
    total_pnl = 0.0

    for as_of_ts, predicted_class, confidence, actual_return in rows:
        if confidence is None or confidence < min_confidence or actual_return is None:
            continue
        direction = 1 if predicted_class == "up" else -1
        pnl = bet_amount * float(actual_return) * direction - bet_amount * roundtrip_fee_pct

        day_key = as_of_ts.date().isoformat()
        d = daily.setdefault(day_key, {"trades": 0, "wins": 0, "losses": 0, "pnl": 0.0})
        d["trades"] += 1
        d["pnl"] += pnl
        if pnl > 0:
            d["wins"] += 1
            total_wins += 1
        else:
            d["losses"] += 1
        total_trades += 1
        total_pnl += pnl

    daily_list = []
    running_capital = starting_capital
    for day_key in sorted(daily.keys()):
        d = daily[day_key]
        running_capital += d["pnl"]
        daily_list.append({
            "date": day_key,
            "trades": d["trades"],
            "wins": d["wins"],
            "losses": d["losses"],
            "day_pnl": d["pnl"],
            "capital_after": running_capital,
        })

    final_capital = starting_capital + total_pnl
    return {
        "horizon": horizon,
        "min_confidence": min_confidence,
        "bet_amount": bet_amount,
        "roundtrip_fee_pct": roundtrip_fee_pct,
        "starting_capital": starting_capital,
        "final_capital": final_capital,
        "total_trades": total_trades,
        "total_wins": total_wins,
        "total_losses": total_trades - total_wins,
        "win_rate": (total_wins / total_trades) if total_trades > 0 else None,
        "total_pnl": total_pnl,
        "return_pct": (total_pnl / starting_capital) if starting_capital > 0 else None,
        "daily": daily_list,
    }


@router.get("/backtest/live-summary")
async def backtest_live_summary(
    request: Request,
    horizon: str = "15m",
    period: str = Query("day", pattern="^(day|week)$"),
    starting_capital: float = Query(100_000_000, gt=0),
):
    """Thong ke KET QUA THAT tu paper trading engine dang chay tu dong (khong phai
    tinh lai tren du lieu lich su nhu /backtest/paper-trading) - group cac lenh DA
    DONG theo ngay hoac tuan cua exit_ts. Xem paper_trading/engine.py cho quy tac
    mo/giu/thoat lenh (chi chong lenh khi tin cay cao hon, cat lo theo p10/p90 luc
    vao lenh, thoat khi model doi chieu quan diem)."""
    pool = request.app.state.db_pool.pool
    date_trunc_unit = "week" if period == "week" else "day"
    async with pool.connection() as conn, conn.cursor() as cur:
        await cur.execute(
            """SELECT date_trunc(%s, exit_ts) AS period_start,
                      count(*) AS trades,
                      sum(case when pnl > 0 then 1 else 0 end) AS wins,
                      sum(case when pnl <= 0 then 1 else 0 end) AS losses,
                      sum(pnl) AS period_pnl
               FROM paper_trades
               WHERE horizon = %s AND status = 'closed'
               GROUP BY period_start ORDER BY period_start""",
            (date_trunc_unit, horizon),
        )
        rows = await cur.fetchall()

        await cur.execute(
            """SELECT exit_reason, count(*) FROM paper_trades
               WHERE horizon = %s AND status = 'closed' GROUP BY exit_reason""",
            (horizon,),
        )
        exit_reason_rows = await cur.fetchall()

        # So sanh voi buy-and-hold VNINDEX cung ky - dung nen NGAY (bar '1d' chinh thuc,
        # KHONG phai nen phut) nen co the tre 1 ngay so voi thoi diem "hom nay" neu backfill
        # ngay chua chay - chap nhan duoc o muc do don gian hoa Phase A, khong anh huong ket
        # luan tong the qua nhieu ngay/tuan.
        await cur.execute(
            """SELECT min(entry_ts), max(exit_ts) FROM paper_trades
               WHERE horizon = %s AND status = 'closed'""",
            (horizon,),
        )
        period_start_ts, period_end_ts = await cur.fetchone()
        benchmark_return_pct = None
        if period_start_ts is not None and period_end_ts is not None:
            await cur.execute(
                """SELECT close FROM bars WHERE symbol = 'VNINDEX' AND interval = '1d'
                   AND ts <= %s ORDER BY ts DESC LIMIT 1""",
                (period_start_ts,),
            )
            start_row = await cur.fetchone()
            await cur.execute(
                """SELECT close FROM bars WHERE symbol = 'VNINDEX' AND interval = '1d'
                   AND ts <= %s ORDER BY ts DESC LIMIT 1""",
                (period_end_ts,),
            )
            end_row = await cur.fetchone()
            if start_row and end_row and start_row[0]:
                benchmark_return_pct = end_row[0] / start_row[0] - 1

    daily_list = []
    running_capital = starting_capital
    total_trades = 0
    total_wins = 0
    total_pnl = 0.0
    for period_start, trades, wins, losses, period_pnl in rows:
        period_pnl = float(period_pnl or 0.0)
        running_capital += period_pnl
        total_trades += trades
        total_wins += wins
        total_pnl += period_pnl
        daily_list.append({
            "date": period_start.date().isoformat(),
            "trades": trades,
            "wins": wins,
            "losses": losses,
            "day_pnl": period_pnl,
            "capital_after": running_capital,
        })

    return {
        "horizon": horizon,
        "period": period,
        "starting_capital": starting_capital,
        "final_capital": starting_capital + total_pnl,
        "total_trades": total_trades,
        "total_wins": total_wins,
        "total_losses": total_trades - total_wins,
        "win_rate": (total_wins / total_trades) if total_trades > 0 else None,
        "total_pnl": total_pnl,
        "return_pct": (total_pnl / starting_capital) if starting_capital > 0 else None,
        "benchmark_return_pct": benchmark_return_pct,
        "daily": daily_list,
        "exit_reasons": {reason: count for reason, count in exit_reason_rows},
    }


@router.get("/backtest/live-by-symbol")
async def backtest_live_by_symbol(request: Request, horizon: str = "15m"):
    """Ty le thang/thua va lai/lo theo TUNG ma cua paper trading engine - giup thay
    ma nao dang cho tin hieu tot/te nhat, sap xep giam dan theo lai/lo."""
    pool = request.app.state.db_pool.pool
    async with pool.connection() as conn, conn.cursor() as cur:
        await cur.execute(
            """SELECT symbol, count(*) AS trades,
                      sum(case when pnl > 0 then 1 else 0 end) AS wins,
                      sum(pnl) AS symbol_pnl
               FROM paper_trades
               WHERE horizon = %s AND status = 'closed'
               GROUP BY symbol ORDER BY symbol_pnl DESC""",
            (horizon,),
        )
        rows = await cur.fetchall()
    return [
        {
            "symbol": r[0],
            "trades": r[1],
            "wins": r[2],
            "losses": r[1] - r[2],
            "win_rate": (r[2] / r[1]) if r[1] > 0 else None,
            "pnl": float(r[3] or 0.0),
        }
        for r in rows
    ]


@router.get("/backtest/live-positions")
async def backtest_live_positions(request: Request, horizon: str = "15m"):
    """Danh sach vi the DANG MO hien tai cua paper trading engine."""
    pool = request.app.state.db_pool.pool
    async with pool.connection() as conn, conn.cursor() as cur:
        await cur.execute(
            """SELECT symbol, direction, entry_ts, entry_price, entry_confidence, bet_amount
               FROM paper_trades WHERE horizon = %s AND status = 'open'
               ORDER BY entry_ts DESC""",
            (horizon,),
        )
        rows = await cur.fetchall()
    return [
        {
            "symbol": r[0],
            "direction": r[1],
            "entry_ts": r[2].isoformat(),
            "entry_price": r[3],
            "entry_confidence": r[4],
            "bet_amount": r[5],
        }
        for r in rows
    ]
