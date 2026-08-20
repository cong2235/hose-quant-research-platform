"""Vong lap dieu phoi cac job dinh ky: crawl tin tuc hang ngay, refresh corporate
actions hang ngay, fill label_actuals hang gio, retrain hang tuan. Chi dieu phoi
thoi diem chay - logic thuc te nam trong tung module da co san."""

import asyncio
import logging
import os
from datetime import datetime, timedelta

import pandas as pd
import psycopg

from features.horizons import HORIZONS

log = logging.getLogger(__name__)


async def _job_crawl_news(dsn: str, redis_url: str) -> None:
    from news.crawler import run_once

    try:
        n = await run_once(redis_url, dsn)
        log.info("crawl tin tuc: da publish %d tin", n)
    except Exception:
        log.exception("loi crawl tin tuc")


async def _job_corporate_actions(dsn: str, symbols: list[str]) -> None:
    from jobs.corporate_actions_job import run as run_corp_actions

    try:
        await asyncio.to_thread(run_corp_actions, dsn, symbols)
    except Exception:
        log.exception("loi refresh corporate actions")


async def _job_macro(dsn: str) -> None:
    from sources.macro_source import refresh_macro_latest

    try:
        await asyncio.to_thread(refresh_macro_latest, dsn)
        log.info("da refresh du lieu vi mo (vang/dau/ty gia)")
    except Exception:
        log.exception("loi refresh du lieu vi mo")


async def _job_daily_bars(dsn: str, redis_url: str, symbols: list[str]) -> None:
    """Phase 6 (30/07): thay the ReplaySource (du lieu phat lai) cho nen ngay bang
    nguon that qua vnstock - xem ghi chu vnstock_source.py::poll_daily_bars va
    docker-compose.prod.yml::ingestion. Cung nhom cadence voi corp actions/vi mo."""
    from sources.vnstock_source import poll_daily_bars

    try:
        n = await asyncio.to_thread(poll_daily_bars, dsn, redis_url, symbols)
        log.info("da poll nen ngay that cho %d ma", n)
    except Exception:
        log.exception("loi poll nen ngay")


# Phase: theo doi song song challenger lgb-3d-a532c7b1 (30/07, train tren 50 ngay du
# lieu ngay THAT dau tien sau khi thay ReplaySource - xem vnstock_source.py::poll_daily_bars)
# vs champion hien tai - khong du promote qua nguong 2% do tap val qua nho (7 ngay) luc
# danh gia, nhung muon tich luy du doan song song tren du lieu song moi ngay de so sanh
# that qua vai tuan thay vi chi dua vao 1 lan danh gia tren val nho. KHONG anh huong giao
# dich that (xem docstring shadow_score.py) - chi ghi predictions_log de doi chieu sau.
_SHADOW_CHALLENGER_MODEL_ID = "lgb-3d-a532c7b1"
_SHADOW_CHALLENGER_HORIZON = "3d"


async def _job_shadow_challenger(dsn: str, redis_url: str) -> None:
    from inference.shadow_score import run_shadow_scoring

    try:
        n = await asyncio.to_thread(
            run_shadow_scoring, dsn, redis_url, _SHADOW_CHALLENGER_HORIZON, _SHADOW_CHALLENGER_MODEL_ID
        )
        log.info("da cham shadow challenger %s cho %d ma", _SHADOW_CHALLENGER_MODEL_ID, n)
    except Exception:
        log.exception("loi cham shadow challenger")


async def _job_foreign_flow(dsn: str, symbols: list[str]) -> None:
    """Phase F1: snapshot khoi ngoai 1 lan/ngay (price_board, KHONG phai lich su -
    xem ghi chu vnstock_source.py::poll_foreign_flow). Cung nhom cadence voi corporate
    actions/vi mo vi ca 3 deu la du lieu tan suat ngay, it thay doi trong phien."""
    from sources.vnstock_source import poll_foreign_flow

    try:
        n = await asyncio.to_thread(poll_foreign_flow, dsn, symbols)
        log.info("da poll khoi ngoai cho %d ma", n)
    except Exception:
        log.exception("loi poll du lieu khoi ngoai")


# PHAI khop atr_multiplier mac dinh dung trong training/labeling.py va
# training/retrain_job.py - actual_class duoc cham theo DUNG cong thuc model
# duoc train de du doan (nguong ATR-relative), khong phai % co dinh. Dung %
# co dinh (vd 0.5%) se cham sai chuan: ATR nen phut thuc te chi ~0.1-0.35%/gia,
# nguong 0.5% se gan nhu luon cham "flat" bat ke model du doan gi.
_ATR_MULTIPLIER = 0.5


async def _job_label_actuals(dsn: str, horizon_label: str) -> None:
    """Dien label_actuals cho cac du doan da qua target_ts, dung de theo doi
    do chinh xac thuc te va lam du lieu cho challenger_eval sau nay. Dung LAI
    compute_labels() (cung ham training dung) de dam bao actual_class duoc
    cham theo dung cong thuc nhan luc train - khong tu tinh threshold rieng."""
    from features.corporate_actions import load_events
    from training.labeling import compute_labels

    spec = HORIZONS[horizon_label]
    try:
        with psycopg.connect(dsn) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """SELECT DISTINCT p.symbol, p.as_of_ts
                       FROM predictions_log p
                       LEFT JOIN label_actuals a
                           ON a.symbol = p.symbol AND a.horizon = p.horizon AND a.as_of_ts = p.as_of_ts
                       WHERE p.horizon = %s AND p.target_ts <= now() AND a.symbol IS NULL""",
                    (horizon_label,),
                )
                pending = cur.fetchall()

            by_symbol: dict[str, list] = {}
            for symbol, as_of_ts in pending:
                by_symbol.setdefault(symbol, []).append(as_of_ts)

            total_filled = 0
            for symbol, as_of_list in by_symbol.items():
                with conn.cursor() as cur:
                    cur.execute(
                        """SELECT ts, open, high, low, close, volume FROM bars
                           WHERE symbol = %s AND interval = %s ORDER BY ts""",
                        (symbol, spec.interval),
                    )
                    rows = cur.fetchall()
                if not rows:
                    continue
                bars_df = pd.DataFrame(rows, columns=["ts", "open", "high", "low", "close", "volume"])
                corp_actions_df = load_events(conn, symbol)
                labels_df = compute_labels(bars_df, corp_actions_df, spec.bars, _ATR_MULTIPLIER)
                labels_by_ts = labels_df.set_index("ts")

                for as_of_ts in as_of_list:
                    if as_of_ts not in labels_by_ts.index:
                        continue
                    row = labels_by_ts.loc[as_of_ts]
                    if pd.isna(row["label"]):
                        continue
                    with conn.cursor() as cur:
                        cur.execute(
                            """INSERT INTO label_actuals (symbol, horizon, as_of_ts, target_ts, actual_return, actual_class)
                               VALUES (%s,%s,%s,%s,%s,%s)
                               ON CONFLICT (symbol, horizon, as_of_ts) DO NOTHING""",
                            (symbol, horizon_label, as_of_ts, row["target_ts"], float(row["forward_return"]), row["label"]),
                        )
                    conn.commit()
                    total_filled += 1
            if total_filled:
                log.info("da dien label_actuals cho %d du doan (horizon=%s)", total_filled, horizon_label)
    except Exception:
        log.exception("loi fill label_actuals cho horizon %s", horizon_label)


async def _job_retrain(dsn: str, horizon_label: str) -> None:
    from training.retrain_job import run as run_retrain

    try:
        model_id, result = await asyncio.to_thread(run_retrain, dsn, horizon_label)
        log.info("retrain xong (%s): %s promote=%s ly do=%s", horizon_label, model_id, result["promote"], result["reason"])
    except Exception:
        log.exception("loi retrain horizon %s", horizon_label)
        # F2: retrain that bai tung gay OOM crash-loop production (xem _load_last_weekly)
        # - canh bao NGAY, khong doi job kiem tra dinh ky.
        from notify import send_alert

        await send_alert(f"🔴 Retrain THAT BAI cho horizon {horizon_label} - xem log scheduler de biet chi tiet.")


# F2: nguong % (tuyet doi, khong phai tuong doi) giua macro_f1 cua champion luc train
# (baseline "backtest") va accuracy live do thuc te tu predictions_log+label_actuals
# gan day - vuot qua nguong nay coi la "lech dang ke", can canh bao. Metric khac ban
# chat (macro_f1 vs accuracy tho) nhung dung lam proxy don gian, chap nhan duoc o quy
# mo hien tai (xem plan Phase F2).
_ALERT_MIN_ACCURACY_DROP_PCT = float(os.environ.get("ALERT_MIN_ACCURACY_DROP_PCT", "0.10"))
_ALERT_LOOKBACK_DAYS = int(os.environ.get("ALERT_LOOKBACK_DAYS", "3"))


async def _job_check_alerts(dsn: str) -> None:
    """F2 dieu kien canh bao chinh: hieu suat live lech xa 'backtest' (macro_f1 cua
    champion luc train). Chay 1 lan/ngay, cung nhom voi cac job hang ngay khac."""
    from notify import send_alert

    try:
        with psycopg.connect(dsn) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT horizon, metrics->>'macro_f1' FROM model_registry WHERE status = 'champion'")
                champions = {horizon: float(f1) for horizon, f1 in cur.fetchall() if f1 is not None}

            for horizon_label, baseline_f1 in champions.items():
                with conn.cursor() as cur:
                    cur.execute(
                        """SELECT avg(CASE WHEN p.predicted_class = l.actual_class THEN 1.0 ELSE 0.0 END)
                           FROM predictions_log p
                           JOIN label_actuals l
                               ON l.symbol = p.symbol AND l.horizon = p.horizon AND l.as_of_ts = p.as_of_ts
                           WHERE p.horizon = %s AND l.actual_class IS NOT NULL
                                 AND p.predicted_at >= now() - %s::interval""",
                        (horizon_label, f"{_ALERT_LOOKBACK_DAYS} days"),
                    )
                    row = cur.fetchone()
                live_accuracy = row[0] if row else None
                if live_accuracy is None:
                    continue
                if live_accuracy < baseline_f1 - _ALERT_MIN_ACCURACY_DROP_PCT:
                    await send_alert(
                        f"⚠️ Horizon {horizon_label}: accuracy live {_ALERT_LOOKBACK_DAYS} ngay gan nhat "
                        f"({live_accuracy:.1%}) thap hon macro_f1 luc train champion ({baseline_f1:.1%}) "
                        f"qua {_ALERT_MIN_ACCURACY_DROP_PCT:.0%} - co the dang lech xa backtest."
                    )
    except Exception:
        log.exception("loi kiem tra canh bao lech hieu suat live vs backtest")


async def _job_strategy_report(dsn: str) -> None:
    """29/07: bao cao + danh gia dinh ky cac chien luoc paper-trading dang chay song
    song (vd 15m von 100tr vs 3d von 10tr). Tu phat hien horizon qua DISTINCT thay vi
    hard-code, tu mo rong neu sau nay them chien luoc khac. Danh gia rule-based don gian
    (KHONG goi them LLM - tranh phu thuoc router khong on dinh cho 1 job tu dong)."""
    from notify import send_alert

    try:
        with psycopg.connect(dsn) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT DISTINCT horizon FROM paper_trades ORDER BY horizon")
                horizons = [r[0] for r in cur.fetchall()]
            if not horizons:
                return

            with conn.cursor() as cur:
                cur.execute("SELECT horizon, metrics->>'macro_f1' FROM model_registry WHERE status = 'champion'")
                champion_f1 = {h: float(f1) for h, f1 in cur.fetchall() if f1 is not None}

            lines = ["📊 Bao cao chien luoc paper-trading hang ngay:"]
            for horizon_label in horizons:
                with conn.cursor() as cur:
                    cur.execute(
                        """SELECT count(*), COALESCE(sum(pnl), 0),
                                  COALESCE(avg(CASE WHEN pnl > 0 THEN 1.0 ELSE 0.0 END), 0)
                           FROM paper_trades WHERE horizon = %s AND status = 'closed'""",
                        (horizon_label,),
                    )
                    n_trades, total_pnl, win_rate = cur.fetchone()

                    # Von rong thay doi so voi luc bat dau (KHONG phai available_cash
                    # tuyet doi - scheduler khong biet STARTING_CAPITAL rieng cua tung
                    # horizon, chi tinh phan von dang "ket" trong lenh mo/cho settlement
                    # tru di phan da settle - am nghia la dang co von bi khoa/lo rong).
                    cur.execute(
                        """SELECT
                               - COALESCE(sum(CASE WHEN status = 'open' THEN bet_amount ELSE 0 END), 0)
                               - COALESCE(sum(CASE WHEN status = 'closed' AND COALESCE(settlement_ts, exit_ts) > now()
                                               THEN bet_amount ELSE 0 END), 0)
                               + COALESCE(sum(CASE WHEN status = 'closed' AND COALESCE(settlement_ts, exit_ts) <= now()
                                               THEN pnl ELSE 0 END), 0)
                           FROM paper_trades WHERE horizon = %s""",
                        (horizon_label,),
                    )
                    net_cash_delta = float(cur.fetchone()[0])

                if n_trades == 0:
                    continue

                if total_pnl > 0 and win_rate >= 0.45:
                    verdict = "✅ tich cuc"
                elif total_pnl < 0 or win_rate < 0.35:
                    verdict = "🔴 can than trong, chua thay edge ro rang"
                else:
                    verdict = "🟡 trung tinh, can them du lieu"

                baseline = champion_f1.get(horizon_label)
                baseline_str = f", macro_f1 champion={baseline:.1%}" if baseline is not None else ""
                lines.append(
                    f"- {horizon_label}: {n_trades} lenh, win rate {win_rate:.1%}, "
                    f"PnL={total_pnl:,.0f}d, von rong thay doi={net_cash_delta:,.0f}d{baseline_str} -> {verdict}"
                )

            if len(lines) > 1:
                await send_alert("\n".join(lines))
    except Exception:
        log.exception("loi tao bao cao chien luoc")


_NEWS_VALIDATION_MIN_PAIRS = 10  # duoi nguong nay, he so tuong quan qua nhieu (khong bao cao)


async def _job_validate_news_sentiment(dsn: str) -> None:
    """Validate model sentiment/severity (E2) BANG GIA THAT - khac voi kiem tra "model
    co tu nhat quan khong" (vd vai cau test tay), day do dung dieu quan trong nhat: tin
    duoc cham diem cao (huong*severity) co thuc su khien gia di dung chieu trong nhung
    ngay sau khong. Recompute diem bang model HIEN TAI cho moi cap (tin, ma) - KHONG
    dung cot news.sentiment_score da luu san, vi cot do co the da tinh boi 1 phien ban
    model cu hon (hoac fallback tu dien) luc crawl, khong phan anh dung model dang co."""
    from features.calendar import add_trading_days
    from news.sentiment import score as sentiment_score
    from notify import send_alert

    try:
        with psycopg.connect(dsn) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """SELECT n.title, n.body, n.published_at, nt.symbol
                       FROM news n JOIN news_tickers nt ON nt.news_id = n.id
                       WHERE n.published_at IS NOT NULL
                             AND n.published_at <= now() - interval '4 days'"""
                )
                rows = cur.fetchall()

            pairs: list[tuple[float, float]] = []
            for title, body, published_at, symbol in rows:
                s = sentiment_score(f"{title} {body or ''}")
                target_ts = add_trading_days(published_at, 3)

                with conn.cursor() as cur:
                    cur.execute(
                        """SELECT close FROM bars WHERE symbol = %s AND interval = '1d' AND ts <= %s
                           ORDER BY ts DESC LIMIT 1""",
                        (symbol, published_at),
                    )
                    before = cur.fetchone()
                    cur.execute(
                        """SELECT close FROM bars WHERE symbol = %s AND interval = '1d' AND ts >= %s
                           ORDER BY ts ASC LIMIT 1""",
                        (symbol, target_ts),
                    )
                    after = cur.fetchone()
                if not before or not after or not before[0]:
                    continue
                pairs.append((s, after[0] / before[0] - 1))

        if len(pairs) < _NEWS_VALIDATION_MIN_PAIRS:
            log.info(
                "chua du du lieu de validate sentiment vs gia that (%d cap, can >= %d)",
                len(pairs), _NEWS_VALIDATION_MIN_PAIRS,
            )
            return

        import numpy as np

        scores = np.array([p[0] for p in pairs])
        returns = np.array([p[1] for p in pairs])
        corr = float(np.corrcoef(scores, returns)[0, 1]) if scores.std() > 0 else 0.0

        if corr > 0.15:
            verdict = "✅ tuong quan DUONG - tin diem cao co xu huong khien gia di dung chieu"
        elif corr < -0.15:
            verdict = "🔴 tuong quan AM - dang hien nguoc, can xem lai (co the model dang hieu SAI chieu)"
        else:
            verdict = "🟡 chua ro tuong quan, can them du lieu (mau con nho)"

        await send_alert(
            f"📰 Validate sentiment vs gia that (3 ngay sau tin): {len(pairs)} cap tin+gia, "
            f"he so tuong quan Pearson={corr:.3f} -> {verdict}"
        )
    except Exception:
        log.exception("loi validate sentiment vs gia that")


def _load_last_weekly(dsn: str) -> datetime | None:
    # last_weekly chi luu trong RAM se ve None moi lan scheduler restart, khien
    # retrain (ton nhieu RAM/CPU) bi kich hoat lai NGAY LAP TUC thay vi doi du 7
    # ngay - da xac nhan thuc te day la nguyen nhan chinh gay OOM sau 1 lan restart
    # trung voi retrain thu cong. Seed lai tu lan trained_at gan nhat trong DB.
    try:
        with psycopg.connect(dsn) as conn:
            row = conn.execute("SELECT max(trained_at) FROM model_registry").fetchone()
        return row[0].replace(tzinfo=None) if row and row[0] is not None else None
    except Exception:
        log.exception("khong doc duoc lan retrain gan nhat, coi nhu chua tung retrain")
        return None


async def run(dsn: str, redis_url: str, symbols: list[str]) -> None:
    last_news = None
    last_daily = None
    last_weekly = await asyncio.to_thread(_load_last_weekly, dsn)

    while True:
        now = datetime.utcnow()

        # job hang gio: fill label_actuals - cho tat ca horizon dang chay song song
        for horizon_label in HORIZONS:
            await _job_label_actuals(dsn, horizon_label)

        # Phase G2 (29/07): crawl tin tuc moi 30 phut (giam tu 2 gio) - giam do tre toi
        # da xuong 30 phut, khong ton tai nguyen dang ke (chi vai HTTP request nhe,
        # khac han retrain) - tan suat rieng, nhanh hon corp actions/retrain vi tin tuc
        # thi truong cap nhat lien tuc trong ngay.
        if last_news is None or (now - last_news) >= timedelta(minutes=30):
            await _job_crawl_news(dsn, redis_url)
            last_news = now

        # job hang ngay: corporate actions + vi mo (vang/dau/ty gia)
        if last_daily is None or (now - last_daily) >= timedelta(days=1):
            await _job_daily_bars(dsn, redis_url, symbols)
            await _job_shadow_challenger(dsn, redis_url)
            await _job_corporate_actions(dsn, symbols)
            await _job_macro(dsn)
            await _job_foreign_flow(dsn, symbols)
            await _job_check_alerts(dsn)
            await _job_strategy_report(dsn)
            await _job_validate_news_sentiment(dsn)
            last_daily = now

        # job hang tuan: retrain - cho tat ca horizon
        if last_weekly is None or (now - last_weekly) >= timedelta(days=7):
            for horizon_label in HORIZONS:
                await _job_retrain(dsn, horizon_label)
            last_weekly = now

        # kiem tra lai moi 5 phut (khong phai moi gio) - bat buoc cho horizon 15m:
        # du doan phut co the resolve (target_ts qua) chi sau 15 phut, kiem tra
        # moi gio se lam badge accuracy tren UI "trong rong" hang chuc phut sau
        # khi du lieu that ra da co san. Cac gate hang ngay/tuan van dung dung
        # nguong rieng (timedelta), khong bi anh huong boi vong lap ngan hon.
        await asyncio.sleep(300)


if __name__ == "__main__":
    from dotenv import load_dotenv

    load_dotenv()
    logging.basicConfig(level=logging.INFO)

    import sys

    sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "ingestion"))
    from sources.vnstock_source import load_sectors_config

    cfg = load_sectors_config(os.path.join(os.path.dirname(__file__), "..", "ingestion", "config", "sectors.yaml"))
    all_symbols = [t for sector in cfg["sectors"].values() for t in sector["tickers"]]

    asyncio.run(
        run(
            os.environ["DATABASE_URL"],
            os.environ["REDIS_URL"],
            all_symbols,
        )
    )
