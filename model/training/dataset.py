"""Ghep bars + news + corporate_actions cho toan bo ma thanh 1 dataset train/val,
dung chung build_feature_frame() (pipeline.py) va compute_labels() (labeling.py)."""

from datetime import datetime, timedelta, timezone

import pandas as pd
import psycopg

from features.corporate_actions import load_events
from features.horizons import HORIZONS
from features.pipeline import build_feature_frame
from features.relative_strength import sector_aggregate
from training.labeling import compute_labels

# ma noi bo cua tung yeu to vi mo -> key dung trong build_feature_frame(macro_bars=...)
# (xem ingestion/sources/macro_source.py::MACRO_SYMBOLS)
_MACRO_KEYS = {"XAUUSD": "gold", "WTI": "oil", "USDVND": "usdvnd"}


_BAR_COLUMNS = [
    "ts", "open", "high", "low", "close", "volume",
    "trade_count", "avg_trade_size", "intra_bar_volatility", "order_flow_imbalance",
    "quote_spread", "quote_imbalance",
]

# Cot microstructure chi co gia tri tu DNSE (NULL cho bar backfill/replay) - vi phan
# lon la NULL, psycopg tra ve None lam pandas suy dtype "object" thay vi float64, khien
# LightGBM tu choi voi "pandas dtypes must be int, float or bool". Ep kieu tuong minh.
_MICROSTRUCTURE_COLUMNS = [
    "trade_count", "avg_trade_size", "intra_bar_volatility", "order_flow_imbalance",
    "quote_spread", "quote_imbalance",
]


def _load_bars(conn: psycopg.Connection, symbol: str, interval: str, since: datetime | None = None) -> pd.DataFrame:
    with conn.cursor() as cur:
        if since is not None:
            cur.execute(
                f"""SELECT {", ".join(_BAR_COLUMNS)} FROM bars
                   WHERE symbol = %s AND interval = %s AND ts >= %s ORDER BY ts""",
                (symbol, interval, since),
            )
        else:
            cur.execute(
                f"""SELECT {", ".join(_BAR_COLUMNS)} FROM bars
                   WHERE symbol = %s AND interval = %s ORDER BY ts""",
                (symbol, interval),
            )
        rows = cur.fetchall()
    df = pd.DataFrame(rows, columns=_BAR_COLUMNS)
    df["ts"] = pd.to_datetime(df["ts"], utc=True)
    for col in _MICROSTRUCTURE_COLUMNS:
        df[col] = df[col].astype("float64")
    return df


def _load_news(conn: psycopg.Connection, symbol: str) -> pd.DataFrame:
    with conn.cursor() as cur:
        cur.execute(
            """SELECT n.published_at AS ts, n.sentiment_score
               FROM news n JOIN news_tickers nt ON nt.news_id = n.id
               WHERE nt.symbol = %s AND n.published_at IS NOT NULL ORDER BY n.published_at""",
            (symbol,),
        )
        rows = cur.fetchall()
    df = pd.DataFrame(rows, columns=["ts", "sentiment_score"])
    if not df.empty:
        df["ts"] = pd.to_datetime(df["ts"], utc=True)
    return df


def _load_symbols(conn: psycopg.Connection) -> list[tuple[str, str]]:
    with conn.cursor() as cur:
        cur.execute("SELECT symbol, sector FROM symbols WHERE sector NOT IN ('index', 'macro')")
        return cur.fetchall()


def _load_exchanges(conn: psycopg.Connection) -> dict[str, str]:
    with conn.cursor() as cur:
        cur.execute("SELECT symbol, exchange FROM symbols")
        return dict(cur.fetchall())


def _load_macro_bars(conn: psycopg.Connection) -> dict[str, pd.DataFrame]:
    """Yeu to vi mo LUON o daily (xem macro_source.py) - dung chung cho moi horizon,
    build_feature_frame() se tu ffill ve dung granularity cua bars_df."""
    return {key: _load_bars(conn, macro_symbol, "1d") for macro_symbol, key in _MACRO_KEYS.items()}


def _load_foreign_flow(conn: psycopg.Connection, symbol: str) -> pd.DataFrame:
    """Phase F1 - xem ingestion/sources/vnstock_source.py::poll_foreign_flow. Chi co du
    lieu tu luc bat dau poll (khong backfill duoc lich su), phan lon dataset train se
    rong/NaN cho toi khi tich luy du du lieu - da chap nhan trong plan Phase F1."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT trading_date, fr_net_value FROM foreign_flow WHERE symbol = %s ORDER BY trading_date",
            (symbol,),
        )
        rows = cur.fetchall()
    return pd.DataFrame(rows, columns=["trading_date", "fr_net_value"])


def _load_mistake_flags(conn: psycopg.Connection, horizon_label: str) -> pd.DataFrame:
    """Doi chieu du doan da tung dua ra khi con "song" (predictions_log) voi ket qua
    thuc te (label_actuals, cham theo dung cong thuc ATR-relative - xem scheduler.py)
    - tra ve symbol, ts, was_mistake (True neu predicted_class != actual_class). Dung
    de tang trong so training cho dung dong model tung du doan SAI (xem
    train.py::train_classifier) - phan lon lich su backfill truoc khi co model song
    se KHONG co dong nao o day (mac dinh was_mistake=False khi merge o build_dataset)."""
    with conn.cursor() as cur:
        cur.execute(
            """SELECT p.symbol, p.as_of_ts, (p.predicted_class != a.actual_class) AS was_mistake
               FROM predictions_log p
               JOIN label_actuals a
                   ON a.symbol = p.symbol AND a.horizon = p.horizon AND a.as_of_ts = p.as_of_ts
               WHERE p.horizon = %s""",
            (horizon_label,),
        )
        rows = cur.fetchall()
    df = pd.DataFrame(rows, columns=["symbol", "ts", "was_mistake"])
    if not df.empty:
        df["ts"] = pd.to_datetime(df["ts"], utc=True)
    return df


_ROLLING_WARMUP_DAYS = 3  # dem cho cac feature rolling (ma_20, macd, atr...) can du bar lam am truoc moc cat


def build_dataset(dsn: str, horizon_label: str, lookback_days: int | None = None) -> pd.DataFrame:
    """Tra ve 1 DataFrame gop toan bo ma: cot ts, symbol, sector, FEATURE_COLUMNS, label, forward_return.
    horizon_label: khoa trong HORIZONS (vd '3d', '15m') - quyet dinh interval bar nao duoc
    dung va so bar/cua so nhin truoc GDKHQ tuong ung.
    lookback_days: None (mac dinh) = dung TOAN BO lich su nhu truoc gio. Neu dat, chi load
    bar tu (now - lookback_days - _ROLLING_WARMUP_DAYS) tro di - dung de thu nghiem retrain
    tren cua so gan day (vd danh gia gia thuyet "du lieu cu lam loang tin hieu"), CHUA phai
    hanh vi mac dinh cua job retrain hang tuan (xem scheduler.py::_job_retrain, khong truyen
    tham so nay). Luu y: phai > HORIZONS[horizon_label].val_days, neu khong walk_forward_split
    se khong con du lieu train (val se nuot het).
    Cac dong thieu feature (dau chuoi, chua du window) hoac thieu label (cuoi chuoi,
    chua co gia tuong lai) se con NaN - loai bo o buoc train."""
    spec = HORIZONS[horizon_label]
    since = None
    if lookback_days is not None:
        since = datetime.now(timezone.utc) - timedelta(days=lookback_days + _ROLLING_WARMUP_DAYS)

    with psycopg.connect(dsn) as conn:
        symbol_sector = _load_symbols(conn)
        sector_of = dict(symbol_sector)
        exchange_of = _load_exchanges(conn)

        bars_by_symbol = {symbol: _load_bars(conn, symbol, spec.interval, since) for symbol, _ in symbol_sector}
        index_bars = _load_bars(conn, "VNINDEX", spec.interval, since)
        corp_actions_by_symbol = {symbol: load_events(conn, symbol) for symbol, _ in symbol_sector}
        news_by_symbol = {symbol: _load_news(conn, symbol) for symbol, _ in symbol_sector}
        macro_bars = _load_macro_bars(conn)

        return_wide = pd.DataFrame(
            {s: b.set_index("ts")["close"].pct_change(5) for s, b in bars_by_symbol.items()}
        )
        volume_z_wide = pd.DataFrame(
            {
                s: (b.set_index("ts")["volume"] - b.set_index("ts")["volume"].rolling(20).mean())
                / b.set_index("ts")["volume"].rolling(20).std()
                for s, b in bars_by_symbol.items()
            }
        )
        sector_return_wide = sector_aggregate(return_wide, sector_of)
        sector_volume_wide = sector_aggregate(volume_z_wide, sector_of)

        frames = []
        for symbol, sector in symbol_sector:
            bars = bars_by_symbol[symbol]
            if len(bars) < 30:
                continue
            feat = build_feature_frame(
                bars_df=bars,
                sector=sector,
                index_bars_df=index_bars,
                sector_return_wide=sector_return_wide,
                sector_volume_zscore_wide=sector_volume_wide,
                sector_of=sector_of,
                symbol=symbol,
                news_df=news_by_symbol[symbol],
                corp_actions_df=corp_actions_by_symbol[symbol],
                corp_action_lookahead=spec.corp_action_lookahead,
                macro_bars=macro_bars,
                exchange=exchange_of.get(symbol, "HOSE"),
                foreign_flow_df=_load_foreign_flow(conn, symbol),
            )
            labels = compute_labels(bars, corp_actions_by_symbol[symbol], spec.bars)
            merged = feat.merge(labels[["ts", "target_ts", "forward_return", "label"]], on="ts", how="left")
            merged["symbol"] = symbol

            # Loc nen "chet" (volume=0, khong co giao dich that xay ra tai nen do - dac
            # biet pho bien o nen phut cho ma thanh khoan thap) - cac feature/nhan tinh
            # tren nen nay khong mang thong tin gi moi.
            volume_by_ts = bars.set_index("ts")["volume"]
            merged = merged[merged["ts"].map(volume_by_ts).fillna(0) > 0]

            # Lay mau KHONG CHONG LAP theo do dai horizon: nhan (label) la loi nhuan ky
            # vong spec.bars nen ke tiep - 2 dong lien tiep (lech 1 nen) co cua so nhan
            # chong lap toi (spec.bars-1)/spec.bars (vd horizon 15m: 14/15 = 93% chong
            # lap). Train tren MOI nen se lam dataset phinh to (da gay treo may luc retrain
            # 15m thuc te) ma khong them nhieu thong tin doc lap thuc su - chi giu 1 dong
            # moi spec.bars dong (theo thu tu ts da sap xep tang dan) de giam chong lap +
            # giam kich thuoc dataset dang ke, khong doi gi o duong serve/du doan song
            # (feature_consumer.py van tinh feature cho MOI nen den, chi dataset TRAIN
            # moi ap dung sampling nay).
            merged = merged.iloc[:: spec.bars].reset_index(drop=True)

            frames.append(merged)

        result = pd.concat(frames, ignore_index=True)
        mistake_flags = _load_mistake_flags(conn, horizon_label)
        result = result.merge(mistake_flags, on=["symbol", "ts"], how="left")
        result["was_mistake"] = result["was_mistake"].fillna(False)
        return result


def walk_forward_split(dataset: pd.DataFrame, val_days: int = 60) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Chia train/val theo thoi gian (khong random split) de tranh leakage:
    val la val_days ngay gan nhat co du label, train la phan con lai truoc do."""
    labeled = dataset.dropna(subset=["label"])
    cutoff = labeled["ts"].max() - pd.Timedelta(days=val_days)
    train = labeled[labeled["ts"] <= cutoff]
    val = labeled[labeled["ts"] > cutoff]
    return train, val
