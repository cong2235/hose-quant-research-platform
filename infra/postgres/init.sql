-- Phase 0: bat extension.
CREATE EXTENSION IF NOT EXISTS timescaledb;

-- Phase 1: schema co ban cho symbols, gia (bars), tin tuc.

CREATE TABLE IF NOT EXISTS symbols (
    symbol      TEXT PRIMARY KEY,
    name        TEXT NOT NULL,
    sector      TEXT NOT NULL,
    exchange    TEXT NOT NULL DEFAULT 'HOSE'
);

CREATE TABLE IF NOT EXISTS bars (
    symbol      TEXT NOT NULL REFERENCES symbols(symbol),
    ts          TIMESTAMPTZ NOT NULL,
    interval    TEXT NOT NULL DEFAULT '1d',
    open        DOUBLE PRECISION NOT NULL,
    high        DOUBLE PRECISION NOT NULL,
    low         DOUBLE PRECISION NOT NULL,
    close       DOUBLE PRECISION NOT NULL,
    volume      BIGINT NOT NULL,
    -- Thong ke vi cau truc tu tick that (chi co khi nguon la DNSESource - xem
    -- ingestion/sources/dnse_source.py; NULL cho bar tu replay/backfill).
    trade_count             INTEGER,
    avg_trade_size          DOUBLE PRECISION,
    intra_bar_volatility    DOUBLE PRECISION,
    order_flow_imbalance    DOUBLE PRECISION,
    quote_spread            DOUBLE PRECISION,
    quote_imbalance         DOUBLE PRECISION,
    PRIMARY KEY (symbol, interval, ts)
);
SELECT create_hypertable('bars', 'ts', if_not_exists => TRUE);

CREATE TABLE IF NOT EXISTS news (
    id              BIGSERIAL PRIMARY KEY,
    url             TEXT NOT NULL UNIQUE,
    source          TEXT NOT NULL,
    title           TEXT NOT NULL,
    body            TEXT,
    published_at    TIMESTAMPTZ,
    crawled_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    sentiment_score DOUBLE PRECISION,
    sentiment_label TEXT CHECK (sentiment_label IN ('positive','negative','neutral')),  -- nhan LLM gan (model/training/sentiment_labeling.py), dung de train classifier E2
    severity        SMALLINT CHECK (severity BETWEEN 1 AND 5)  -- 29/07: muc do anh huong toi gia (1=khong dang ke, 5=rat nghiem trong), LLM gan cung luc voi sentiment_label
);

CREATE TABLE IF NOT EXISTS news_tickers (
    news_id     BIGINT NOT NULL REFERENCES news(id) ON DELETE CASCADE,
    symbol      TEXT NOT NULL REFERENCES symbols(symbol),
    PRIMARY KEY (news_id, symbol)
);

CREATE INDEX IF NOT EXISTS idx_news_published_at ON news (published_at DESC);
CREATE INDEX IF NOT EXISTS idx_bars_symbol_interval_ts ON bars (symbol, interval, ts DESC);

-- Phase 3: su kien doanh nghiep (GDKHQ co tuc/quyen) + model registry.

CREATE TABLE IF NOT EXISTS corporate_actions (
    id              BIGSERIAL PRIMARY KEY,
    symbol          TEXT NOT NULL REFERENCES symbols(symbol),
    event_code      TEXT NOT NULL,           -- 'DIV', 'ISS', ...
    category        TEXT,                    -- 'DIVIDEND', ...
    exright_date    DATE NOT NULL,
    record_date     DATE,
    payout_date     DATE,
    value_per_share DOUBLE PRECISION,        -- co tuc tien mat, VND/CP
    exercise_ratio  DOUBLE PRECISION,        -- ty le phat hanh them / co tuc CP
    fetched_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (symbol, event_code, exright_date)
);
CREATE INDEX IF NOT EXISTS idx_corp_actions_symbol_exright ON corporate_actions (symbol, exright_date);

-- Phase F1 (roadmap D-F): du lieu khoi ngoai - tan suat NGAY (khac bars la phut/ngay),
-- nen tach bang rieng thay vi nhoi vao bars. Lay tu vnstock Trading.price_board() (snapshot
-- hien tai, KHONG phai lich su - ban vnstock==4.0.4 dang dung chua trien khai foreign_trade()
-- lich su cho nguon VCI, da xac nhan thuc te luc code) - vi vay bang nay CHI co du lieu TU
-- LUC bat dau poll (khong backfill duoc qua khu), gan giong DNSE microstructure feature.
CREATE TABLE IF NOT EXISTS foreign_flow (
    symbol          TEXT NOT NULL REFERENCES symbols(symbol),
    trading_date    DATE NOT NULL,
    fr_net_value    DOUBLE PRECISION NOT NULL,  -- foreign_buy_value - foreign_sell_value (VND)
    fr_current_room DOUBLE PRECISION,
    fr_total_room   DOUBLE PRECISION,
    fetched_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (symbol, trading_date)
);

CREATE TABLE IF NOT EXISTS model_registry (
    model_id        TEXT PRIMARY KEY,
    horizon         TEXT NOT NULL,           -- vd '3d'
    trained_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    train_start     TIMESTAMPTZ NOT NULL,
    train_end       TIMESTAMPTZ NOT NULL,
    val_start       TIMESTAMPTZ NOT NULL,
    val_end         TIMESTAMPTZ NOT NULL,
    params          JSONB NOT NULL,
    metrics         JSONB NOT NULL,
    status          TEXT NOT NULL DEFAULT 'challenger' CHECK (status IN ('challenger','champion','retired')),
    artifact_path   TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_model_registry_horizon_status ON model_registry (horizon, status);

-- Phase 4: predictions, nhan thuc te (danh gia model), thong tin cong ty.

CREATE TABLE IF NOT EXISTS predictions_log (
    id                   BIGSERIAL PRIMARY KEY,
    model_id             TEXT NOT NULL REFERENCES model_registry(model_id),
    symbol               TEXT NOT NULL REFERENCES symbols(symbol),
    horizon              TEXT NOT NULL,
    predicted_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    as_of_ts             TIMESTAMPTZ NOT NULL,
    target_ts            TIMESTAMPTZ NOT NULL,
    predicted_class      TEXT NOT NULL,
    class_probs          JSONB NOT NULL,
    predicted_return_p10 DOUBLE PRECISION NOT NULL,
    predicted_return_p50 DOUBLE PRECISION NOT NULL,
    predicted_return_p90 DOUBLE PRECISION NOT NULL,
    predicted_price_p10  DOUBLE PRECISION NOT NULL,
    predicted_price_p50  DOUBLE PRECISION NOT NULL,
    predicted_price_p90  DOUBLE PRECISION NOT NULL,
    explanation          JSONB,
    UNIQUE (model_id, symbol, horizon, as_of_ts)
);
CREATE INDEX IF NOT EXISTS idx_predictions_log_symbol_target_ts ON predictions_log (symbol, target_ts DESC);

CREATE TABLE IF NOT EXISTS label_actuals (
    symbol          TEXT NOT NULL REFERENCES symbols(symbol),
    horizon         TEXT NOT NULL,
    as_of_ts        TIMESTAMPTZ NOT NULL,
    target_ts       TIMESTAMPTZ NOT NULL,
    actual_return   DOUBLE PRECISION,
    actual_class    TEXT,
    computed_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (symbol, horizon, as_of_ts)
);

CREATE TABLE IF NOT EXISTS company_info (
    symbol          TEXT PRIMARY KEY REFERENCES symbols(symbol),
    organ_name      TEXT,
    profile         TEXT,
    listing_date    DATE,
    chairman        TEXT,
    fetched_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Phase 9: paper trading engine (mo phong tu dong tren tin hieu that, khong dat lenh that).
CREATE TABLE IF NOT EXISTS paper_trades (
    id                  BIGSERIAL PRIMARY KEY,
    symbol              TEXT NOT NULL REFERENCES symbols(symbol),
    horizon             TEXT NOT NULL,
    direction           TEXT NOT NULL,              -- 'up' (mua/long) hoac 'down' (ban khong/short)
    entry_ts            TIMESTAMPTZ NOT NULL,
    entry_price         DOUBLE PRECISION NOT NULL,
    entry_confidence    DOUBLE PRECISION NOT NULL,
    entry_return_p10    DOUBLE PRECISION NOT NULL,  -- moc cat lo (return, khong phai gia)
    entry_return_p90    DOUBLE PRECISION NOT NULL,
    bet_amount          DOUBLE PRECISION NOT NULL,
    peak_return         DOUBLE PRECISION NOT NULL DEFAULT 0,  -- lai chua chot cao nhat da dat (huong-dieu-chinh) - dung cho trailing-stop
    status              TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open','closed')),
    exit_ts             TIMESTAMPTZ,
    exit_price          DOUBLE PRECISION,
    exit_reason         TEXT,                       -- 'model_reversed' | 'stop_loss' | 'max_hold_timeout' | 'trailing_stop'
    pnl                 DOUBLE PRECISION,            -- DA TRU phi/thue (xem fee_amount)
    fee_amount          DOUBLE PRECISION NOT NULL DEFAULT 0,  -- phi mua+ban+thue ban da tru khoi pnl, luu rieng de phan tich
    settlement_ts       TIMESTAMPTZ                  -- T+2.5: luc von goc+pnl "ve vi" (xem engine.py::_settlement_ts)
);
CREATE INDEX IF NOT EXISTS idx_paper_trades_symbol_status ON paper_trades (symbol, status);
CREATE INDEX IF NOT EXISTS idx_paper_trades_exit_ts ON paper_trades (exit_ts);
