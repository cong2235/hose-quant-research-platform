#!/bin/bash
# Kiem tra nhanh tinh trang he thong + model + paper trading tren server production.
# Cach dung: bash infra/scripts/check_status.sh   (chay tu thu muc goc du an)

set -euo pipefail
cd "$(dirname "$0")/../.."
source infra/ops.env.local

SSH="ssh -i $SSH_KEY -o ConnectTimeout=10 $SSH_USER@$SSH_HOST"

echo "=== Container status ==="
$SSH "docker ps --format 'table {{.Names}}\t{{.Status}}'"

PSQL="docker exec stockdata-timescaledb psql -U $POSTGRES_USER -d $POSTGRES_DB -t"

echo
echo "=== Model dang la champion ==="
$SSH "$PSQL -c \"SELECT model_id, horizon, trained_at, metrics->>'macro_f1' AS macro_f1 FROM model_registry WHERE status='champion';\""

echo
echo "=== Do chinh xac theo confidence (15m) ==="
$SSH "$PSQL -c \"
SELECT
  CASE WHEN (p.class_probs->>p.predicted_class)::float >= 0.8 THEN '>=0.8'
       WHEN (p.class_probs->>p.predicted_class)::float >= 0.6 THEN '0.6-0.8'
       ELSE '<0.6' END AS conf_bucket,
  COUNT(*) AS n,
  ROUND(AVG(CASE WHEN p.predicted_class = l.actual_class THEN 1 ELSE 0 END)::numeric, 4) AS accuracy
FROM predictions_log p
JOIN label_actuals l ON l.symbol=p.symbol AND l.horizon=p.horizon AND l.as_of_ts=p.as_of_ts
WHERE l.actual_class IS NOT NULL AND p.horizon='15m'
GROUP BY conf_bucket ORDER BY conf_bucket;
\""

echo
echo "=== Paper trading PnL tong hop ==="
$SSH "$PSQL -c \"
SELECT status, COUNT(*) AS n,
  ROUND(SUM(pnl)::numeric,0) AS total_pnl_vnd,
  ROUND(AVG(CASE WHEN pnl>0 THEN 1 ELSE 0 END)::numeric,4) AS win_rate,
  ROUND(SUM(fee_amount)::numeric,0) AS total_fees_vnd
FROM paper_trades GROUP BY status;
\""
