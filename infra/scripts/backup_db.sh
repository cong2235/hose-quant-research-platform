#!/bin/bash
# Backup Postgres hang dem - chay qua cron tren host EC2 (khong phai trong container)
# Cau hinh: 0 2 * * * /path/to/backup_db.sh >> /var/log/stockdata-backup.log 2>&1

set -euo pipefail
BACKUP_DIR="/home/ubuntu/backups"
KEEP_DAYS=7

mkdir -p "$BACKUP_DIR"
TIMESTAMP=$(date +%Y%m%d_%H%M%S)

docker exec stockdata-timescaledb pg_dump -U "${POSTGRES_USER:-stockapp}" "${POSTGRES_DB:-stockdata}" \
  | gzip > "$BACKUP_DIR/stockdata_${TIMESTAMP}.sql.gz"

find "$BACKUP_DIR" -name "stockdata_*.sql.gz" -mtime "+${KEEP_DAYS}" -delete

echo "Backup xong: stockdata_${TIMESTAMP}.sql.gz"
