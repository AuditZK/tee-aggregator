#!/bin/bash
#############################################################################
# Daily Backup - Enclave PostgreSQL Database
#
# Creates a compressed pg_dump of the enclave DB and rotates old backups.
# Runs via crontab at 01:00 UTC (after the 00:00 UTC daily sync).
#
# Setup:
#   crontab -e
#   0 1 * * * /path/to/zero-knowledge-aggregator-go/scripts/backup-db.sh >> /path/to/backups/backup.log 2>&1
#
# Restore:
#   gunzip -c backup_<YYYYMMDD_HHMMSS>.sql.gz | docker exec -i auditzk_postgres_enclave psql -v ON_ERROR_STOP=1 --single-transaction -U enclave_user -d enclave_db
#############################################################################

set -euo pipefail
umask 077

# Configuration
BACKUP_DIR="${HOME}/trackrecord/backups"
CONTAINER="auditzk_postgres_enclave"
DB_NAME="enclave_db"
DB_USER="enclave_user"
RETENTION_DAYS=30
TIMESTAMP=$(date -u +%Y%m%d_%H%M%S)
BACKUP_FILE="${BACKUP_DIR}/backup_${TIMESTAMP}.sql.gz"
PARTIAL_FILE="${BACKUP_FILE}.tmp"

# Create backup directory
mkdir -p "$BACKUP_DIR"

echo "[$(date -u +%Y-%m-%dT%H:%M:%SZ)] Starting backup..."

# Check if container is running
if ! docker ps --format '{{.Names}}' | grep -q "^${CONTAINER}$"; then
  echo "[ERROR] Container ${CONTAINER} is not running"
  exit 1
fi

# The dump lands under a .tmp name and takes the final name only once checked,
# so a dump cut mid-stream never sits among the restorable backups.
trap 'rm -f "$PARTIAL_FILE"' EXIT

if ! docker exec "$CONTAINER" pg_dump -U "$DB_USER" -d "$DB_NAME" \
  --no-owner --no-privileges --clean --if-exists \
  | gzip > "$PARTIAL_FILE"; then
  echo "[ERROR] pg_dump or gzip failed, no backup written"
  exit 1
fi

BACKUP_SIZE=$(stat -c%s "$PARTIAL_FILE" 2>/dev/null || stat -f%z "$PARTIAL_FILE" 2>/dev/null)
if [ "$BACKUP_SIZE" -lt 1000 ]; then
  echo "[ERROR] Backup file too small (${BACKUP_SIZE} bytes), something went wrong"
  exit 1
fi
if ! gzip -t "$PARTIAL_FILE"; then
  echo "[ERROR] Backup archive is corrupt"
  exit 1
fi
if ! gunzip -c "$PARTIAL_FILE" | tail -n 10 | grep -q "PostgreSQL database dump complete"; then
  echo "[ERROR] Backup dump is incomplete"
  exit 1
fi

mv "$PARTIAL_FILE" "$BACKUP_FILE"

echo "[OK] Backup created: ${BACKUP_FILE} ($(du -h "$BACKUP_FILE" | cut -f1))"

# Count tables and rows for verification
TABLE_COUNT=$(docker exec "$CONTAINER" psql -U "$DB_USER" -d "$DB_NAME" -t -c \
  "SELECT count(*) FROM information_schema.tables WHERE table_schema='public';" | tr -d ' ')
SNAPSHOT_COUNT=$(docker exec "$CONTAINER" psql -U "$DB_USER" -d "$DB_NAME" -t -c \
  "SELECT count(*) FROM snapshot_data;" 2>/dev/null | tr -d ' ' || echo "?")
USER_COUNT=$(docker exec "$CONTAINER" psql -U "$DB_USER" -d "$DB_NAME" -t -c \
  "SELECT count(*) FROM users;" 2>/dev/null | tr -d ' ' || echo "?")

echo "[OK] Tables: ${TABLE_COUNT}, Users: ${USER_COUNT}, Snapshots: ${SNAPSHOT_COUNT}"

# Rotate old backups; a .tmp left by a killed run is not a backup
find "$BACKUP_DIR" -name "backup_*.sql.gz.tmp" -mtime +1 -delete
DELETED=0
find "$BACKUP_DIR" -name "backup_*.sql.gz" -mtime +"$RETENTION_DAYS" -delete -print | while read f; do
  DELETED=$((DELETED + 1))
done

TOTAL_BACKUPS=$(find "$BACKUP_DIR" -name "backup_*.sql.gz" | wc -l)
TOTAL_SIZE=$(du -sh "$BACKUP_DIR" 2>/dev/null | cut -f1)

echo "[OK] Retention: ${RETENTION_DAYS} days, Total backups: ${TOTAL_BACKUPS}, Total size: ${TOTAL_SIZE}"
echo "[$(date -u +%Y-%m-%dT%H:%M:%SZ)] Backup complete"
echo "---"
