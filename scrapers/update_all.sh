#!/bin/bash
# JurisArgentina - Update script
# Usage: update_all.sh [saij|csjn|caba|juba|all]

set -e

DB_HOST="${DB_HOST:-jurisprudencia-db}"
DB_PORT="${DB_PORT:-5432}"

export PYTHONUNBUFFERED=1

SOURCE="${1:-all}"
DATE=$(date '+%Y-%m-%d %H:%M:%S')

echo "============================================================"
echo "[$DATE] JurisArgentina update: $SOURCE"
echo "============================================================"

run_saij() {
    echo "[$(date '+%H:%M:%S')] SAIJ update starting..."
    cd /app/scrapers/saij
    python scraper_saij.py --update || echo "[WARN] SAIJ update failed"
    echo "[$(date '+%H:%M:%S')] SAIJ update done."
}

run_csjn() {
    echo "[$(date '+%H:%M:%S')] CSJN update starting..."
    cd /app/scrapers/csjn
    python scraper_csjn.py --update || echo "[WARN] CSJN update failed"
    echo "[$(date '+%H:%M:%S')] CSJN update done."
}

run_caba() {
    echo "[$(date '+%H:%M:%S')] CABA update starting..."
    cd /app/scrapers/caba
    python scraper_caba.py --update || echo "[WARN] CABA update failed"
    echo "[$(date '+%H:%M:%S')] CABA update done."
}

run_juba() {
    echo "[$(date '+%H:%M:%S')] JUBA update starting..."
    cd /app/scrapers/juba
    python scraper_juba.py --update || echo "[WARN] JUBA update failed"
    echo "[$(date '+%H:%M:%S')] JUBA update done."
}

case "$SOURCE" in
    saij) run_saij ;;
    csjn) run_csjn ;;
    caba) run_caba ;;
    juba) run_juba ;;
    all)
        run_saij
        run_csjn
        run_caba
        run_juba
        ;;
    *) echo "Unknown source: $SOURCE. Use: saij|csjn|caba|juba|all" ;;
esac

echo "[$(date '+%H:%M:%S')] Update complete."
