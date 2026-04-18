#!/bin/bash
# JurisArgentina - Update script (full sources)
# Usage: update_all.sh [saij|csjn|caba|juba|scba|pjn|mendoza|santafe|tucuman|all]

set -e

DB_HOST="${DB_HOST:-siteai-db}"
DB_PORT="${DB_PORT:-5432}"

export PYTHONUNBUFFERED=1

SOURCE="${1:-all}"
# MODE: --update (default) o --full (backfill historico). Set MODE=full para primera corrida.
MODE_FLAG="--${MODE:-update}"
DATE=$(date '+%Y-%m-%d %H:%M:%S')

echo "============================================================"
echo "[$DATE] JurisArgentina update: $SOURCE (mode=$MODE_FLAG)"
echo "============================================================"

# Heartbeat SQL: registrar arranque para diagnostico (sin acceso a logs)
# Schema: fuente/started_at/mode/details. Status va dentro de details (JSONB).
heartbeat() {
    local status="$1"
    PGPASSWORD="${DB_PASSWORD}" psql -h "${DB_HOST:-siteai-db}" -p "${DB_PORT:-5432}" \
        -U "${DB_USER:-postgres}" -d "${DB_NAME:-jurisprudencia}" \
        -c "INSERT INTO import_stats (fuente, started_at, mode, details) VALUES ('wrapper-${SOURCE}', NOW(), '${MODE_FLAG}', jsonb_build_object('status', '${status}'))" \
        > /dev/null 2>&1 || echo "[WARN] heartbeat SQL fail (psql or DB issue)"
}

heartbeat "starting"

run_saij() {
    echo "[$(date '+%H:%M:%S')] SAIJ update starting..."
    cd /app/scrapers/saij
    python scraper_saij.py $MODE_FLAG || echo "[WARN] SAIJ failed"
    echo "[$(date '+%H:%M:%S')] SAIJ done."
}

run_csjn() {
    echo "[$(date '+%H:%M:%S')] CSJN update starting..."
    cd /app/scrapers/csjn
    python scraper_csjn.py $MODE_FLAG || echo "[WARN] CSJN failed"
    echo "[$(date '+%H:%M:%S')] CSJN done."
}

run_caba() {
    echo "[$(date '+%H:%M:%S')] CABA update starting..."
    cd /app/scrapers/caba
    python scraper_caba.py $MODE_FLAG || echo "[WARN] CABA failed"
    echo "[$(date '+%H:%M:%S')] CABA done."
}

run_juba() {
    echo "[$(date '+%H:%M:%S')] JUBA update starting..."
    cd /app/scrapers/juba
    python scraper_juba.py $MODE_FLAG || echo "[WARN] JUBA failed"
    echo "[$(date '+%H:%M:%S')] JUBA done."
}

run_scba() {
    echo "[$(date '+%H:%M:%S')] SCBA update starting..."
    cd /app/scrapers/scba
    python scraper_scba.py $MODE_FLAG || echo "[WARN] SCBA failed"
    echo "[$(date '+%H:%M:%S')] SCBA done."
}

run_pjn() {
    echo "[$(date '+%H:%M:%S')] PJN update starting..."
    cd /app/scrapers/pjn
    python scraper_pjn.py $MODE_FLAG || echo "[WARN] PJN failed"
    echo "[$(date '+%H:%M:%S')] PJN done."
}

run_mendoza() {
    echo "[$(date '+%H:%M:%S')] Mendoza update starting..."
    cd /app/scrapers/provinciales
    python scraper_mendoza.py $MODE_FLAG || echo "[WARN] Mendoza failed"
    echo "[$(date '+%H:%M:%S')] Mendoza done."
}

run_santafe() {
    echo "[$(date '+%H:%M:%S')] Santa Fe update starting..."
    cd /app/scrapers/provinciales
    python scraper_santafe.py $MODE_FLAG || echo "[WARN] Santa Fe failed"
    echo "[$(date '+%H:%M:%S')] Santa Fe done."
}

run_tucuman() {
    echo "[$(date '+%H:%M:%S')] Tucuman update starting..."
    cd /app/scrapers/provinciales
    python scraper_tucuman.py $MODE_FLAG || echo "[WARN] Tucuman failed"
    echo "[$(date '+%H:%M:%S')] Tucuman done."
}

case "$SOURCE" in
    saij)    run_saij ;;
    csjn)    run_csjn ;;
    caba)    run_caba ;;
    juba)    run_juba ;;
    scba)    run_scba ;;
    pjn)     run_pjn ;;
    mendoza) run_mendoza ;;
    santafe) run_santafe ;;
    tucuman) run_tucuman ;;
    provinciales)
        run_mendoza
        run_santafe
        run_tucuman
        ;;
    all)
        run_saij
        run_csjn
        run_caba
        run_juba
        run_scba
        run_pjn
        run_mendoza
        run_santafe
        run_tucuman
        ;;
    *) echo "Unknown source: $SOURCE. Use: saij|csjn|caba|juba|scba|pjn|mendoza|santafe|tucuman|provinciales|all" ;;
esac

echo "[$(date '+%H:%M:%S')] Update complete."
