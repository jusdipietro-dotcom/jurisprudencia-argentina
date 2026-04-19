#!/bin/bash
# JurisArgentina - Update script (full sources)
# Usage: update_all.sh [saij|csjn|caba|juba|scba|pjn|mendoza|santafe|tucuman|all]

# NO usar set -e: run_scraper captura rc manualmente y queremos seguir con la
# siguiente fuente aunque una falle.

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

# Heartbeat con detalles extendidos (exit_code, tail del log, fuente especifica)
# Uso: heartbeat_finished <fuente> <exit_code> <log_tmp_file>
heartbeat_finished() {
    local fuente="$1"
    local exit_code="$2"
    local log_file="$3"
    local status="finished"
    if [ "$exit_code" != "0" ]; then status="failed"; fi
    # Tail 30 lineas + escape para JSON (sacar comillas dobles y saltos raros)
    local tail_log=""
    if [ -f "$log_file" ]; then
        tail_log=$(tail -30 "$log_file" | tr -d '\r' | sed 's/"/'"'"'/g' | sed ':a;N;$!ba;s/\n/\\n/g')
    fi
    PGPASSWORD="${DB_PASSWORD}" psql -h "${DB_HOST:-siteai-db}" -p "${DB_PORT:-5432}" \
        -U "${DB_USER:-postgres}" -d "${DB_NAME:-jurisprudencia}" \
        -c "INSERT INTO import_stats (fuente, started_at, mode, details) VALUES ('scraper-${fuente}', NOW(), '${MODE_FLAG}', jsonb_build_object('status', '${status}', 'exit_code', ${exit_code}, 'log_tail', \$\$${tail_log}\$\$))" \
        > /dev/null 2>&1 || echo "[WARN] heartbeat_finished SQL fail"
}

# Runner que captura exit_code y publica heartbeat con tail del log
# Acepta args extra opcional como $4..N para flags especificos por scraper
run_scraper() {
    local fuente="$1"
    local dir="$2"
    local script="$3"
    shift 3
    local extra_args="$@"
    local log_tmp="/tmp/scraper-${fuente}-$$.log"
    echo "[$(date '+%H:%M:%S')] ${fuente} update starting..."
    cd "$dir"
    # Si hay extra_args, usarlos sin MODE_FLAG (ya incluyen su propio modo)
    if [ -n "$extra_args" ]; then
        python "$script" $extra_args > "$log_tmp" 2>&1
    else
        python "$script" $MODE_FLAG > "$log_tmp" 2>&1
    fi
    local rc=$?
    cat "$log_tmp"
    heartbeat_finished "$fuente" "$rc" "$log_tmp"
    rm -f "$log_tmp"
    echo "[$(date '+%H:%M:%S')] ${fuente} done (exit=${rc})."
}

heartbeat "starting"

# SAIJ: si SAIJ_DATE_FROM seteado, hacer backfill explicito (e.g. 2020/01 a hoy).
# De lo contrario, modo normal (--update incremental).
run_saij() {
    if [ -n "$SAIJ_DATE_FROM" ]; then
        local saij_to="${SAIJ_DATE_TO:-$(date '+%Y/%m')}"
        run_scraper "saij" /app/scrapers/saij scraper_saij.py --full --date-from "$SAIJ_DATE_FROM" --date-to "$saij_to"
    else
        run_scraper "saij" /app/scrapers/saij scraper_saij.py
    fi
}
# SCBA: si SCBA_DATE_FROM seteado, backfill explicito
run_scba_backfill() {
    if [ -n "$SCBA_DATE_FROM" ]; then
        local scba_to="${SCBA_DATE_TO:-$(date '+%Y/%m/%d')}"
        run_scraper "scba" /app/scrapers/scba scraper_scba.py --full --date-from "$SCBA_DATE_FROM" --date-to "$scba_to"
    else
        run_scraper "scba" /app/scrapers/scba scraper_scba.py
    fi
}
run_csjn()    { run_scraper "csjn"    /app/scrapers/csjn         scraper_csjn.py; }
run_caba()    { run_scraper "caba"    /app/scrapers/caba         scraper_caba.py; }
run_juba()    { run_scraper "juba"    /app/scrapers/juba         scraper_juba.py; }
run_scba()    { run_scba_backfill; }
run_pjn()     { run_scraper "pjn"     /app/scrapers/pjn          scraper_pjn.py; }
run_mendoza() { run_scraper "mendoza" /app/scrapers/provinciales scraper_mendoza.py; }
run_santafe() { run_scraper "santafe" /app/scrapers/provinciales scraper_santafe.py; }
run_tucuman() { run_scraper "tucuman" /app/scrapers/provinciales scraper_tucuman.py; }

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
        # PARALELO: lanza todos los scrapers simultaneamente en background.
        # Cada scraper mantiene su propio REQUEST_DELAY — no aumentamos la carga
        # POR SITIO, solo en paralelo contra sitios DISTINTOS.
        # Baja tiempo total de ~sum(X) a max(X).
        echo "[$(date '+%H:%M:%S')] Lanzando 9 scrapers en paralelo (background)..."
        run_saij    &
        run_csjn    &
        run_caba    &
        run_juba    &
        run_scba    &
        run_pjn     &
        run_mendoza &
        run_santafe &
        run_tucuman &
        wait
        echo "[$(date '+%H:%M:%S')] Todos los scrapers terminaron."
        ;;
    all-sequential)
        # Fallback: modo viejo secuencial, por si la paralelizacion satura CPU/RAM.
        run_saij; run_csjn; run_caba; run_juba; run_scba; run_pjn; run_mendoza; run_santafe; run_tucuman
        ;;
    *) echo "Unknown source: $SOURCE. Use: saij|csjn|caba|juba|scba|pjn|mendoza|santafe|tucuman|provinciales|all" ;;
esac

echo "[$(date '+%H:%M:%S')] Update complete."
