#!/bin/bash
# JurisArgentina Scraper Container Entrypoint

# HEARTBEAT INMEDIATO: registrar que el container arrancó (diagnostico)
# Schema real: fuente/started_at/mode/details (details es JSONB, incluye status + metadata)
PGPASSWORD="${DB_PASSWORD}" psql -h "${DB_HOST:-siteai-db}" -p "${DB_PORT:-5432}" \
    -U "${DB_USER:-postgres}" -d "${DB_NAME:-jurisprudencia}" \
    -c "INSERT INTO import_stats (fuente, started_at, mode, details) VALUES ('container-entrypoint', NOW(), 'startup', jsonb_build_object('status', 'alive', 'run_on_startup', '${RUN_ON_STARTUP:-not-set}', 'env_mode', '${MODE:-not-set}'))" \
    > /dev/null 2>&1 || echo "[FATAL] heartbeat psql fail - DB no alcanzable o psql no instalado"

echo "============================================================"
echo "JurisArgentina Auto-Updater"
echo "Started at: $(date)"
echo "DB: ${DB_HOST}:${DB_PORT}/${DB_NAME:-jurisprudencia}"
echo "============================================================"
echo ""
echo "Cron schedule (UTC):"
echo "  SAIJ     - Daily 06:00 (03:00 ART)"
echo "  CSJN     - Daily 07:00 (04:00 ART)"
echo "  CABA     - Daily 07:30 (04:30 ART)"
echo "  JUBA     - Weekly Sun 08:00"
echo "  SCBA     - Weekly Mon 08:30"
echo "  PJN      - Weekly Tue 09:00"
echo "  Mendoza  - Weekly Wed 09:30"
echo "  SantaFe  - Weekly Thu 10:00"
echo "  Tucuman  - Weekly Fri 10:30"
echo ""

# Set ALL environment variables for cron (cron doesn't inherit env)
printenv > /etc/environment

# Wrapper que sources env antes de correr scrapers
cat > /app/run_with_env.sh << 'WRAPPER'
#!/bin/bash
set -a
source /etc/environment
set +a
exec /app/update_all.sh "$@"
WRAPPER
chmod +x /app/run_with_env.sh

# Crontab — PRIORIDAD: BA + CABA (diarios). Otras fuentes con menor frecuencia.
# IMPORTANTE: usar crontab del usuario (no /etc/cron.d/) para evitar requerir campo USER
cat > /tmp/juris-cron << 'CRON'
# === PRIORITARIOS (diario) — BA + CABA ===
0 6 * * * /app/run_with_env.sh caba >> /var/log/juris-scraper.log 2>&1
30 6 * * * /app/run_with_env.sh juba >> /var/log/juris-scraper.log 2>&1
0 7 * * * /app/run_with_env.sh scba >> /var/log/juris-scraper.log 2>&1
# === Generales (diario) ===
30 7 * * * /app/run_with_env.sh saij >> /var/log/juris-scraper.log 2>&1
0 8 * * * /app/run_with_env.sh csjn >> /var/log/juris-scraper.log 2>&1
# === Otras provincias (semanal) ===
0 9 * * 1 /app/run_with_env.sh mendoza >> /var/log/juris-scraper.log 2>&1
0 9 * * 3 /app/run_with_env.sh santafe >> /var/log/juris-scraper.log 2>&1
0 9 * * 5 /app/run_with_env.sh tucuman >> /var/log/juris-scraper.log 2>&1
0 10 * * 2 /app/run_with_env.sh pjn >> /var/log/juris-scraper.log 2>&1
CRON
crontab /tmp/juris-cron
# Limpiar /etc/cron.d/juris-cron si quedo del build (formato invalido sin USER)
rm -f /etc/cron.d/juris-cron

# Si RUN_ON_STARTUP=true|all -> corre TODOS los scrapers ahora en background
# Si RUN_ON_STARTUP=saij,csjn -> corre esas fuentes (lista coma-separada)
RUN_ON_STARTUP="${RUN_ON_STARTUP:-}"
if [ -n "$RUN_ON_STARTUP" ]; then
    echo "[startup] RUN_ON_STARTUP=$RUN_ON_STARTUP -- lanzando scrapers en background..."
    if [ "$RUN_ON_STARTUP" = "true" ] || [ "$RUN_ON_STARTUP" = "all" ]; then
        nohup /app/run_with_env.sh all >> /var/log/juris-scraper.log 2>&1 &
    else
        IFS=',' read -ra SOURCES <<< "$RUN_ON_STARTUP"
        for src in "${SOURCES[@]}"; do
            nohup /app/run_with_env.sh "$src" >> /var/log/juris-scraper.log 2>&1 &
        done
    fi
    echo "[startup] scrapers lanzados -- ver logs en /var/log/juris-scraper.log"
fi

# Iniciar cron como servicio + tail logs para mantener container vivo
echo "Starting cron daemon..."
service cron start || cron
echo "[startup] cron iniciado. Container vivo via tail -f /var/log/juris-scraper.log"
# Asegurar que el log existe
touch /var/log/juris-scraper.log
exec tail -f /var/log/juris-scraper.log
