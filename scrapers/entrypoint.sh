#!/bin/bash
# JurisArgentina Scraper Container Entrypoint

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
cat > /etc/cron.d/juris-cron << 'CRON'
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
chmod 0644 /etc/cron.d/juris-cron
crontab /etc/cron.d/juris-cron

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

# Start cron in foreground
echo "Starting cron daemon..."
cron -f
