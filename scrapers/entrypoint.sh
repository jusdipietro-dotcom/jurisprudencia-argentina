#!/bin/bash
# JurisArgentina Scraper Container Entrypoint

echo "============================================================"
echo "JurisArgentina Auto-Updater"
echo "Started at: $(date)"
echo "DB: ${DB_HOST}:${DB_PORT}"
echo "============================================================"
echo ""
echo "Cron schedule:"
echo "  SAIJ  - Daily 03:00 ART"
echo "  CSJN  - Daily 04:00 ART"
echo "  CABA  - Daily 04:30 ART"
echo "  JUBA  - Weekly Sunday 05:00 ART"
echo ""

# Set ALL environment variables for cron (cron doesn't inherit env)
printenv > /etc/environment

# Also write a wrapper that sources env before running scrapers
cat > /app/run_with_env.sh << 'WRAPPER'
#!/bin/bash
set -a
source /etc/environment
set +a
exec /app/update_all.sh "$@"
WRAPPER
chmod +x /app/run_with_env.sh

# Update crontab to use the wrapper
cat > /etc/cron.d/juris-cron << 'CRON'
0 6 * * * /app/run_with_env.sh saij >> /var/log/juris-scraper.log 2>&1
0 7 * * * /app/run_with_env.sh csjn >> /var/log/juris-scraper.log 2>&1
30 7 * * * /app/run_with_env.sh caba >> /var/log/juris-scraper.log 2>&1
0 8 * * 0 /app/run_with_env.sh juba >> /var/log/juris-scraper.log 2>&1
CRON
chmod 0644 /etc/cron.d/juris-cron
crontab /etc/cron.d/juris-cron

# Start cron in foreground
echo "Starting cron daemon..."
cron -f
