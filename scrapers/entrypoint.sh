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

# Set environment variables for cron
printenv | grep -E '^(DB_|PYTHON)' > /etc/environment

# Start cron in foreground
echo "Starting cron daemon..."
cron -f
