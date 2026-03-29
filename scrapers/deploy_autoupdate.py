#!/usr/bin/env python3
"""
Deploy JurisArgentina auto-updater to VPS.
Builds Docker image, pushes scrapers, and configures cron.
"""

import subprocess
import sys
import os
import json
import base64
import time

VPS_HOST = "76.13.71.141"
VPS_USER = "root"
VPS_PASS = ",Oj@S'nf'#YT-mb6x9u1"
PROJECT = "jurisprudencia-updater"

SCRAPERS_DIR = os.path.dirname(os.path.abspath(__file__))


def ssh_cmd(cmd, timeout=60):
    """Run SSH command on VPS using Docker exec."""
    full_cmd = f'docker exec jurisprudencia-updater sh -c "{cmd}"'
    # Use the EasyPanel API or direct docker commands
    print(f"  > {cmd[:100]}")
    result = subprocess.run(
        ["ssh", "-o", "StrictHostKeyChecking=no",
         f"{VPS_USER}@{VPS_HOST}", full_cmd],
        capture_output=True, text=True, timeout=timeout
    )
    if result.returncode != 0 and result.stderr:
        print(f"  WARN: {result.stderr[:200]}")
    return result.stdout.strip()


def run_on_vps(cmd, timeout=120):
    """Run command directly on VPS."""
    print(f"  VPS> {cmd[:120]}")
    proc = subprocess.Popen(
        ["ssh", "-o", "StrictHostKeyChecking=no", f"{VPS_USER}@{VPS_HOST}"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        text=True
    )
    stdout, stderr = proc.communicate(input=cmd + "\n", timeout=timeout)
    if proc.returncode != 0 and stderr:
        print(f"  ERR: {stderr[:300]}")
    return stdout.strip()


def deploy_via_docker_compose():
    """Deploy using docker-compose on VPS."""

    # Create docker-compose and all files via SSH
    print("\n=== Step 1: Create directory structure on VPS ===")

    # Read all scraper files
    files_to_upload = {
        "scrapers/saij/scraper_saij.py": os.path.join(SCRAPERS_DIR, "saij", "scraper_saij.py"),
        "scrapers/csjn/scraper_csjn.py": os.path.join(SCRAPERS_DIR, "csjn", "scraper_csjn.py"),
        "scrapers/caba/scraper_caba.py": os.path.join(SCRAPERS_DIR, "caba", "scraper_caba.py"),
        "scrapers/juba/scraper_juba.py": os.path.join(SCRAPERS_DIR, "juba", "scraper_juba.py"),
    }

    # Create the deploy script that will run on VPS
    deploy_script = '''#!/bin/bash
set -e

WORKDIR=/opt/jurisprudencia-updater

# Create directories
mkdir -p $WORKDIR/scrapers/{saij,csjn,caba,juba}

# Write Dockerfile
cat > $WORKDIR/Dockerfile << 'DOCKERFILE_END'
FROM python:3.11-slim

RUN apt-get update && apt-get install -y --no-install-recommends cron && rm -rf /var/lib/apt/lists/*

WORKDIR /app

RUN pip install --no-cache-dir psycopg2-binary requests tqdm beautifulsoup4 lxml

COPY scrapers/ /app/scrapers/
COPY crontab /etc/cron.d/juris-cron
COPY update_all.sh /app/update_all.sh
COPY entrypoint.sh /app/entrypoint.sh

RUN chmod 0644 /etc/cron.d/juris-cron && \\
    chmod +x /app/entrypoint.sh /app/update_all.sh && \\
    crontab /etc/cron.d/juris-cron && \\
    touch /var/log/juris-scraper.log

ENV PYTHONUNBUFFERED=1
ENV DB_HOST=jurisprudencia-db
ENV DB_PORT=5432

CMD ["/app/entrypoint.sh"]
DOCKERFILE_END

# Write crontab
cat > $WORKDIR/crontab << 'CRON_END'
# JurisArgentina - Auto-update schedule (UTC times, ART = UTC-3)
# SAIJ - Daily 03:00 ART (06:00 UTC)
0 6 * * * /app/update_all.sh saij >> /var/log/juris-scraper.log 2>&1
# CSJN - Daily 04:00 ART (07:00 UTC)
0 7 * * * /app/update_all.sh csjn >> /var/log/juris-scraper.log 2>&1
# CABA - Daily 04:30 ART (07:30 UTC)
30 7 * * * /app/update_all.sh caba >> /var/log/juris-scraper.log 2>&1
# JUBA - Weekly Sunday 05:00 ART (08:00 UTC)
0 8 * * 0 /app/update_all.sh juba >> /var/log/juris-scraper.log 2>&1

CRON_END

# Write update script
cat > $WORKDIR/update_all.sh << 'UPDATE_END'
#!/bin/bash
set -e
SOURCE="${1:-all}"
echo "============================================================"
echo "[$(date '+%Y-%m-%d %H:%M:%S')] JurisArgentina update: $SOURCE"
echo "============================================================"

run_saij() {
    echo "[$(date '+%H:%M:%S')] SAIJ update starting..."
    cd /app/scrapers/saij && python scraper_saij.py --update || echo "[WARN] SAIJ failed"
    echo "[$(date '+%H:%M:%S')] SAIJ done."
}
run_csjn() {
    echo "[$(date '+%H:%M:%S')] CSJN update starting..."
    cd /app/scrapers/csjn && python scraper_csjn.py --update || echo "[WARN] CSJN failed"
    echo "[$(date '+%H:%M:%S')] CSJN done."
}
run_caba() {
    echo "[$(date '+%H:%M:%S')] CABA update starting..."
    cd /app/scrapers/caba && python scraper_caba.py --update || echo "[WARN] CABA failed"
    echo "[$(date '+%H:%M:%S')] CABA done."
}
run_juba() {
    echo "[$(date '+%H:%M:%S')] JUBA update starting..."
    cd /app/scrapers/juba && python scraper_juba.py --update || echo "[WARN] JUBA failed"
    echo "[$(date '+%H:%M:%S')] JUBA done."
}

case "$SOURCE" in
    saij) run_saij ;; csjn) run_csjn ;; caba) run_caba ;; juba) run_juba ;;
    all) run_saij; run_csjn; run_caba; run_juba ;;
    *) echo "Unknown: $SOURCE" ;;
esac
echo "[$(date '+%H:%M:%S')] Update complete."
UPDATE_END

# Write entrypoint
cat > $WORKDIR/entrypoint.sh << 'ENTRY_END'
#!/bin/bash
echo "============================================================"
echo "JurisArgentina Auto-Updater started at $(date)"
echo "DB: ${DB_HOST}:${DB_PORT}"
echo "Schedule: SAIJ 03:00, CSJN 04:00, CABA 04:30, JUBA Sun 05:00"
echo "============================================================"
printenv | grep -E "^(DB_|PYTHON)" > /etc/environment
echo "Starting cron..."
cron -f
ENTRY_END

chmod +x $WORKDIR/update_all.sh $WORKDIR/entrypoint.sh

echo "Directory structure created."
'''

    print("Creating VPS directory structure...")
    # We need to use a method that works with the password
    # Since sshpass isn't available, let's use Python paramiko or just pipe
    proc = subprocess.Popen(
        ["ssh", "-o", "StrictHostKeyChecking=no", f"{VPS_USER}@{VPS_HOST}"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        text=True
    )
    stdout, stderr = proc.communicate(input=deploy_script, timeout=120)
    print(stdout)
    if stderr:
        print("STDERR:", stderr[:500])

    # Upload scraper files via base64 encoding
    print("\n=== Step 2: Upload scraper files ===")
    for remote_path, local_path in files_to_upload.items():
        if not os.path.exists(local_path):
            print(f"  SKIP: {local_path} not found")
            continue

        with open(local_path, "rb") as f:
            content_b64 = base64.b64encode(f.read()).decode()

        cmd = f'echo "{content_b64}" | base64 -d > /opt/jurisprudencia-updater/{remote_path}'
        proc = subprocess.Popen(
            ["ssh", "-o", "StrictHostKeyChecking=no", f"{VPS_USER}@{VPS_HOST}"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True
        )
        proc.communicate(input=cmd, timeout=60)
        print(f"  Uploaded: {remote_path}")

    # Build and run Docker container
    print("\n=== Step 3: Build and start Docker container ===")
    docker_cmds = '''
cd /opt/jurisprudencia-updater

# Stop existing container if running
docker stop jurisprudencia-updater 2>/dev/null || true
docker rm jurisprudencia-updater 2>/dev/null || true

# Build image
docker build -t jurisprudencia-updater .

# Run container linked to the DB
docker run -d \
    --name jurisprudencia-updater \
    --restart unless-stopped \
    --link jurisprudencia-db:jurisprudencia-db \
    -e DB_HOST=jurisprudencia-db \
    -e DB_PORT=5432 \
    jurisprudencia-updater

# Verify it's running
sleep 3
docker ps | grep jurisprudencia-updater
docker logs jurisprudencia-updater 2>&1 | tail -10

echo ""
echo "=== DEPLOY COMPLETE ==="
echo "Container: jurisprudencia-updater"
echo "Logs: docker logs -f jurisprudencia-updater"
echo "Manual run: docker exec jurisprudencia-updater /app/update_all.sh all"
echo "View cron log: docker exec jurisprudencia-updater tail -50 /var/log/juris-scraper.log"
'''

    proc = subprocess.Popen(
        ["ssh", "-o", "StrictHostKeyChecking=no", f"{VPS_USER}@{VPS_HOST}"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        text=True
    )
    stdout, stderr = proc.communicate(input=docker_cmds, timeout=300)
    print(stdout)
    if stderr:
        print("Build output:", stderr[:1000])


if __name__ == "__main__":
    print("=" * 60)
    print("JurisArgentina Auto-Updater Deploy")
    print("=" * 60)
    print(f"VPS: {VPS_HOST}")
    print(f"Scrapers: {SCRAPERS_DIR}")
    print()

    deploy_via_docker_compose()
