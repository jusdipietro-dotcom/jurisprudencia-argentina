FROM python:3.11-slim

RUN apt-get update && apt-get install -y cron && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Install Python dependencies
RUN pip install --no-cache-dir \
    psycopg2-binary \
    requests \
    tqdm \
    beautifulsoup4 \
    lxml

# Copy all scrapers
COPY saij/scraper_saij.py /app/scrapers/saij/scraper_saij.py
COPY csjn/scraper_csjn.py /app/scrapers/csjn/scraper_csjn.py
COPY caba/scraper_caba.py /app/scrapers/caba/scraper_caba.py
COPY juba/scraper_juba.py /app/scrapers/juba/scraper_juba.py

# Copy cron config and entrypoint
COPY crontab /etc/cron.d/juris-cron
COPY entrypoint.sh /app/entrypoint.sh
COPY update_all.sh /app/update_all.sh

RUN chmod 0644 /etc/cron.d/juris-cron && \
    chmod +x /app/entrypoint.sh /app/update_all.sh && \
    crontab /etc/cron.d/juris-cron && \
    touch /var/log/juris-scraper.log

ENV PYTHONUNBUFFERED=1
ENV DB_HOST=jurisprudencia-db
ENV DB_PORT=5432

CMD ["/app/entrypoint.sh"]
