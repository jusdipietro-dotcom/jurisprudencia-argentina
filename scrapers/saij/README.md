# SAIJ Jurisprudence Scraper

Scrapes jurisprudence records from SAIJ (Sistema Argentino de Informacion Juridica) and inserts them into PostgreSQL.

## Prerequisites

```bash
pip install psycopg2-binary requests tqdm
```

PostgreSQL must be running with the `jurisprudencia` database accessible. The script auto-creates tables (`fallos`, `import_stats`) on first run.

## Usage

### Full scrape (all ~900K records)

```bash
python scraper_saij.py --full
```

This paginates through every jurisprudence record at 100 per page. Estimated time: several hours.

### Incremental update (recommended for daily use)

```bash
python scraper_saij.py --update
```

Auto-detects the last import date from `import_stats` and fetches only newer records. Falls back to last 30 days if no previous import exists.

### Specific date range

```bash
python scraper_saij.py --full --date-from 20260101 --date-to 20260327
python scraper_saij.py --update --date-from 20260301
```

### With full document detail

```bash
python scraper_saij.py --update --fetch-detail
```

This makes an extra API call per record to get `texto_completo`. Doubles request count and time.

### Dry run (no DB writes)

```bash
python scraper_saij.py --full --dry-run -v
```

### Options

| Flag | Description |
|------|-------------|
| `--full` | Scrape all jurisprudence records |
| `--update` | Incremental from last import date |
| `--date-from YYYYMMDD` | Start date filter |
| `--date-to YYYYMMDD` | End date filter (default: today) |
| `--fetch-detail` | Also fetch full document via /view-document |
| `--page-size N` | Results per page (max 100) |
| `--dry-run` | Parse but don't write to DB |
| `-v / --verbose` | Debug logging |

## Database schema

The script creates two tables:

- **fallos**: Main records with upsert on `(fuente, id_externo)`
- **import_stats**: Tracks each scrape run (start/end time, counts, errors)

## API rate limiting

The scraper waits 0.5s between requests and retries failed requests up to 3 times with exponential backoff. No authentication is needed for SAIJ's public API.
