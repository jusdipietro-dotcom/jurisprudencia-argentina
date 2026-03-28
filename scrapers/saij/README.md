# SAIJ Jurisprudence Scraper

Scrapes jurisprudence records from SAIJ (Sistema Argentino de Informacion Juridica) and upserts them into PostgreSQL.

Covers ~900K records: Fallos, Sumarios, and Sentencias.

## Prerequisites

```bash
pip install psycopg2-binary requests tqdm
```

PostgreSQL must be running with the `jurisprudencia` database accessible. The script auto-creates tables (`fallos`, `import_stats`) on first run.

## Usage

### Full scrape (all records, no date filter)

```bash
python scraper_saij.py --full
```

Paginates through every jurisprudence record at 100 per page. Estimated time: several hours.

### Full scrape with date range

```bash
python scraper_saij.py --full --date-from 2026/01 --date-to 2026/03
```

Generates one API facet per month and scrapes each sequentially.

### Incremental update (recommended for daily/weekly use)

```bash
python scraper_saij.py --update
```

Auto-detects the last import date from `import_stats` and fetches records from 1 month before that date onward (overlap is safe due to upsert). Falls back to last 3 months if no previous import exists.

### With full document detail

```bash
python scraper_saij.py --update --fetch-detail
```

Makes an extra API call per record to get magistrados, id-infojus, and other fields only available in the detail endpoint. Doubles request count and time.

### Dry run (no DB writes, useful for testing)

```bash
python scraper_saij.py --full --date-from 2026/03 --dry-run -v
```

### Options

| Flag | Description |
|------|-------------|
| `--full` | Scrape all records (or date range if specified) |
| `--update` | Incremental from last import date |
| `--date-from` | Start date: YYYY, YYYY/MM, or YYYYMM |
| `--date-to` | End date: YYYY, YYYY/MM, or YYYYMM (default: current month) |
| `--fetch-detail` | Also fetch full doc via /view-document (adds magistrados, etc.) |
| `--page-size N` | Results per page (max 100, default 100) |
| `--dry-run` | Fetch and parse but skip DB writes |
| `-v / --verbose` | Debug logging |

## Database schema

The script creates two tables:

- **fallos**: Main records with upsert on `(fuente, id_externo)`. Fields: tribunal, jurisdiccion, materia, fecha, caratula, actor, demandado, magistrados, tipo_fallo, voces (text array), sumario, texto_completo, url_original, metadata (JSONB).
- **import_stats**: Tracks each scrape run with start/end timestamps, record counts, and error counts.

## SAIJ API notes

- No authentication required, but requires browser-like User-Agent header
- Session cookie (JSESSIONID) obtained automatically by visiting the homepage
- Filtering uses facet parameters (`f=Total|Tipo de Documento/Jurisprudencia|Fecha/YYYY/MM`), not Lucene queries
- Detail endpoint returns a JSON-encoded string inside the `data` field
- Fallos have tribunal/actor/demandado; Sumarios have texto/descriptores/voces
- The scraper handles both document types and merges detail data when available

## Rate limiting

0.5s delay between requests, 3 retries with exponential backoff. Respects SAIJ's public API without aggressive crawling.
