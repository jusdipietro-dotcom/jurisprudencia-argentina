#!/usr/bin/env python3
"""
SAIJ Jurisprudence Scraper
==========================
Scrapes jurisprudence records from SAIJ's public API and upserts them
into PostgreSQL.

Modes:
  --full            Paginate through ALL jurisprudence records (~900K)
  --update          Incremental: only records from last import date onward
  --date-from/--date-to   Scrape a specific date range (YYYY or YYYY/MM)

Usage examples:
  python scraper_saij.py --full
  python scraper_saij.py --update
  python scraper_saij.py --full --date-from 2026/01 --date-to 2026/03
  python scraper_saij.py --update --fetch-detail

API notes (validated against live SAIJ March 2026):
  - Search URL: GET https://www.saij.gob.ar/busqueda
  - Requires browser-like User-Agent header (plain curl UA gets 500)
  - Requires session cookie (JSESSIONID) from visiting the homepage first
  - Filtering is via the 'f' (facet) parameter, NOT via Lucene 'r' query
  - Date filtering: Fecha/YYYY or Fecha/YYYY/MM in facets
  - 'r' parameter is for text search; omit it to browse all records
  - Total count field: searchResults.totalSearchResults
  - Detail endpoint: GET /view-document?guid={uuid} -> data is a JSON string
"""

import argparse
import json
import logging
import os
import sys
import time
from datetime import datetime, timedelta
from typing import Optional

import psycopg2
import psycopg2.extras
import requests
from tqdm import tqdm

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

DB_CONFIG = {
    "host": os.environ.get("DB_HOST", "76.13.71.141"),
    "port": int(os.environ.get("DB_PORT", "5434")),
    "dbname": os.environ.get("DB_NAME", "jurisprudencia"),
    "user": os.environ.get("DB_USER", "juris_admin"),
    "password": os.environ.get("DB_PASSWORD", ""),
}

SAIJ_SEARCH_URL = "https://www.saij.gob.ar/busqueda"
SAIJ_DETAIL_URL = "https://www.saij.gob.ar/view-document"
SAIJ_BASE_URL = "https://www.saij.gob.ar"
SAIJ_HOME_URL = "https://www.saij.gob.ar/"

PAGE_SIZE = 100
REQUEST_DELAY = 0.5   # seconds between requests
MAX_RETRIES = 3
RETRY_BACKOFF = 2     # exponential backoff multiplier
BATCH_SIZE = 100      # rows per INSERT batch

# Base facet for jurisprudence (Fallos + Sumarios + Sentencias)
FACET_BASE = "Total|Tipo de Documento/Jurisprudencia"

BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("saij_scraper")

# ---------------------------------------------------------------------------
# DDL -- tables created on first run
# ---------------------------------------------------------------------------

DDL_FALLOS = """
CREATE TABLE IF NOT EXISTS fallos (
    id              BIGSERIAL PRIMARY KEY,
    fuente          TEXT NOT NULL DEFAULT 'saij',
    id_externo      TEXT NOT NULL,
    uuid_saij       TEXT,
    tribunal        TEXT,
    jurisdiccion    TEXT,
    materia         TEXT,
    fecha           DATE,
    caratula        TEXT,
    actor           TEXT,
    demandado       TEXT,
    magistrados     TEXT,
    tipo_fallo      TEXT,
    voces           TEXT[],
    sumario         TEXT,
    texto_completo  TEXT,
    url_original    TEXT,
    metadata        JSONB DEFAULT '{}',
    created_at      TIMESTAMPTZ DEFAULT now(),
    updated_at      TIMESTAMPTZ DEFAULT now(),
    UNIQUE (fuente, id_externo)
);
CREATE INDEX IF NOT EXISTS idx_fallos_fuente      ON fallos (fuente);
CREATE INDEX IF NOT EXISTS idx_fallos_fecha        ON fallos (fecha);
CREATE INDEX IF NOT EXISTS idx_fallos_tribunal     ON fallos (tribunal);
CREATE INDEX IF NOT EXISTS idx_fallos_jurisdiccion ON fallos (jurisdiccion);
CREATE INDEX IF NOT EXISTS idx_fallos_uuid_saij    ON fallos (uuid_saij);
"""

DDL_IMPORT_STATS = """
CREATE TABLE IF NOT EXISTS import_stats (
    id          SERIAL PRIMARY KEY,
    fuente      TEXT NOT NULL,
    started_at  TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,
    mode        TEXT,
    records_fetched  INT DEFAULT 0,
    records_upserted INT DEFAULT 0,
    errors      INT DEFAULT 0,
    details     JSONB DEFAULT '{}'
);
"""

# ---------------------------------------------------------------------------
# HTTP session with cookie support
# ---------------------------------------------------------------------------

_session: Optional[requests.Session] = None


def get_session() -> requests.Session:
    """Get or create a requests Session with SAIJ cookies."""
    global _session
    if _session is None:
        _session = requests.Session()
        _session.headers.update({
            "Accept": "application/json",
            "User-Agent": BROWSER_UA,
            "Referer": SAIJ_HOME_URL,
            "Accept-Language": "es-AR,es;q=0.9",
        })
        # Visit homepage to get JSESSIONID cookie (required by SAIJ)
        # Retry with backoff if SAIJ is temporarily down
        for attempt in range(1, 6):
            try:
                log.info("Initializing session (fetching SAIJ homepage for cookies)...")
                resp = _session.get(SAIJ_HOME_URL, timeout=30)
                resp.raise_for_status()
                log.info("Session initialized. Cookies: %s", list(_session.cookies.keys()))
                break
            except (requests.RequestException, requests.HTTPError) as exc:
                if attempt == 5:
                    raise
                wait = RETRY_BACKOFF ** attempt * 10  # 20s, 40s, 80s, 160s
                log.warning(
                    "Session init failed (attempt %d/5): %s -- waiting %ds",
                    attempt, exc, wait,
                )
                _session = requests.Session()
                _session.headers.update({
                    "Accept": "application/json",
                    "User-Agent": BROWSER_UA,
                    "Referer": SAIJ_HOME_URL,
                    "Accept-Language": "es-AR,es;q=0.9",
                })
                time.sleep(wait)
    return _session


def request_with_retry(
    url: str,
    params: Optional[dict] = None,
    retries: int = MAX_RETRIES,
) -> requests.Response:
    """Make a GET request with retries and exponential backoff."""
    session = get_session()
    for attempt in range(1, retries + 1):
        try:
            resp = session.get(url, params=params, timeout=30)
            resp.raise_for_status()
            return resp
        except (requests.RequestException, requests.HTTPError) as exc:
            if attempt == retries:
                raise
            wait = RETRY_BACKOFF ** attempt
            log.warning(
                "Request failed (attempt %d/%d): %s -- retrying in %ds",
                attempt, retries, exc, wait,
            )
            time.sleep(wait)
            # Refresh session on failure (cookies may have expired)
            if attempt == 2:
                _session_reset()
    raise RuntimeError("request_with_retry exhausted retries")


def _session_reset():
    """Reset the HTTP session (forces re-fetching cookies on next call)."""
    global _session
    _session = None


# ---------------------------------------------------------------------------
# SAIJ API interaction
# ---------------------------------------------------------------------------


def generate_date_facets(
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
) -> list:
    """
    Generate a list of facet strings for each month in the date range.

    SAIJ filters dates via facet paths like:
      Total|Tipo de Documento/Jurisprudencia|Fecha/2026/03

    For full scrape (no dates), returns [FACET_BASE] to get everything.
    For date ranges, returns one facet per month to allow progress tracking.

    date_from/date_to format: YYYY/MM, YYYY, or YYYYMM
    """
    if not date_from and not date_to:
        return [FACET_BASE]

    def parse_date_arg(val, default_month_start):
        """Parse a date argument into (year, month)."""
        val = val.replace("-", "/")
        parts = val.split("/")
        if len(parts) == 1 and len(parts[0]) == 6:
            return int(parts[0][:4]), int(parts[0][4:6])
        elif len(parts) == 1 and len(parts[0]) == 8:
            return int(parts[0][:4]), int(parts[0][4:6])
        elif len(parts) == 1:
            return int(parts[0]), default_month_start
        else:
            return int(parts[0]), int(parts[1])

    if date_from:
        start_year, start_month = parse_date_arg(date_from, 1)
    else:
        start_year, start_month = 1900, 1

    if date_to:
        end_year, end_month = parse_date_arg(date_to, 12)
    else:
        now = datetime.now()
        end_year, end_month = now.year, now.month

    facets = []
    y, m = start_year, start_month
    while (y, m) <= (end_year, end_month):
        facets.append(f"{FACET_BASE}|Fecha/{y}/{m:02d}")
        m += 1
        if m > 12:
            m = 1
            y += 1

    return facets


def search_page(facet: str, offset: int, page_size: int = PAGE_SIZE) -> dict:
    """Fetch one page of search results from SAIJ."""
    params = {
        "f": facet,
        "o": str(offset),
        "p": str(page_size),
    }
    resp = request_with_retry(SAIJ_SEARCH_URL, params=params)
    return resp.json()


def get_total_results(facet: str) -> int:
    """Get total result count for a facet filter."""
    data = search_page(facet, offset=0, page_size=1)
    try:
        return int(data.get("searchResults", {}).get("totalSearchResults", 0))
    except (TypeError, ValueError):
        return 0


def fetch_document_detail(uuid: str) -> Optional[dict]:
    """
    Fetch full document detail by UUID.

    The detail endpoint returns {"data": "<JSON string>", "guid": "..."}.
    The 'data' field must be JSON.parse'd to get the actual document.
    """
    try:
        resp = request_with_retry(SAIJ_DETAIL_URL, params={"guid": uuid})
        raw = resp.json()
        data_str = raw.get("data", "")
        if isinstance(data_str, str) and data_str:
            return json.loads(data_str)
        if isinstance(data_str, dict):
            return data_str
        return None
    except Exception as exc:
        log.warning("Failed to fetch detail for uuid=%s: %s", uuid, exc)
        return None


# ---------------------------------------------------------------------------
# Parsing / mapping
# ---------------------------------------------------------------------------


def safe_get(d, *keys, default=None):
    """Safely traverse nested dicts."""
    current = d
    for k in keys:
        if isinstance(current, dict):
            current = current.get(k, default)
        else:
            return default
    return current


def parse_document_abstract(raw) -> Optional[dict]:
    """Parse the documentAbstract field (JSON string or dict)."""
    if not raw:
        return None
    try:
        if isinstance(raw, str):
            return json.loads(raw)
        if isinstance(raw, dict):
            return raw
        return None
    except (json.JSONDecodeError, TypeError) as exc:
        log.debug("Failed to parse documentAbstract: %s", exc)
        return None


def extract_voces(content: dict) -> list:
    """Extract descriptor terms from the content."""
    descriptores = safe_get(content, "descriptores", "descriptor", default=[])
    if not isinstance(descriptores, list):
        descriptores = [descriptores]
    voces = []
    for desc in descriptores:
        if not isinstance(desc, dict):
            continue
        termino = safe_get(desc, "elegido", "termino")
        if termino:
            voces.append(str(termino))
    return voces


def extract_sumario_text(content: dict) -> Optional[str]:
    """Extract sumario text, handling both single sumarios and related lists."""
    # Direct texto field (present on Sumario-type documents)
    texto = content.get("texto")
    if texto and isinstance(texto, str):
        return texto

    # sumarios-relacionados (present on Fallo-type documents)
    sumarios = content.get("sumarios-relacionados")
    if not sumarios:
        return None

    # Can be {"sumario-relacionado": ["E0026452", ...]} (just IDs, no text)
    # or a list of dicts with texto
    if isinstance(sumarios, dict):
        related = sumarios.get("sumario-relacionado", [])
        if isinstance(related, list) and related and isinstance(related[0], str):
            return None  # Just reference IDs
        sumarios = [sumarios]

    if isinstance(sumarios, list):
        textos = []
        for s in sumarios:
            if isinstance(s, dict):
                t = s.get("texto") or safe_get(s, "document", "content", "texto")
                if t:
                    textos.append(str(t))
        return "\n\n---\n\n".join(textos) if textos else None
    return None


def build_url(content: dict, metadata: dict, uuid: str) -> str:
    """Build the SAIJ URL for a document using friendly-url if available."""
    friendly = metadata.get("friendly-url", {})
    if isinstance(friendly, dict):
        subdomain = friendly.get("subdomain", "")
        description = friendly.get("description", "")
        if subdomain and description:
            return f"{SAIJ_BASE_URL}/{subdomain}/{description}"

    id_infojus = content.get("id-infojus", "")
    if id_infojus:
        return f"{SAIJ_BASE_URL}/{id_infojus}"

    return f"{SAIJ_BASE_URL}/view-document?guid={uuid}"


def parse_fecha(fecha_raw) -> Optional[object]:
    """
    Parse a date from SAIJ content.

    SAIJ dates can be:
    - "2026-01-22" (single date)
    - "1987-05-22|1988-10-25|..." (pipe-separated, collapsed view)
    - "20260122" (compact)

    For pipe-separated dates, we take the last (most recent) one.
    """
    if not fecha_raw:
        return None
    fecha_raw = str(fecha_raw)

    # Handle pipe-separated dates: take the last (most recent)
    if "|" in fecha_raw:
        dates = fecha_raw.split("|")
        fecha_raw = dates[-1].strip()

    for fmt in ("%Y-%m-%d", "%Y%m%d", "%d/%m/%Y"):
        try:
            return datetime.strptime(fecha_raw[:10], fmt).date()
        except ValueError:
            continue
    return None


def map_record(
    abstract_data: dict,
    detail_data: Optional[dict] = None,
) -> Optional[dict]:
    """Map a parsed SAIJ document to our DB schema."""
    doc = abstract_data.get("document")
    if not doc:
        return None

    content = doc.get("content", {})
    metadata_section = doc.get("metadata", {})
    uuid = metadata_section.get("uuid", "")

    # Merge detail content if available (has more fields: magistrados, id-infojus, etc.)
    detail_content = {}
    detail_meta = {}
    if detail_data:
        detail_doc = detail_data.get("document", {})
        detail_content = detail_doc.get("content", {})
        detail_meta = detail_doc.get("metadata", {})

    # Use detail content as base, overlay search abstract values that are non-empty
    merged = {**detail_content}
    for k, v in content.items():
        if v is not None and v != "" and v != []:
            merged[k] = v
    merged_meta = {**detail_meta}
    for k, v in metadata_section.items():
        if v is not None and v != "":
            merged_meta[k] = v

    # Determine id_externo: prefer id-infojus, then numero-fallo, then numero-sumario
    id_externo = (
        merged.get("id-infojus")
        or merged.get("numero-fallo")
        or merged.get("numero-sumario")
        or uuid
    )
    if not id_externo:
        return None
    id_externo = str(id_externo)

    # Parse date
    fecha = parse_fecha(merged.get("fecha", ""))

    # Magistrados can be a string or list
    magistrados_raw = merged.get("magistrados", "")
    if isinstance(magistrados_raw, list):
        magistrados = ", ".join(str(m) for m in magistrados_raw)
    elif magistrados_raw:
        magistrados = str(magistrados_raw)
    else:
        magistrados = None

    voces = extract_voces(merged)
    sumario = extract_sumario_text(merged)

    # texto_completo: detail may have inline text or a PDF reference (texto-doc)
    texto_completo = None
    if detail_content:
        tc = detail_content.get("texto")
        if isinstance(tc, str):
            texto_completo = tc
        # texto-doc is a dict with PDF file info, not actual text -- skip it

    # Caratula: "sobre" or "titulo"
    caratula = merged.get("sobre") or merged.get("titulo") or None

    # Jurisdiccion
    jurisdiccion_raw = merged.get("jurisdiccion")
    if isinstance(jurisdiccion_raw, dict):
        jurisdiccion = jurisdiccion_raw.get("descripcion")
    elif isinstance(jurisdiccion_raw, str):
        jurisdiccion = jurisdiccion_raw
    else:
        jurisdiccion = None

    # Materia
    materia_raw = merged.get("materia")
    if isinstance(materia_raw, dict):
        materia = materia_raw.get("descripcion", str(materia_raw))
    elif isinstance(materia_raw, str):
        materia = materia_raw
    else:
        materia = None

    # Build URL
    url_original = build_url(merged, merged_meta, uuid)

    # Build metadata JSONB with extra fields
    extra_meta = {}
    for key in [
        "tipo-documento", "id-infojus", "numero-fallo", "numero-sumario",
        "numero-interno", "publicacion", "notas", "tipo-tribunal",
        "localidad", "provincia", "pais", "responsable",
        "fecha-alta", "fecha-mod", "fecha-umod",
    ]:
        val = merged.get(key)
        if val is not None:
            extra_meta[key] = val

    # Include sumarios-relacionados IDs if present
    sumarios_rel = merged.get("sumarios-relacionados")
    if isinstance(sumarios_rel, dict):
        related_ids = sumarios_rel.get("sumario-relacionado", [])
        if related_ids:
            extra_meta["sumarios-relacionados"] = related_ids

    # Include texto-doc PDF reference if present
    texto_doc = merged.get("texto-doc")
    if isinstance(texto_doc, dict):
        extra_meta["texto-doc"] = texto_doc

    return {
        "fuente": "saij",
        "id_externo": id_externo,
        "uuid_saij": uuid or None,
        "tribunal": merged.get("tribunal") or None,
        "jurisdiccion": jurisdiccion,
        "materia": materia,
        "fecha": fecha,
        "caratula": caratula,
        "actor": merged.get("actor") or None,
        "demandado": merged.get("demandado") or None,
        "magistrados": magistrados,
        "tipo_fallo": merged.get("tipo-fallo") or None,
        "voces": voces if voces else None,
        "sumario": sumario,
        "texto_completo": texto_completo,
        "url_original": url_original,
        "metadata": json.dumps(extra_meta, ensure_ascii=False),
    }


# ---------------------------------------------------------------------------
# Database operations
# ---------------------------------------------------------------------------


def get_connection():
    """Get a PostgreSQL connection."""
    return psycopg2.connect(**DB_CONFIG)


def ensure_schema(conn):
    """Create tables and indexes if they don't exist."""
    with conn.cursor() as cur:
        cur.execute(DDL_FALLOS)
        cur.execute(DDL_IMPORT_STATS)
    conn.commit()
    log.info("Schema verified/created.")


def upsert_batch(conn, records: list) -> int:
    """Batch upsert records into fallos. Returns count of affected rows."""
    if not records:
        return 0

    sql = """
        INSERT INTO fallos (
            fuente, id_externo, uuid_saij, tribunal, jurisdiccion, materia,
            fecha, caratula, actor, demandado, magistrados, tipo_fallo,
            voces, sumario, texto_completo, url_original, metadata
        ) VALUES (
            %(fuente)s, %(id_externo)s, %(uuid_saij)s, %(tribunal)s,
            %(jurisdiccion)s, %(materia)s, %(fecha)s, %(caratula)s,
            %(actor)s, %(demandado)s, %(magistrados)s, %(tipo_fallo)s,
            %(voces)s, %(sumario)s, %(texto_completo)s, %(url_original)s,
            %(metadata)s::jsonb
        )
        ON CONFLICT (fuente, id_externo) DO UPDATE SET
            uuid_saij      = EXCLUDED.uuid_saij,
            tribunal       = COALESCE(EXCLUDED.tribunal, fallos.tribunal),
            jurisdiccion   = COALESCE(EXCLUDED.jurisdiccion, fallos.jurisdiccion),
            materia        = COALESCE(EXCLUDED.materia, fallos.materia),
            fecha          = COALESCE(EXCLUDED.fecha, fallos.fecha),
            caratula       = COALESCE(EXCLUDED.caratula, fallos.caratula),
            actor          = COALESCE(EXCLUDED.actor, fallos.actor),
            demandado      = COALESCE(EXCLUDED.demandado, fallos.demandado),
            magistrados    = COALESCE(EXCLUDED.magistrados, fallos.magistrados),
            tipo_fallo     = COALESCE(EXCLUDED.tipo_fallo, fallos.tipo_fallo),
            voces          = COALESCE(EXCLUDED.voces, fallos.voces),
            sumario        = COALESCE(EXCLUDED.sumario, fallos.sumario),
            texto_completo = COALESCE(EXCLUDED.texto_completo, fallos.texto_completo),
            url_original   = COALESCE(EXCLUDED.url_original, fallos.url_original),
            metadata       = fallos.metadata || EXCLUDED.metadata,
            updated_at     = now()
    """
    with conn.cursor() as cur:
        psycopg2.extras.execute_batch(cur, sql, records, page_size=BATCH_SIZE)
    conn.commit()
    return len(records)


def get_last_import_date(conn) -> Optional[str]:
    """
    Get the date of the most recent successful import for SAIJ.
    Returns format YYYY/MM for use with generate_date_facets.
    """
    with conn.cursor() as cur:
        cur.execute("""
            SELECT details->>'date_to'
            FROM import_stats
            WHERE fuente = 'saij' AND finished_at IS NOT NULL
            ORDER BY finished_at DESC
            LIMIT 1
        """)
        row = cur.fetchone()
        if row and row[0]:
            return row[0]

        # Fallback: latest fecha in fallos from saij
        cur.execute("""
            SELECT TO_CHAR(MAX(fecha), 'YYYY/MM')
            FROM fallos
            WHERE fuente = 'saij'
        """)
        row = cur.fetchone()
        return row[0] if row and row[0] else None


def create_import_stat(conn, mode: str, date_from: Optional[str], date_to: Optional[str]) -> int:
    """Insert an import_stats row and return its id."""
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO import_stats (fuente, started_at, mode, details)
            VALUES ('saij', now(), %s, %s)
            RETURNING id
            """,
            (mode, json.dumps({"date_from": date_from, "date_to": date_to})),
        )
        stat_id = cur.fetchone()[0]
    conn.commit()
    return stat_id


def update_import_stat(conn, stat_id: int, fetched: int, upserted: int, errors: int):
    """Finalize an import_stats row."""
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE import_stats
            SET finished_at = now(),
                records_fetched = %s,
                records_upserted = %s,
                errors = %s
            WHERE id = %s
            """,
            (fetched, upserted, errors, stat_id),
        )
    conn.commit()


# ---------------------------------------------------------------------------
# Main scraping logic
# ---------------------------------------------------------------------------


def scrape_facet(
    facet: str,
    conn,
    fetch_detail: bool = False,
    dry_run: bool = False,
    page_size: int = PAGE_SIZE,
    pbar=None,
) -> tuple:
    """
    Scrape all records matching a single facet string.
    Returns (fetched, upserted, errors).
    """
    total = get_total_results(facet)
    if total == 0:
        log.debug("No results for facet: %s", facet)
        return 0, 0, 0

    label = facet.split("|")[-1] if "|" in facet else facet
    log.info("  %s: %s records", label, f"{total:,}")

    fetched = 0
    upserted = 0
    errors = 0
    batch = []

    # SAIJ caps totalSearchResults at 100000 in some cases.
    # We paginate until we get an empty result list.
    offset = 0
    while True:
        try:
            data = search_page(facet, offset, page_size)
        except Exception as exc:
            log.error("Failed to fetch page at offset %d: %s", offset, exc)
            errors += 1
            offset += page_size
            time.sleep(REQUEST_DELAY)
            if offset > total + page_size:
                break
            continue

        results = safe_get(data, "searchResults", "documentResultList", default=[])
        if not results:
            break

        for item in results:
            raw_abstract = item.get("documentAbstract", "")
            abstract = parse_document_abstract(raw_abstract)
            if not abstract:
                errors += 1
                fetched += 1
                if pbar:
                    pbar.update(1)
                continue

            detail = None
            if fetch_detail:
                uuid = safe_get(abstract, "document", "metadata", "uuid")
                if uuid:
                    detail = fetch_document_detail(uuid)
                    time.sleep(REQUEST_DELAY)

            record = map_record(abstract, detail)
            if record:
                batch.append(record)
            else:
                errors += 1

            fetched += 1
            if pbar:
                pbar.update(1)

            # Flush batch
            if len(batch) >= BATCH_SIZE and not dry_run:
                try:
                    n = upsert_batch(conn, batch)
                    upserted += n
                except Exception as exc:
                    log.error("Batch insert failed: %s", exc)
                    errors += len(batch)
                    conn.rollback()
                batch = []

        offset += page_size
        time.sleep(REQUEST_DELAY)

    # Flush remaining
    if batch and not dry_run:
        try:
            n = upsert_batch(conn, batch)
            upserted += n
        except Exception as exc:
            log.error("Final batch insert failed: %s", exc)
            errors += len(batch)
            conn.rollback()

    return fetched, upserted, errors


def scrape(
    facets: list,
    conn,
    fetch_detail: bool = False,
    dry_run: bool = False,
    stat_id: Optional[int] = None,
    page_size: int = PAGE_SIZE,
) -> tuple:
    """
    Run the full scrape across all facets.
    Returns (total_fetched, total_upserted, total_errors).
    """
    # Calculate grand total across all facets for progress bar
    log.info("Calculating totals for %d facet(s)...", len(facets))
    grand_total = 0
    facet_totals = []
    for f in facets:
        t = get_total_results(f)
        facet_totals.append((f, t))
        grand_total += t
        time.sleep(REQUEST_DELAY)

    if grand_total == 0:
        log.info("No results found across all facets.")
        return 0, 0, 0

    log.info("Grand total across all facets: %s records", f"{grand_total:,}")

    total_fetched = 0
    total_upserted = 0
    total_errors = 0

    pbar = tqdm(total=grand_total, desc="Scraping SAIJ", unit="rec")

    for facet, facet_total in facet_totals:
        if facet_total == 0:
            continue

        f, u, e = scrape_facet(
            facet, conn,
            fetch_detail=fetch_detail,
            dry_run=dry_run,
            page_size=page_size,
            pbar=pbar,
        )
        total_fetched += f
        total_upserted += u
        total_errors += e

    pbar.close()

    if stat_id and not dry_run:
        update_import_stat(conn, stat_id, total_fetched, total_upserted, total_errors)

    return total_fetched, total_upserted, total_errors


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def parse_args():
    parser = argparse.ArgumentParser(
        description="Scrape SAIJ jurisprudence into PostgreSQL",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python scraper_saij.py --full
  python scraper_saij.py --full --date-from 2026/01 --date-to 2026/03
  python scraper_saij.py --update
  python scraper_saij.py --update --fetch-detail
  python scraper_saij.py --full --dry-run -v
        """,
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--full", action="store_true",
                      help="Full scrape of all records (or date range if specified)")
    mode.add_argument("--update", action="store_true",
                      help="Incremental update from last import date")

    parser.add_argument("--date-from", type=str, default=None,
                        help="Start date: YYYY, YYYY/MM, or YYYYMM")
    parser.add_argument("--date-to", type=str, default=None,
                        help="End date: YYYY, YYYY/MM, or YYYYMM (default: current month)")
    parser.add_argument("--fetch-detail", action="store_true",
                        help="Also fetch full doc detail via /view-document (slower, 2x requests)")
    parser.add_argument("--page-size", type=int, default=PAGE_SIZE,
                        help=f"Results per page (default: {PAGE_SIZE}, max 100)")
    parser.add_argument("--dry-run", action="store_true",
                        help="Fetch and parse but don't write to DB")
    parser.add_argument("--verbose", "-v", action="store_true",
                        help="Enable debug logging")

    return parser.parse_args()


def main():
    args = parse_args()

    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    page_size = min(args.page_size, 100)

    # Determine date range
    date_from = args.date_from
    date_to = args.date_to
    if not date_to:
        now = datetime.now()
        date_to = f"{now.year}/{now.month:02d}"

    mode_label = "full" if args.full else "update"

    if args.full and not date_from:
        # Full scrape: no date filter, get everything
        facets = [FACET_BASE]
        log.info("Mode: FULL scrape (all jurisprudence, no date filter)")
    elif args.full and date_from:
        # Full with date range
        facets = generate_date_facets(date_from, date_to)
        log.info("Mode: FULL scrape, date range %s to %s (%d monthly facets)",
                 date_from, date_to, len(facets))
    else:
        # Update mode
        conn_check = None
        if not date_from:
            log.info("Connecting to PostgreSQL to check last import date...")
            try:
                conn_check = get_connection()
                ensure_schema(conn_check)
                last_date = get_last_import_date(conn_check)
                conn_check.close()
                conn_check = None
            except Exception as exc:
                log.error("Cannot connect to DB to determine last import: %s", exc)
                if conn_check:
                    conn_check.close()
                if not args.dry_run:
                    return 1
                last_date = None

            if last_date:
                # Overlap by 1 month for safety (upsert handles duplicates)
                parts = last_date.replace("-", "/").split("/")
                y, m = int(parts[0]), int(parts[1]) if len(parts) > 1 else 1
                m -= 1
                if m < 1:
                    m = 12
                    y -= 1
                date_from = f"{y}/{m:02d}"
                log.info("Incremental from %s (1 month overlap from last import %s)",
                         date_from, last_date)
            else:
                now = datetime.now()
                three_months_ago = now - timedelta(days=90)
                date_from = f"{three_months_ago.year}/{three_months_ago.month:02d}"
                log.info("No previous import found. Defaulting to last 3 months from %s",
                         date_from)

        facets = generate_date_facets(date_from, date_to)
        log.info("Mode: UPDATE from %s to %s (%d monthly facets)",
                 date_from, date_to, len(facets))

    if len(facets) <= 10:
        log.info("Facets: %s", facets)
    else:
        log.info("Facets: %s ... (%d total)", facets[:3], len(facets))

    # Connect to DB (or skip for dry run)
    conn = None
    if not args.dry_run:
        log.info("Connecting to PostgreSQL at %s:%s/%s",
                 DB_CONFIG["host"], DB_CONFIG["port"], DB_CONFIG["dbname"])
        try:
            conn = get_connection()
            ensure_schema(conn)
        except Exception as exc:
            log.error("Failed to connect to PostgreSQL: %s", exc)
            return 1

    # Create import stat
    stat_id = None
    if conn and not args.dry_run:
        stat_id = create_import_stat(conn, mode_label, date_from, date_to)

    # Run scrape
    start = time.time()
    fetched, upserted, errors = scrape(
        facets=facets,
        conn=conn,
        fetch_detail=args.fetch_detail,
        dry_run=args.dry_run,
        stat_id=stat_id,
        page_size=page_size,
    )
    elapsed = time.time() - start

    # Summary
    log.info("=" * 60)
    log.info("Scrape complete in %.1f seconds", elapsed)
    log.info("  Fetched:  %s", f"{fetched:,}")
    log.info("  Upserted: %s", f"{upserted:,}")
    log.info("  Errors:   %s", f"{errors:,}")
    log.info("=" * 60)

    if conn:
        conn.close()

    return 0 if errors == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
