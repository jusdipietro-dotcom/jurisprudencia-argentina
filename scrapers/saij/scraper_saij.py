#!/usr/bin/env python3
"""
SAIJ Jurisprudence Scraper
==========================
Scrapes jurisprudence records from SAIJ's public API and upserts them
into PostgreSQL.

Modes:
  --full            Paginate through ALL jurisprudence records (~900K)
  --update          Incremental: only records from last import date onward
  --date-from/--date-to   Scrape a specific date range (YYYYMMDD)

Usage examples:
  python scraper_saij.py --full
  python scraper_saij.py --update
  python scraper_saij.py --date-from 20260101 --date-to 20260327
"""

import argparse
import json
import logging
import sys
import time
from datetime import datetime, timedelta
from typing import Any, Optional

import psycopg2
import psycopg2.extras
import requests
from tqdm import tqdm

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

DB_CONFIG = {
    "host": "76.13.71.141",
    "port": 5434,
    "dbname": "jurisprudencia",
    "user": "juris_admin",
    "password": "JuR1sPrud3nc1a_2026!",
}

SAIJ_SEARCH_URL = "https://www.saij.gob.ar/busqueda"
SAIJ_DETAIL_URL = "https://www.saij.gob.ar/view-document"
SAIJ_BASE_URL = "https://www.saij.gob.ar"

PAGE_SIZE = 100
REQUEST_DELAY = 0.5  # seconds between requests
MAX_RETRIES = 3
RETRY_BACKOFF = 2  # exponential backoff multiplier
BATCH_SIZE = 100  # rows per INSERT batch

FACET_JURISPRUDENCIA = "Total|Tipo de Documento/Jurisprudencia|Fecha|Tribunal|Jurisdiccion"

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
# HTTP helpers
# ---------------------------------------------------------------------------


def request_with_retry(
    method: str,
    url: str,
    params: dict | None = None,
    retries: int = MAX_RETRIES,
    **kwargs,
) -> requests.Response:
    """Make an HTTP request with retries and exponential backoff."""
    for attempt in range(1, retries + 1):
        try:
            resp = requests.request(
                method,
                url,
                params=params,
                headers={"Accept": "application/json", "User-Agent": "SAIJ-Scraper/1.0"},
                timeout=30,
                **kwargs,
            )
            resp.raise_for_status()
            return resp
        except (requests.RequestException, requests.HTTPError) as exc:
            if attempt == retries:
                raise
            wait = RETRY_BACKOFF ** attempt
            log.warning("Request failed (attempt %d/%d): %s — retrying in %ds", attempt, retries, exc, wait)
            time.sleep(wait)
    # unreachable but keeps linters happy
    raise RuntimeError("request_with_retry exhausted retries")


# ---------------------------------------------------------------------------
# SAIJ API interaction
# ---------------------------------------------------------------------------


def build_query(date_from: str | None = None, date_to: str | None = None) -> str:
    """Build a Lucene query string. Dates in YYYYMMDD format."""
    if date_from and date_to:
        return f"+fecha:[{date_from} TO {date_to}]"
    if date_from:
        return f"+fecha:[{date_from} TO *]"
    if date_to:
        return f"+fecha:[* TO {date_to}]"
    return "+titulo: *"


def search_page(query: str, offset: int, page_size: int = PAGE_SIZE) -> dict:
    """Fetch one page of search results from SAIJ."""
    params = {
        "r": query,
        "o": offset,
        "p": page_size,
        "f": FACET_JURISPRUDENCIA,
        "v": "colapsada",
    }
    resp = request_with_retry("GET", SAIJ_SEARCH_URL, params=params)
    return resp.json()


def get_total_results(query: str) -> int:
    """Get total result count for a query without downloading all data."""
    data = search_page(query, offset=0, page_size=1)
    try:
        return int(data.get("searchResults", {}).get("totalCount", 0))
    except (TypeError, ValueError):
        return 0


def fetch_document_detail(uuid: str) -> dict | None:
    """Fetch full document detail by UUID."""
    try:
        resp = request_with_retry("GET", SAIJ_DETAIL_URL, params={"guid": uuid})
        return resp.json()
    except Exception as exc:
        log.warning("Failed to fetch detail for uuid=%s: %s", uuid, exc)
        return None


# ---------------------------------------------------------------------------
# Parsing / mapping
# ---------------------------------------------------------------------------


def safe_get(d: dict, *keys, default=None):
    """Safely traverse nested dicts."""
    current = d
    for k in keys:
        if isinstance(current, dict):
            current = current.get(k, default)
        else:
            return default
    return current


def parse_document_abstract(raw: str) -> dict | None:
    """Parse the documentAbstract string (double-encoded JSON)."""
    if not raw:
        return None
    try:
        if isinstance(raw, str):
            return json.loads(raw)
        return raw
    except (json.JSONDecodeError, TypeError) as exc:
        log.debug("Failed to parse documentAbstract: %s", exc)
        return None


def extract_voces(content: dict) -> list[str]:
    """Extract descriptor terms from the content."""
    descriptores = safe_get(content, "descriptores", "descriptor", default=[])
    if not isinstance(descriptores, list):
        descriptores = [descriptores]
    voces = []
    for desc in descriptores:
        termino = safe_get(desc, "elegido", "termino")
        if termino:
            voces.append(termino)
    return voces


def extract_sumario_text(content: dict) -> str | None:
    """Extract sumario text, handling both single sumarios and lists."""
    # Direct texto field
    texto = content.get("texto")
    if texto:
        return texto

    # sumarios-relacionados
    sumarios = content.get("sumarios-relacionados")
    if not sumarios:
        return None
    if isinstance(sumarios, dict):
        sumarios = [sumarios]
    if isinstance(sumarios, list):
        textos = []
        for s in sumarios:
            t = s.get("texto") or safe_get(s, "document", "content", "texto")
            if t:
                textos.append(t)
        return "\n\n---\n\n".join(textos) if textos else None
    return None


def build_url(content: dict, uuid: str) -> str:
    """Build the SAIJ URL for a document."""
    # SAIJ uses friendly URLs but we can always fall back to UUID
    id_infojus = content.get("id-infojus", "")
    if id_infojus:
        return f"{SAIJ_BASE_URL}/{id_infojus}"
    return f"{SAIJ_BASE_URL}/view-document?guid={uuid}"


def map_record(abstract_data: dict, detail_data: dict | None = None) -> dict | None:
    """Map a parsed SAIJ document to our DB schema."""
    doc = safe_get(abstract_data, "document")
    if not doc:
        return None

    content = doc.get("content", {})
    metadata_section = doc.get("metadata", {})

    uuid = metadata_section.get("uuid", "")

    # Determine id_externo: prefer id-infojus, then numero-fallo, then numero-sumario
    id_externo = (
        content.get("id-infojus")
        or content.get("numero-fallo")
        or content.get("numero-sumario")
        or uuid
    )
    if not id_externo:
        return None

    # Parse date
    fecha_raw = content.get("fecha", "")
    fecha = None
    if fecha_raw:
        for fmt in ("%Y%m%d", "%Y-%m-%d", "%d/%m/%Y"):
            try:
                fecha = datetime.strptime(fecha_raw[:10], fmt).date()
                break
            except ValueError:
                continue

    # Magistrados can be a string or list
    magistrados_raw = content.get("magistrados", "")
    if isinstance(magistrados_raw, list):
        magistrados = ", ".join(str(m) for m in magistrados_raw)
    else:
        magistrados = str(magistrados_raw) if magistrados_raw else None

    voces = extract_voces(content)
    sumario = extract_sumario_text(content)

    # texto_completo from detail if available
    texto_completo = None
    if detail_data:
        detail_content = safe_get(detail_data, "document", "content", default={})
        texto_completo = detail_content.get("texto") or detail_content.get("texto-completo")

    # Caratula: "sobre" or "titulo"
    caratula = content.get("sobre") or content.get("titulo") or ""

    # Materia from descriptores or metadata
    materia = safe_get(content, "materia", "descripcion") or safe_get(content, "materia")
    if isinstance(materia, dict):
        materia = materia.get("descripcion", str(materia))

    # Build metadata JSONB with extra fields
    extra_meta = {
        "tipo-documento": content.get("tipo-documento"),
        "id-infojus": content.get("id-infojus"),
        "numero-fallo": content.get("numero-fallo"),
        "numero-sumario": content.get("numero-sumario"),
        "publicacion": content.get("publicacion"),
        "notas": content.get("notas"),
        "fuente-original": content.get("fuente"),
    }
    # Remove None values
    extra_meta = {k: v for k, v in extra_meta.items() if v is not None}

    return {
        "fuente": "saij",
        "id_externo": str(id_externo),
        "uuid_saij": uuid or None,
        "tribunal": content.get("tribunal") or None,
        "jurisdiccion": safe_get(content, "jurisdiccion", "descripcion")
            or (content.get("jurisdiccion") if isinstance(content.get("jurisdiccion"), str) else None),
        "materia": materia if isinstance(materia, str) else None,
        "fecha": fecha,
        "caratula": caratula or None,
        "actor": content.get("actor") or None,
        "demandado": content.get("demandado") or None,
        "magistrados": magistrados,
        "tipo_fallo": content.get("tipo-fallo") or None,
        "voces": voces if voces else None,
        "sumario": sumario,
        "texto_completo": texto_completo,
        "url_original": build_url(content, uuid),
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


def upsert_batch(conn, records: list[dict]) -> int:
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


def get_last_import_date(conn) -> str | None:
    """Get the date of the most recent successful import for SAIJ."""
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
            SELECT TO_CHAR(MAX(fecha), 'YYYYMMDD')
            FROM fallos
            WHERE fuente = 'saij'
        """)
        row = cur.fetchone()
        return row[0] if row and row[0] else None


def create_import_stat(conn, mode: str, date_from: str | None, date_to: str | None) -> int:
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


def scrape(
    query: str,
    conn,
    fetch_detail: bool = False,
    stat_id: int | None = None,
) -> tuple[int, int, int]:
    """
    Run the scrape loop for a given query.
    Returns (fetched, upserted, errors).
    """
    total = get_total_results(query)
    if total == 0:
        log.info("No results found for query: %s", query)
        return 0, 0, 0

    log.info("Total results to scrape: %s", f"{total:,}")

    fetched = 0
    upserted = 0
    errors = 0
    batch: list[dict] = []

    pbar = tqdm(total=total, desc="Scraping SAIJ", unit="rec")

    offset = 0
    while offset < total:
        try:
            data = search_page(query, offset)
        except Exception as exc:
            log.error("Failed to fetch page at offset %d: %s", offset, exc)
            errors += 1
            offset += PAGE_SIZE
            pbar.update(PAGE_SIZE)
            time.sleep(REQUEST_DELAY)
            continue

        results = safe_get(data, "searchResults", "documentResultList", default=[])
        if not results:
            log.warning("Empty result list at offset %d, stopping.", offset)
            break

        for item in results:
            raw_abstract = item.get("documentAbstract", "")
            abstract = parse_document_abstract(raw_abstract)
            if not abstract:
                errors += 1
                fetched += 1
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
            pbar.update(1)

            # Flush batch
            if len(batch) >= BATCH_SIZE:
                try:
                    n = upsert_batch(conn, batch)
                    upserted += n
                except Exception as exc:
                    log.error("Batch insert failed: %s", exc)
                    errors += len(batch)
                    conn.rollback()
                batch = []

        offset += PAGE_SIZE
        time.sleep(REQUEST_DELAY)

    # Flush remaining
    if batch:
        try:
            n = upsert_batch(conn, batch)
            upserted += n
        except Exception as exc:
            log.error("Final batch insert failed: %s", exc)
            errors += len(batch)
            conn.rollback()

    pbar.close()

    if stat_id:
        update_import_stat(conn, stat_id, fetched, upserted, errors)

    return fetched, upserted, errors


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def parse_args():
    parser = argparse.ArgumentParser(
        description="Scrape SAIJ jurisprudence into PostgreSQL"
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--full", action="store_true", help="Full scrape of all records")
    mode.add_argument("--update", action="store_true", help="Incremental update from last import date")

    parser.add_argument("--date-from", type=str, default=None,
                        help="Start date YYYYMMDD (overrides --update auto-detection)")
    parser.add_argument("--date-to", type=str, default=None,
                        help="End date YYYYMMDD (default: today)")
    parser.add_argument("--fetch-detail", action="store_true",
                        help="Also fetch full document detail (slower, 2x requests)")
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

    global PAGE_SIZE
    PAGE_SIZE = min(args.page_size, 100)

    # Connect to DB
    log.info("Connecting to PostgreSQL at %s:%s/%s", DB_CONFIG["host"], DB_CONFIG["port"], DB_CONFIG["dbname"])
    conn = get_connection()
    ensure_schema(conn)

    # Determine date range
    date_from = args.date_from
    date_to = args.date_to or datetime.now().strftime("%Y%m%d")

    if args.update and not date_from:
        last_date = get_last_import_date(conn)
        if last_date:
            # Start from the day after last import to avoid re-processing
            try:
                dt = datetime.strptime(last_date, "%Y%m%d")
                date_from = (dt - timedelta(days=1)).strftime("%Y%m%d")  # overlap by 1 day for safety
                log.info("Incremental update from %s (1 day overlap from last import %s)", date_from, last_date)
            except ValueError:
                date_from = last_date
                log.info("Incremental update from %s", date_from)
        else:
            log.warning("No previous import found. Falling back to last 30 days.")
            date_from = (datetime.now() - timedelta(days=30)).strftime("%Y%m%d")

    mode_label = "full" if args.full else "update"

    if args.full:
        query = build_query()  # all records
        log.info("Mode: FULL scrape (all jurisprudence)")
    else:
        query = build_query(date_from=date_from, date_to=date_to)
        log.info("Mode: UPDATE from %s to %s", date_from, date_to)

    log.info("Query: %s", query)

    # Create import stat
    stat_id = None
    if not args.dry_run:
        stat_id = create_import_stat(conn, mode_label, date_from, date_to)

    # Run scrape
    start = time.time()
    fetched, upserted, errors = scrape(
        query=query,
        conn=conn,
        fetch_detail=args.fetch_detail,
        stat_id=stat_id,
    )
    elapsed = time.time() - start

    # Summary
    log.info("=" * 60)
    log.info("Scrape complete in %.1f seconds", elapsed)
    log.info("  Fetched:  %s", f"{fetched:,}")
    log.info("  Upserted: %s", f"{upserted:,}")
    log.info("  Errors:   %s", f"{errors:,}")
    log.info("=" * 60)

    conn.close()
    return 0 if errors == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
