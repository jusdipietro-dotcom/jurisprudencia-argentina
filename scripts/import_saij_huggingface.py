import os
#!/usr/bin/env python3
"""
Import SAIJ jurisprudence dataset from HuggingFace into PostgreSQL.

Dataset: marianbasti/jurisprudencia-Argentina-SAIJ (~900K records)
Uses streaming to avoid downloading the entire dataset at once.
Supports resuming from last imported record.
"""

import json
import logging
import sys
import time
from datetime import datetime, date
from typing import Any, Optional

import psycopg2
import psycopg2.extras
from datasets import load_dataset
from tqdm import tqdm

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

DATASET_NAME = "marianbasti/jurisprudencia-Argentina-SAIJ"
FUENTE = "saij"

DB_CONFIG = {
    "host": os.environ.get("DB_HOST", "siteai-db"),
    "port": int(os.environ.get("DB_PORT", "5432")),
    "dbname": os.environ.get("DB_NAME", "jurisprudencia"),
    "user": os.environ.get("DB_USER", "postgres"),
    "password": os.environ.get("DB_PASSWORD", ""),
}

BATCH_SIZE = 1000
STATS_EVERY = 10_000
# Minimo de caracteres en texto_completo para considerar el fallo valido.
# 0 = importar todos; 200+ = solo fallos con texto completo real (filtra stubs/sumarios)
MIN_TEXTO_COMPLETO_CHARS = int(os.environ.get("MIN_TEXTO_COMPLETO_CHARS", "500"))

SAIJ_BASE_URL = "http://www.saij.gob.ar/docs-f/fallos"

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler("import_saij.log", encoding="utf-8"),
    ],
)
log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def safe_get(record: dict, *keys, default=None) -> Any:
    """Try multiple possible field names (kebab-case, snake_case, etc.)."""
    for key in keys:
        if key in record and record[key] is not None:
            return record[key]
    return default


def parse_date(value: Any) -> Optional[date]:
    """Parse a date from various formats. Returns None on failure."""
    if value is None:
        return None
    if isinstance(value, date):
        return value
    if isinstance(value, datetime):
        return value.date()
    s = str(value).strip()
    if not s:
        return None
    for fmt in ("%Y-%m-%d", "%d/%m/%Y", "%Y-%m-%dT%H:%M:%S", "%d-%m-%Y", "%Y%m%d"):
        try:
            return datetime.strptime(s, fmt).date()
        except ValueError:
            continue
    # Try extracting just the date portion if longer string
    try:
        return datetime.fromisoformat(s[:10]).date()
    except Exception:
        return None


def extract_voces(record: dict) -> Optional[list]:
    """Extract voces/descriptores as a list of strings."""
    descriptores = safe_get(record, "descriptores", "descriptors", "voces")
    if descriptores is None:
        return None

    result = []
    # Handle nested SAIJ format: {'descriptor': [{'elegido': {'termino': 'despido'}, ...}]}
    if isinstance(descriptores, dict) and "descriptor" in descriptores:
        descriptores = descriptores["descriptor"]
        if isinstance(descriptores, str):
            # Sometimes it's a JSON string
            try:
                descriptores = json.loads(descriptores)
            except (json.JSONDecodeError, TypeError):
                pass

    if isinstance(descriptores, list):
        for item in descriptores:
            if isinstance(item, dict):
                # SAIJ nested format: {'elegido': {'termino': 'despido'}}
                elegido = item.get("elegido", {})
                if isinstance(elegido, dict):
                    termino = elegido.get("termino")
                    if termino:
                        result.append(str(termino).strip())
                        continue
                termino = item.get("termino") or item.get("descripcion") or item.get("nombre")
                if termino:
                    result.append(str(termino).strip())
            elif isinstance(item, str):
                result.append(item.strip())
    elif isinstance(descriptores, str):
        # Might be semicolon or comma separated
        for sep in (";", ","):
            if sep in descriptores:
                result = [v.strip() for v in descriptores.split(sep) if v.strip()]
                break
        if not result:
            result = [descriptores.strip()]

    return result if result else None


def extract_jurisdiccion(record: dict) -> Optional[str]:
    """Extract jurisdiccion, handling nested dicts."""
    j = safe_get(record, "jurisdiccion", "jurisdicción")
    if j is None:
        return None
    if isinstance(j, dict):
        return j.get("descripcion") or j.get("nombre") or j.get("id")
    return str(j).strip() or None


def build_url(record: dict) -> Optional[str]:
    """Build URL from friendly-url or id-infojus."""
    friendly = safe_get(record, "friendly-url", "friendly_url", "friendlyUrl")
    if friendly:
        url = str(friendly).strip()
        if url.startswith("http"):
            return url
        return f"http://www.saij.gob.ar/{url}"

    id_infojus = safe_get(record, "id-infojus", "id_infojus", "idInfojus")
    if id_infojus:
        return f"{SAIJ_BASE_URL}/{id_infojus}"

    return None


def extract_id_externo(record: dict) -> str:
    """Extract a unique external ID."""
    id_val = safe_get(
        record,
        "id-infojus", "id_infojus", "idInfojus",
        "uuid", "id", "_id",
    )
    if id_val is not None:
        return str(id_val).strip()
    # Fallback: hash of tribunal + fecha + caratula
    parts = [
        safe_get(record, "tribunal", default=""),
        safe_get(record, "fecha", default=""),
        safe_get(record, "caratula", "titulo", default=""),
    ]
    import hashlib
    return hashlib.md5("|".join(str(p) for p in parts).encode()).hexdigest()


def build_metadata(record: dict, mapped_keys: set) -> dict:
    """Collect all fields not already mapped into metadata JSONB."""
    meta = {}
    for k, v in record.items():
        if k not in mapped_keys and v is not None:
            # Convert non-serializable types
            if isinstance(v, (date, datetime)):
                meta[k] = str(v)
            else:
                meta[k] = v
    return meta


# Fields we explicitly map (used to build metadata from leftovers)
MAPPED_SOURCE_KEYS = {
    "id-infojus", "id_infojus", "idInfojus", "uuid", "id", "_id",
    "tribunal",
    "jurisdiccion", "jurisdicción",
    "provincia",
    "materia",
    "fecha",
    "caratula", "titulo",
    "actor",
    "demandado",
    "magistrados",
    "descriptores", "descriptors", "voces",
    "texto", "sumario",
    "texto-completo", "texto_completo", "textoCompleto",
    "friendly-url", "friendly_url", "friendlyUrl",
}


def map_record(record: dict) -> dict:
    """Map a HuggingFace record to our DB schema."""
    voces = extract_voces(record)

    mapped = {
        "fuente": FUENTE,
        "id_externo": extract_id_externo(record),
        "tribunal": safe_get(record, "tribunal"),
        "jurisdiccion": extract_jurisdiccion(record),
        "provincia": safe_get(record, "provincia"),
        "materia": safe_get(record, "materia"),
        "fecha": parse_date(safe_get(record, "fecha")),
        "caratula": safe_get(record, "caratula", "titulo"),
        "actor": safe_get(record, "actor"),
        "demandado": safe_get(record, "demandado"),
        "magistrados": safe_get(record, "magistrados"),
        "voces": voces,
        "sumario": safe_get(record, "texto", "sumario"),
        "texto_completo": safe_get(
            record, "texto-completo", "texto_completo", "textoCompleto"
        ),
        "url_original": build_url(record),
        "metadata": json.dumps(
            build_metadata(record, MAPPED_SOURCE_KEYS), ensure_ascii=False, default=str
        ),
    }

    # Truncate strings that might exceed reasonable limits
    for field in ("tribunal", "jurisdiccion", "provincia", "materia", "caratula", "actor", "demandado"):
        if mapped[field] and isinstance(mapped[field], str):
            mapped[field] = mapped[field][:1000]

    if mapped["magistrados"] and isinstance(mapped["magistrados"], list):
        mapped["magistrados"] = ", ".join(str(m) for m in mapped["magistrados"])
    elif mapped["magistrados"] and not isinstance(mapped["magistrados"], str):
        mapped["magistrados"] = str(mapped["magistrados"])

    return mapped


# ---------------------------------------------------------------------------
# Database setup
# ---------------------------------------------------------------------------

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS fallos (
    id BIGSERIAL PRIMARY KEY,
    fuente VARCHAR(50) NOT NULL DEFAULT 'saij',
    id_externo VARCHAR(500) NOT NULL,
    tribunal VARCHAR(1000),
    jurisdiccion VARCHAR(500),
    provincia VARCHAR(500),
    materia VARCHAR(500),
    fecha DATE,
    caratula TEXT,
    actor TEXT,
    demandado TEXT,
    magistrados TEXT,
    voces TEXT[],
    sumario TEXT,
    texto_completo TEXT,
    url_original TEXT,
    metadata JSONB DEFAULT '{}',
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE(fuente, id_externo)
);

CREATE INDEX IF NOT EXISTS idx_fallos_fuente ON fallos(fuente);
CREATE INDEX IF NOT EXISTS idx_fallos_fecha ON fallos(fecha);
CREATE INDEX IF NOT EXISTS idx_fallos_tribunal ON fallos(tribunal);
CREATE INDEX IF NOT EXISTS idx_fallos_jurisdiccion ON fallos(jurisdiccion);
CREATE INDEX IF NOT EXISTS idx_fallos_voces ON fallos USING GIN(voces);
CREATE INDEX IF NOT EXISTS idx_fallos_metadata ON fallos USING GIN(metadata);
"""

CREATE_STATS_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS import_stats (
    id SERIAL PRIMARY KEY,
    fuente VARCHAR(50) NOT NULL,
    started_at TIMESTAMPTZ DEFAULT NOW(),
    last_updated_at TIMESTAMPTZ DEFAULT NOW(),
    records_processed BIGINT DEFAULT 0,
    records_inserted BIGINT DEFAULT 0,
    records_updated BIGINT DEFAULT 0,
    records_failed BIGINT DEFAULT 0,
    last_id_externo VARCHAR(500),
    status VARCHAR(50) DEFAULT 'running',
    error_log TEXT
);
"""

UPSERT_SQL = """
INSERT INTO fallos (
    fuente, id_externo, tribunal, jurisdiccion, provincia, materia,
    fecha, caratula, actor, demandado, magistrados, voces,
    sumario, texto_completo, url_original, metadata, updated_at
) VALUES %s
ON CONFLICT (fuente, id_externo) DO UPDATE SET
    tribunal = EXCLUDED.tribunal,
    jurisdiccion = EXCLUDED.jurisdiccion,
    provincia = EXCLUDED.provincia,
    materia = EXCLUDED.materia,
    fecha = EXCLUDED.fecha,
    caratula = EXCLUDED.caratula,
    actor = EXCLUDED.actor,
    demandado = EXCLUDED.demandado,
    magistrados = EXCLUDED.magistrados,
    voces = EXCLUDED.voces,
    sumario = EXCLUDED.sumario,
    texto_completo = EXCLUDED.texto_completo,
    url_original = EXCLUDED.url_original,
    metadata = EXCLUDED.metadata,
    updated_at = NOW()
"""


def init_db(conn):
    """Ensure import_stats table exists. The fallos table is created by the VPS schema migration."""
    with conn.cursor() as cur:
        # Don't create fallos table - it already exists on VPS with tsvector generated column
        # Only ensure import_stats exists
        cur.execute(CREATE_STATS_TABLE_SQL)
    conn.commit()
    log.info("Database import_stats table ensured.")


def get_last_processed(conn) -> Optional[str]:
    """Get the last successfully processed id_externo for resume support."""
    with conn.cursor() as cur:
        cur.execute("""
            SELECT last_id_externo, records_processed
            FROM import_stats
            WHERE fuente = %s AND status IN ('running', 'paused')
            ORDER BY started_at DESC
            LIMIT 1
        """, (FUENTE,))
        row = cur.fetchone()
        if row and row[0]:
            log.info(f"Found resume point: last_id_externo={row[0]}, records_processed={row[1]}")
            return row[0]
    return None


def create_import_run(conn) -> int:
    """Create a new import_stats row and return its ID."""
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO import_stats (fuente, status)
            VALUES (%s, 'running')
            RETURNING id
        """, (FUENTE,))
        run_id = cur.fetchone()[0]
    conn.commit()
    return run_id


def update_import_stats(conn, run_id: int, processed: int, inserted: int,
                        updated: int, failed: int, last_id: str, status: str = "running"):
    """Update the import_stats row."""
    with conn.cursor() as cur:
        cur.execute("""
            UPDATE import_stats SET
                last_updated_at = NOW(),
                records_processed = %s,
                records_inserted = %s,
                records_updated = %s,
                records_failed = %s,
                last_id_externo = %s,
                status = %s
            WHERE id = %s
        """, (processed, inserted, updated, failed, last_id, status, run_id))
    conn.commit()


# ---------------------------------------------------------------------------
# Main import logic
# ---------------------------------------------------------------------------

def record_to_tuple(rec: dict) -> tuple:
    """Convert mapped record dict to a tuple for execute_values."""
    return (
        rec["fuente"],
        rec["id_externo"],
        rec["tribunal"],
        rec["jurisdiccion"],
        rec["provincia"],
        rec["materia"],
        rec["fecha"],
        rec["caratula"],
        rec["actor"],
        rec["demandado"],
        rec["magistrados"],
        rec["voces"],
        rec["sumario"],
        rec["texto_completo"],
        rec["url_original"],
        rec["metadata"],
        datetime.utcnow(),  # updated_at
    )


def flush_batch(conn, batch: list, stats: dict):
    """Insert a batch of records using execute_values."""
    if not batch:
        return

    tuples = []
    for rec in batch:
        try:
            mapped = map_record(rec)
            tuples.append(record_to_tuple(mapped))
            stats["last_id"] = mapped["id_externo"]
        except Exception as e:
            stats["failed"] += 1
            log.warning(f"Failed to map record: {e}")

    if not tuples:
        return

    # Deduplicate within batch by id_externo (index 1) to avoid
    # "ON CONFLICT DO UPDATE command cannot affect row a second time"
    seen = {}
    for t in tuples:
        seen[t[1]] = t  # last one wins
    tuples = list(seen.values())

    try:
        with conn.cursor() as cur:
            psycopg2.extras.execute_values(
                cur,
                UPSERT_SQL,
                tuples,
                template="(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                page_size=BATCH_SIZE,
            )
            # rowcount reflects inserts + updates
            affected = cur.rowcount
            stats["inserted"] += affected
        conn.commit()
    except Exception as e:
        conn.rollback()
        stats["failed"] += len(tuples)
        log.error(f"Batch insert failed ({len(tuples)} records): {e}")


def heartbeat(conn, status: str, details: dict = None):
    """Inserta una fila de heartbeat en import_stats para tracking externo."""
    try:
        cur = conn.cursor()
        cur.execute(
            "INSERT INTO import_stats (fuente, started_at, mode, status, details) "
            "VALUES (%s, NOW(), %s, %s, %s)",
            ("heartbeat", "preflight", status, json.dumps(details or {})),
        )
        conn.commit()
        cur.close()
    except Exception as e:
        log.warning("heartbeat fail: %s", e)


def run_import():
    """Main import function."""
    log.info("=" * 70)
    log.info(f"Starting SAIJ import from HuggingFace: {DATASET_NAME}")
    log.info("=" * 70)

    # Connect to PostgreSQL
    log.info(f"Connecting to PostgreSQL at {DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['dbname']}")
    conn = psycopg2.connect(**DB_CONFIG)
    conn.set_client_encoding("UTF8")
    log.info("Connected to PostgreSQL.")
    heartbeat(conn, "db_connected", {"db": DB_CONFIG['dbname'], "host": DB_CONFIG['host']})

    # Initialize tables
    init_db(conn)

    # Check for resume point
    resume_from = get_last_processed(conn)
    run_id = create_import_run(conn)

    # Load dataset in streaming mode
    log.info("Loading HuggingFace dataset in streaming mode...")
    heartbeat(conn, "loading_hf_dataset", {"dataset": DATASET_NAME})
    try:
        ds = load_dataset(DATASET_NAME, split="train", streaming=True)
        heartbeat(conn, "hf_dataset_loaded_train_split")
    except Exception as e:
        heartbeat(conn, "hf_train_split_failed", {"error": str(e)[:300]})
        log.error(f"Failed to load dataset: {e}")
        log.info("Trying without specifying split...")
        ds = load_dataset(DATASET_NAME, streaming=True)
        heartbeat(conn, "hf_dataset_loaded_default")
        # Try to get the first available split
        if hasattr(ds, "keys"):
            split_name = list(ds.keys())[0]
            log.info(f"Using split: {split_name}")
            ds = ds[split_name]

    log.info("Dataset stream ready. Starting import...")

    # Print first record structure for debugging
    first_logged = False

    stats = {
        "processed": 0,
        "inserted": 0,
        "updated": 0,
        "failed": 0,
        "last_id": "",
    }
    batch = []
    skipping = resume_from is not None
    skip_count = 0
    start_time = time.time()

    pbar = tqdm(desc="Importing SAIJ", unit=" records", dynamic_ncols=True)

    try:
        for record in ds:
            # Resume logic: skip until we find the last processed record
            if skipping:
                current_id = extract_id_externo(record)
                skip_count += 1
                if skip_count % 10000 == 0:
                    pbar.set_postfix_str(f"Skipping to resume point... ({skip_count:,} skipped)")
                if current_id == resume_from:
                    skipping = False
                    log.info(f"Resume point found after skipping {skip_count:,} records. Continuing import...")
                continue

            # Log first record structure
            if not first_logged:
                log.info(f"First record fields: {list(record.keys())}")
                log.info(f"Sample record (first 5 fields): { {k: str(v)[:100] for k, v in list(record.items())[:5]} }")
                first_logged = True

            # FILTRO: solo importar fallos con texto completo real
            if MIN_TEXTO_COMPLETO_CHARS > 0:
                texto = safe_get(record, "texto-completo", "texto_completo", "textoCompleto")
                if not texto or len(str(texto).strip()) < MIN_TEXTO_COMPLETO_CHARS:
                    stats["skipped_no_texto"] = stats.get("skipped_no_texto", 0) + 1
                    if stats["skipped_no_texto"] % 5000 == 0:
                        pbar.set_postfix_str(f"sin_texto={stats['skipped_no_texto']:,} ins={stats['inserted']:,}")
                    continue

            batch.append(record)
            stats["processed"] += 1

            if len(batch) >= BATCH_SIZE:
                flush_batch(conn, batch, stats)
                batch = []
                pbar.update(BATCH_SIZE)

            # Periodic stats
            if stats["processed"] % STATS_EVERY == 0:
                elapsed = time.time() - start_time
                rate = stats["processed"] / elapsed if elapsed > 0 else 0
                pbar.set_postfix_str(
                    f"ins={stats['inserted']:,} fail={stats['failed']:,} "
                    f"rate={rate:.0f}/s"
                )
                update_import_stats(
                    conn, run_id,
                    stats["processed"], stats["inserted"],
                    stats["updated"], stats["failed"],
                    stats["last_id"],
                )

        # Flush remaining batch
        if batch:
            flush_batch(conn, batch, stats)
            pbar.update(len(batch))

        pbar.close()

        # Final stats update
        elapsed = time.time() - start_time
        update_import_stats(
            conn, run_id,
            stats["processed"], stats["inserted"],
            stats["updated"], stats["failed"],
            stats["last_id"], status="completed",
        )

        log.info("=" * 70)
        log.info("IMPORT COMPLETE")
        log.info(f"  Records processed: {stats['processed']:,}")
        log.info(f"  Records inserted/updated: {stats['inserted']:,}")
        log.info(f"  Records failed: {stats['failed']:,}")
        log.info(f"  Total time: {elapsed:.1f}s ({elapsed/60:.1f} min)")
        if stats["processed"] > 0:
            log.info(f"  Average rate: {stats['processed']/elapsed:.0f} records/s")
        log.info("=" * 70)

    except KeyboardInterrupt:
        # Flush what we have and save progress
        log.info("\nInterrupted by user. Saving progress...")
        if batch:
            flush_batch(conn, batch, stats)
        update_import_stats(
            conn, run_id,
            stats["processed"], stats["inserted"],
            stats["updated"], stats["failed"],
            stats["last_id"], status="paused",
        )
        pbar.close()
        log.info(f"Progress saved. Processed {stats['processed']:,} records. Resume will skip to last record.")

    except Exception as e:
        log.error(f"Import failed with error: {e}", exc_info=True)
        update_import_stats(
            conn, run_id,
            stats["processed"], stats["inserted"],
            stats["updated"], stats["failed"],
            stats["last_id"], status="failed",
        )
        raise

    finally:
        conn.close()
        log.info("Database connection closed.")


if __name__ == "__main__":
    run_import()
