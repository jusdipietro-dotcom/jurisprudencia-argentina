import os
#!/usr/bin/env python3
"""
SCBA Sentencias Scraper
========================
Scrapes sentencias from Suprema Corte de Buenos Aires (SCBA) public registry.

Sources:
  - sentencias-corte.scba.gov.ar  (Corte Suprema PBA)
  - sentencias-camara.scba.gov.ar (Camaras y TCP)
  - sentencias.scba.gov.ar        (Primera instancia)

API: POST BuscarRegistrosPorFechaYOrganismo (JSON, no auth, no captcha for search)

Usage:
  python scraper_scba.py --full
  python scraper_scba.py --full --source corte
  python scraper_scba.py --update
  python scraper_scba.py --date-from 2024/01 --date-to 2024/12
"""

import argparse
import json
import logging
import sys
import time
from datetime import datetime, timedelta
from typing import Optional

import psycopg2
import psycopg2.extras
import requests
from tqdm import tqdm

DB_CONFIG = {
    "host": os.environ.get("DB_HOST", "siteai-db"),
    "port": int(os.environ.get("DB_PORT", "5432")),
    "dbname": os.environ.get("DB_NAME", "jurisprudencia"),
    "user": os.environ.get("DB_USER", "postgres"),
    "password": os.environ.get("DB_PASSWORD", ""),
}

SOURCES = {
    "corte": {
        "base_url": "https://sentencias-corte.scba.gov.ar",
        "label": "SCBA Corte Suprema",
        "fuente": "scba_corte",
    },
    "camara": {
        "base_url": "https://sentencias-camara.scba.gov.ar",
        "label": "SCBA Camaras y TCP",
        "fuente": "scba_camara",
    },
    "primera": {
        "base_url": "https://sentencias.scba.gov.ar",
        "label": "SCBA Primera Instancia",
        "fuente": "scba_primera",
    },
}

BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)

REQUEST_DELAY = 0.3
MAX_RETRIES = 3
BATCH_SIZE = 100

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("scba_scraper")


def get_session(base_url: str) -> requests.Session:
    """Create a session with SCBA cookies."""
    session = requests.Session()
    session.headers.update({
        "User-Agent": BROWSER_UA,
        "Accept": "application/json, text/javascript, */*; q=0.01",
        "Content-Type": "application/json; charset=UTF-8",
        "X-Requested-With": "XMLHttpRequest",
        "Origin": base_url,
        "Referer": f"{base_url}/",
    })
    # Visit homepage first for cookies
    for attempt in range(1, 4):
        try:
            resp = session.get(f"{base_url}/", timeout=30)
            resp.raise_for_status()
            log.info("Session for %s initialized", base_url)
            return session
        except Exception as exc:
            if attempt == 3:
                raise
            log.warning("Session init failed (attempt %d): %s", attempt, exc)
            time.sleep(5 * attempt)
    return session


def get_organismos(session: requests.Session, base_url: str) -> list:
    """Get list of organisms (courts) for a registry."""
    # Try SENTENCIAS registry (id=2 typically)
    try:
        url = f"{base_url}/RegistroElectronico/OrganismosDeUnRegistro"
        resp = session.get(url, params={"idRegistro": "2"}, timeout=30)
        if resp.status_code == 200:
            data = resp.json()
            if data:
                return data
    except Exception:
        pass
    # Try without id
    try:
        resp = session.get(url, params={"idRegistro": "1"}, timeout=30)
        if resp.status_code == 200:
            return resp.json()
    except Exception:
        pass
    return []


def search_sentencias(
    session: requests.Session,
    base_url: str,
    fecha_desde: str,
    fecha_hasta: str,
    id_organismo: str = "",
    nombre_organismo: str = "",
    texto: str = "",
) -> list:
    """Search for sentencias in a date range. Returns list of results."""
    url = f"{base_url}/RegistroElectronico/BuscarRegistrosPorFechaYOrganismo"
    payload = {
        "fDesde": fecha_desde,
        "fHasta": fecha_hasta,
        "texoIncluido": texto,
        "idOrganismo": id_organismo,
        "idRegistro": "2",  # SENTENCIAS
        "nombreOrganismo": nombre_organismo,
        "registro": "REGISTRO DE SENTENCIAS",
    }

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = session.post(url, json=payload, timeout=60)
            resp.raise_for_status()
            data = resp.json()
            if isinstance(data, list):
                return data
            if isinstance(data, dict) and "data" in data:
                return data["data"]
            return []
        except Exception as exc:
            if attempt == MAX_RETRIES:
                log.error("Search failed after %d attempts: %s", MAX_RETRIES, exc)
                return []
            wait = 5 * attempt
            log.warning("Search failed (attempt %d): %s -- retrying in %ds", attempt, exc, wait)
            time.sleep(wait)
    return []


def get_document_text(session: requests.Session, base_url: str, id_codigo: str) -> Optional[str]:
    """Fetch document text (without CAPTCHA - may fail for PDFs)."""
    url = f"{base_url}/RegistroElectronico/ObtenerRegistroVisualizar/"
    try:
        resp = session.post(url, json={"idCodigoAcceso": id_codigo}, timeout=30)
        if resp.status_code == 200:
            data = resp.json()
            if isinstance(data, dict):
                return data.get("texto") or data.get("contenido") or None
            if isinstance(data, str):
                return data if len(data) > 50 else None
        return None
    except Exception:
        return None


def parse_record(item: dict, fuente: str) -> Optional[dict]:
    """Parse a SCBA sentencia record into our DB schema."""
    # Fields vary by source but typically include:
    # nroRegistro, fechaRegistro, nroExpediente, caratula, organismo, etc.
    id_externo = item.get("nroRegistro") or item.get("idCodigoAcceso") or item.get("id")
    if not id_externo:
        return None
    id_externo = str(id_externo)

    # Parse date
    fecha = None
    fecha_raw = item.get("fechaRegistro") or item.get("fecha")
    if fecha_raw:
        for fmt in ("%d/%m/%Y", "%Y-%m-%d", "%d-%m-%Y"):
            try:
                fecha = datetime.strptime(str(fecha_raw)[:10], fmt).date()
                break
            except ValueError:
                continue

    caratula = item.get("caratula") or item.get("caratulaReg") or None
    organismo = item.get("organismo") or item.get("nombreOrganismo") or None
    nro_expediente = item.get("nroExpediente") or item.get("nroExp") or None

    # Try to extract actor/demandado from caratula "ACTOR c/ DEMANDADO s/ MATERIA"
    actor = None
    demandado = None
    materia = None
    if caratula:
        parts_c = caratula.split(" c/ ", 1)
        if len(parts_c) == 2:
            actor = parts_c[0].strip()
            parts_s = parts_c[1].split(" s/ ", 1)
            demandado = parts_s[0].strip()
            if len(parts_s) == 2:
                materia = parts_s[1].strip()

    texto = item.get("texto") or None

    metadata = {}
    if nro_expediente:
        metadata["nro_expediente"] = nro_expediente
    for key in ["nroRegistro", "idCodigoAcceso", "registro", "tipo"]:
        if key in item and item[key]:
            metadata[key] = item[key]

    return {
        "fuente": fuente,
        "id_externo": f"{fuente}_{id_externo}",
        "tribunal": organismo,
        "jurisdiccion": "Buenos Aires",
        "provincia": "Buenos Aires",
        "materia": materia,
        "fecha": fecha,
        "caratula": caratula,
        "actor": actor,
        "demandado": demandado,
        "texto_completo": texto,
        "url_original": None,
        "metadata": json.dumps(metadata, ensure_ascii=False),
    }


def upsert_batch(conn, records: list) -> int:
    """Batch upsert records."""
    if not records:
        return 0
    sql = """
        INSERT INTO fallos (
            fuente, id_externo, tribunal, jurisdiccion, provincia, materia,
            fecha, caratula, actor, demandado, texto_completo, url_original, metadata
        ) VALUES (
            %(fuente)s, %(id_externo)s, %(tribunal)s, %(jurisdiccion)s, %(provincia)s,
            %(materia)s, %(fecha)s, %(caratula)s, %(actor)s, %(demandado)s,
            %(texto_completo)s, %(url_original)s, %(metadata)s::jsonb
        )
        ON CONFLICT (fuente, id_externo) DO UPDATE SET
            tribunal = COALESCE(EXCLUDED.tribunal, fallos.tribunal),
            materia = COALESCE(EXCLUDED.materia, fallos.materia),
            fecha = COALESCE(EXCLUDED.fecha, fallos.fecha),
            caratula = COALESCE(EXCLUDED.caratula, fallos.caratula),
            actor = COALESCE(EXCLUDED.actor, fallos.actor),
            demandado = COALESCE(EXCLUDED.demandado, fallos.demandado),
            texto_completo = COALESCE(EXCLUDED.texto_completo, fallos.texto_completo),
            metadata = fallos.metadata || EXCLUDED.metadata,
            updated_at = now()
    """
    with conn.cursor() as cur:
        psycopg2.extras.execute_batch(cur, sql, records, page_size=BATCH_SIZE)
    conn.commit()
    return len(records)


def generate_weekly_ranges(date_from: str, date_to: str) -> list:
    """Generate weekly date ranges for scraping."""
    start = datetime.strptime(date_from, "%Y/%m/%d")
    end = datetime.strptime(date_to, "%Y/%m/%d")
    ranges = []
    current = start
    while current <= end:
        week_end = min(current + timedelta(days=6), end)
        ranges.append((
            current.strftime("%d/%m/%Y"),
            week_end.strftime("%d/%m/%Y"),
        ))
        current = week_end + timedelta(days=1)
    return ranges


def scrape_source(
    source_key: str,
    date_from: str,
    date_to: str,
    conn,
    fetch_text: bool = False,
) -> tuple:
    """Scrape one SCBA source for a date range."""
    src = SOURCES[source_key]
    base_url = src["base_url"]
    fuente = src["fuente"]
    label = src["label"]

    log.info("=" * 50)
    log.info("Scraping %s (%s)", label, fuente)
    log.info("Date range: %s to %s", date_from, date_to)

    session = get_session(base_url)

    # Generate weekly ranges
    weeks = generate_weekly_ranges(date_from, date_to)
    log.info("Splitting into %d weekly ranges", len(weeks))

    total_fetched = 0
    total_upserted = 0
    total_errors = 0
    batch = []

    pbar = tqdm(weeks, desc=f"Scraping {source_key}", unit="week")
    for week_start, week_end in pbar:
        results = search_sentencias(session, base_url, week_start, week_end)
        time.sleep(REQUEST_DELAY)

        if not results:
            continue

        for item in results:
            record = parse_record(item, fuente)
            if record:
                # Optionally fetch full text
                if fetch_text and not record.get("texto_completo"):
                    id_codigo = item.get("idCodigoAcceso")
                    if id_codigo:
                        text = get_document_text(session, base_url, id_codigo)
                        if text:
                            record["texto_completo"] = text
                        time.sleep(REQUEST_DELAY)

                batch.append(record)
                total_fetched += 1
            else:
                total_errors += 1

            if len(batch) >= BATCH_SIZE:
                try:
                    n = upsert_batch(conn, batch)
                    total_upserted += n
                except Exception as exc:
                    log.error("Batch upsert failed: %s", exc)
                    total_errors += len(batch)
                    conn.rollback()
                batch = []

        pbar.set_postfix(fetched=total_fetched, upserted=total_upserted)

    # Flush remaining
    if batch:
        try:
            n = upsert_batch(conn, batch)
            total_upserted += n
        except Exception as exc:
            log.error("Final batch failed: %s", exc)
            total_errors += len(batch)
            conn.rollback()

    pbar.close()
    log.info("  %s: fetched=%s, upserted=%s, errors=%s",
             label, f"{total_fetched:,}", f"{total_upserted:,}", f"{total_errors:,}")
    return total_fetched, total_upserted, total_errors


def main():
    parser = argparse.ArgumentParser(description="Scrape SCBA sentencias")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--full", action="store_true", help="Full scrape from 2015")
    mode.add_argument("--update", action="store_true", help="Last 3 months")

    parser.add_argument("--source", choices=["corte", "camara", "primera", "all"],
                        default="all", help="Which SCBA source (default: all)")
    parser.add_argument("--date-from", type=str, default=None, help="Start date YYYY/MM/DD")
    parser.add_argument("--date-to", type=str, default=None, help="End date YYYY/MM/DD")
    parser.add_argument("--fetch-text", action="store_true", help="Also fetch full text (slower)")
    args = parser.parse_args()

    # Determine dates. --update mira hacia atras UPDATE_DAYS (env, default 365).
    if args.date_from:
        date_from = args.date_from
    elif args.full:
        date_from = "2015/01/01"
    else:
        update_days = int(os.environ.get("UPDATE_DAYS", "365"))
        date_from = (datetime.now() - timedelta(days=update_days)).strftime("%Y/%m/%d")

    date_to = args.date_to or datetime.now().strftime("%Y/%m/%d")

    # Sources
    if args.source == "all":
        sources = ["corte", "camara", "primera"]
    else:
        sources = [args.source]

    # Connect to DB
    log.info("Connecting to PostgreSQL...")
    conn = psycopg2.connect(**DB_CONFIG)
    log.info("Connected.")

    grand_fetched = 0
    grand_upserted = 0
    grand_errors = 0

    for src in sources:
        f, u, e = scrape_source(src, date_from, date_to, conn, fetch_text=args.fetch_text)
        grand_fetched += f
        grand_upserted += u
        grand_errors += e

    log.info("=" * 50)
    log.info("SCBA scrape complete")
    log.info("  Fetched:  %s", f"{grand_fetched:,}")
    log.info("  Upserted: %s", f"{grand_upserted:,}")
    log.info("  Errors:   %s", f"{grand_errors:,}")

    conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
