#!/usr/bin/env python3
"""
JUBA Scraper - Jurisprudencia de Buenos Aires (SCBA)
=====================================================
Scrapes the public jurisprudence database of the Province of Buenos Aires.

Architecture:
  - Phase 1 (--full / default): Iterates VerTextoCompleto.aspx by sequential idFallo
    to extract metadata (materia, tribunal, fecha, caratula, magistrados, tipo_fallo)
    and the full decision text.
  - Phase 2 (--enrich): Searches by materia to extract voces and sumario text,
    linking them back to fallos via idFallo.
  - --update mode: Only processes new fallos (IDs above the current max in the DB).

Data source: https://juba.scba.gov.ar/
Each fallo is at: https://juba.scba.gov.ar/VerTextoCompleto.aspx?idFallo={id}

Usage:
  python scraper_juba.py --full                # Scrape all fallos from ID 1 to max
  python scraper_juba.py --update              # Only scrape new fallos since last run
  python scraper_juba.py --full --start 1000   # Start from specific ID
  python scraper_juba.py --full --end 5000     # End at specific ID
  python scraper_juba.py --enrich              # Enrich existing records with voces/sumarios
  python scraper_juba.py --find-max            # Just find the current max idFallo
"""

import argparse
import json
import logging
import os
import re
import sys
import time
from datetime import datetime, date
from html import unescape
from typing import Optional

import psycopg2
import psycopg2.extras
import requests
from tqdm import tqdm

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

DB_CONFIG = {
    "host": os.environ.get("DB_HOST", "siteai-db"),
    "port": int(os.environ.get("DB_PORT", "5432")),
    "dbname": os.environ.get("DB_NAME", "jurisprudencia"),
    "user": os.environ.get("DB_USER", "postgres"),
    "password": os.environ.get("DB_PASSWORD", ""),
}

BASE_URL = "https://juba.scba.gov.ar"
DETAIL_URL = f"{BASE_URL}/VerTextoCompleto.aspx?idFallo={{id}}"
SEARCH_URL = f"{BASE_URL}/Buscar.aspx"

FUENTE = "juba"
JURISDICCION = "Buenos Aires"
PROVINCIA = "Buenos Aires"

REQUEST_DELAY = 0.5          # seconds between requests
BATCH_SIZE = 100             # records per DB upsert batch
MAX_RETRIES = 3              # retries per request
RETRY_BASE_DELAY = 2.0       # base delay for exponential backoff
CONCURRENT_EMPTY_THRESHOLD = 200  # consecutive empty pages before stopping

# Known gap in JUBA IDs: range 127965 to 167786 has no data.
# The scraper will skip this range to avoid wasting ~40k requests.
KNOWN_GAP_START = 127965
KNOWN_GAP_END = 167786

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/125.0.0.0 Safari/537.36"
)

# Materias available in JUBA for search-based enrichment
JUBA_MATERIAS = [
    "Civil y Comercial",
    "Contencioso administrativa",
    "Laboral",
    "Penal",
    "Conflicto de Poderes",
    "Enjuiciamiento de Magistrados",
    "Inconstitucionalidad",
]

# ---------------------------------------------------------------------------
# Logging setup
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler("scraper_juba.log", encoding="utf-8"),
    ],
)
log = logging.getLogger("juba")


# ---------------------------------------------------------------------------
# HTTP Session
# ---------------------------------------------------------------------------

def create_session() -> requests.Session:
    """Create a requests session with browser-like headers."""
    s = requests.Session()
    s.headers.update({
        "User-Agent": USER_AGENT,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "es-AR,es;q=0.9,en;q=0.8",
        "Accept-Encoding": "gzip, deflate, br",
        "Connection": "keep-alive",
    })
    return s


def fetch_with_retry(session: requests.Session, url: str, method: str = "GET",
                     data: dict = None, max_retries: int = MAX_RETRIES,
                     timeout: int = 30) -> Optional[requests.Response]:
    """Fetch a URL with exponential backoff retry logic."""
    for attempt in range(max_retries):
        try:
            if method == "POST":
                resp = session.post(url, data=data, timeout=timeout)
            else:
                resp = session.get(url, timeout=timeout)

            if resp.status_code == 200:
                return resp
            elif resp.status_code == 500:
                log.warning(f"Server error 500 for {url}, attempt {attempt + 1}/{max_retries}")
            else:
                log.warning(f"HTTP {resp.status_code} for {url}, attempt {attempt + 1}/{max_retries}")

        except requests.exceptions.Timeout:
            log.warning(f"Timeout for {url}, attempt {attempt + 1}/{max_retries}")
        except requests.exceptions.ConnectionError:
            log.warning(f"Connection error for {url}, attempt {attempt + 1}/{max_retries}")
        except requests.exceptions.RequestException as e:
            log.warning(f"Request error for {url}: {e}, attempt {attempt + 1}/{max_retries}")

        if attempt < max_retries - 1:
            delay = RETRY_BASE_DELAY * (2 ** attempt)
            log.info(f"Retrying in {delay:.1f}s...")
            time.sleep(delay)

    log.error(f"Failed after {max_retries} attempts: {url}")
    return None


# ---------------------------------------------------------------------------
# HTML Parsing helpers
# ---------------------------------------------------------------------------

def clean_html(html_text: str) -> str:
    """Remove HTML tags, unescape entities, normalize whitespace."""
    text = unescape(html_text)
    text = re.sub(r"<br\s*/?>", "\n", text, flags=re.IGNORECASE)
    text = re.sub(r"<[^>]+>", " ", text)
    text = re.sub(r"[ \t]+", " ", text)
    text = re.sub(r"\n\s*\n+", "\n\n", text)
    return text.strip()


def extract_span(html: str, span_id: str) -> str:
    """Extract text content of a <span id='...'> element."""
    pattern = rf'<span id="{span_id}">(.*?)</span>'
    match = re.search(pattern, html, re.DOTALL)
    if match:
        return clean_html(match.group(1))
    return ""


def parse_date(date_str: str) -> Optional[date]:
    """Parse JUBA date format (d/m/yyyy) to Python date."""
    if not date_str or not date_str.strip():
        return None
    date_str = date_str.strip()
    # Formats seen: "5/3/2026", "02/07/2009"
    for fmt in ("%d/%m/%Y", "%d/%m/%y"):
        try:
            return datetime.strptime(date_str, fmt).date()
        except ValueError:
            continue
    log.debug(f"Could not parse date: {date_str}")
    return None


def parse_caratula_parties(caratula: str) -> tuple:
    """Try to extract actor and demandado from caratula string."""
    if not caratula:
        return ("", "")
    # Common patterns:
    # "ACTOR C/ DEMANDADO S/ MATERIA"
    # "ACTOR c/DEMANDADO s/MATERIA"
    match = re.match(
        r"(.+?)\s+[Cc]/\s*(.+?)\s+[Ss]/",
        caratula
    )
    if match:
        return (match.group(1).strip(), match.group(2).strip())
    return ("", "")


# ---------------------------------------------------------------------------
# Fallo detail page extraction
# ---------------------------------------------------------------------------

def extract_fallo_from_detail(html: str, id_fallo: int) -> Optional[dict]:
    """
    Extract all fields from a VerTextoCompleto.aspx page.
    Returns None if the page has no data (empty template).
    """
    # Check if page actually has data
    materia = extract_span(html, "lblMateria")
    if not materia:
        return None

    tribunal_raw = extract_span(html, "lblTribunalEmisor")
    # Parse tribunal: "CAMARA DE APELACION EN LO CIVIL Y COMERCIAL - CAMPANA ( CC0000 CA )"
    # Also handles: "SUPREMA CORTE DE JUSTICIA DE LA PROVINCIA ( SCBA )"
    tribunal_code = ""
    tribunal_name = tribunal_raw
    code_match = re.search(r"\(\s*([A-Z0-9]+(?:\s+[A-Z]{2})?)\s*\)\s*$", tribunal_raw)
    if code_match:
        tribunal_code = code_match.group(1).strip()
        tribunal_name = tribunal_raw[:code_match.start()].strip().rstrip("-").strip()

    fecha_str = extract_span(html, "lblFecha")
    fecha = parse_date(fecha_str)

    caratula = extract_span(html, "lblCaratulaPublica")
    actor, demandado = parse_caratula_parties(caratula)

    magistrados = extract_span(html, "lblmagistradosVotantes")
    tipo_fallo = extract_span(html, "lblTipoDeFallo")
    causa = extract_span(html, "lblCausa")
    nro_registro = extract_span(html, "lblNroregistroInterno")
    tribunal_origen = extract_span(html, "lblTribunalOrigen")
    nnf = extract_span(html, "lblNNF")
    observacion = extract_span(html, "lblObservacionFallo")
    alcance = extract_span(html, "lblAlcance")

    # Extract texto completo (the full decision text)
    # The text appears inside a <p tabindex="0"> <html>...</html></p> block
    # after the DATOS DEL FALLO metadata table closes (after PanelDatosFallo div).
    texto_completo = ""

    # Strategy 1: Find <html>...</html> block after the metadata panel closes
    # This is the most common format for fallos with full text
    panel_end = html.find("</div>", html.find("cphMainContent_PanelDatosFallo") or 0)
    if panel_end > 0:
        after_panel = html[panel_end:]
        text_match = re.search(r"<html>(.*?)</html>", after_panel, re.DOTALL)
        if text_match:
            texto_completo = clean_html(text_match.group(1))

    # Strategy 2: Look for <html> tag anywhere after TEXTO COMPLETO heading
    if not texto_completo:
        idx_tc = html.find("TEXTO COMPLETO")
        if idx_tc > 0:
            remaining = html[idx_tc:]
            text_match = re.search(r"<html>(.*?)</html>", remaining, re.DOTALL)
            if text_match:
                texto_completo = clean_html(text_match.group(1))

    # If texto_completo is very short (< 20 chars) or looks like a label, discard it
    if texto_completo and (len(texto_completo) < 20 or texto_completo.endswith(":")):
        texto_completo = ""

    url_original = f"{BASE_URL}/VerTextoCompleto.aspx?idFallo={id_fallo}"

    metadata = {
        "id_fallo": id_fallo,
        "causa": causa,
        "nro_registro_interno": nro_registro,
        "tribunal_codigo": tribunal_code,
        "tribunal_origen": tribunal_origen,
        "nnf": nnf,
        "observacion": observacion,
        "alcance": alcance,
    }
    # Remove empty values from metadata
    metadata = {k: v for k, v in metadata.items() if v}

    return {
        "fuente": FUENTE,
        "id_externo": str(id_fallo),
        "tribunal": tribunal_name if tribunal_name else tribunal_raw,
        "jurisdiccion": JURISDICCION,
        "provincia": PROVINCIA,
        "materia": materia,
        "fecha": fecha,
        "caratula": caratula,
        "actor": actor,
        "demandado": demandado,
        "magistrados": magistrados,
        "tipo_fallo": tipo_fallo,
        "voces": None,  # voces not available on detail page
        "sumario": None,  # sumario not available on detail page
        "texto_completo": texto_completo if texto_completo else None,
        "url_original": url_original,
        "url_pdf": None,
        "metadata": json.dumps(metadata, ensure_ascii=False),
    }


# ---------------------------------------------------------------------------
# Search-based sumario/voces extraction (for enrichment)
# ---------------------------------------------------------------------------

def extract_search_results(html: str) -> list:
    """
    Extract sumario data from JUBA search results page.
    Returns list of dicts with idFallo, voces, sumario_text.
    """
    results = []
    # Find all result divs
    result_positions = [m.start() for m in re.finditer(r'<div class="resultado">', html)]

    for i, pos in enumerate(result_positions):
        end = result_positions[i + 1] if i + 1 < len(result_positions) else pos + 20000
        block = html[pos:end]

        # Extract B-number ID (sumario ID)
        bid_match = re.search(r'style="font-weight:bold;">\s*(B\d+)\s*</p>', block)
        bid = bid_match.group(1) if bid_match else None

        # Extract voces (first tabindex p after the materia header)
        voces_match = re.search(
            r'filaRepeater.*?<p tabindex="0">\s*(.*?)\s*</p>',
            block[200:], re.DOTALL
        )
        voces_raw = clean_html(voces_match.group(1)) if voces_match else ""
        voces = [v.strip() for v in voces_raw.split("|") if v.strip()]

        # Extract sumario text (the second long text block)
        td_blocks = re.findall(
            r'<td class="tdFilaRepeater" colspan="2">\s*<p tabindex="0">\s*(.*?)\s*</p>',
            block, re.DOTALL
        )
        sumario_text = ""
        if len(td_blocks) >= 2:
            sumario_text = clean_html(td_blocks[1])

        # Extract idFallo from VerTextoCompleto link
        fallo_link = re.search(r'VerTextoCompleto\.aspx\?idFallo=(\d+)', block)
        id_fallo = int(fallo_link.group(1)) if fallo_link else None

        # Extract fallo details from the expanded section
        # Pattern: "CC0000 CA  15627  30-2026 S 05/03/2026 \n Carátula: ... \n Magistrados: ..."
        fallo_details = re.findall(
            r'<p tabindex="0"><br>(.*?)</p>',
            block, re.DOTALL
        )

        result = {
            "sumario_id": bid,
            "id_fallo": id_fallo,
            "voces": voces,
            "sumario_text": sumario_text,
            "fallo_details_raw": [clean_html(d) for d in fallo_details],
        }
        results.append(result)

    return results


def get_asp_form_fields(html: str) -> dict:
    """Extract ASP.NET hidden form fields from HTML."""
    fields = {}
    for name in ["__VIEWSTATE", "__VIEWSTATEGENERATOR", "__EVENTVALIDATION",
                  "__PREVIOUSPAGE", "__EVENTTARGET", "__EVENTARGUMENT", "__LASTFOCUS"]:
        match = re.search(rf'{name}.*?value="(.*?)"', html)
        if match:
            fields[name] = match.group(1)
        else:
            fields[name] = ""
    return fields


# ---------------------------------------------------------------------------
# Database operations
# ---------------------------------------------------------------------------

def get_db_connection():
    """Create and return a PostgreSQL connection."""
    conn = psycopg2.connect(**DB_CONFIG)
    conn.autocommit = False
    return conn


def get_max_id_in_db(conn) -> int:
    """Get the maximum id_externo for juba records in the database."""
    cur = conn.cursor()
    cur.execute(
        "SELECT MAX(CAST(id_externo AS INTEGER)) FROM fallos WHERE fuente = %s",
        (FUENTE,)
    )
    result = cur.fetchone()[0]
    return result if result else 0


def get_count_in_db(conn) -> int:
    """Get the count of juba records in the database."""
    cur = conn.cursor()
    cur.execute("SELECT COUNT(*) FROM fallos WHERE fuente = %s", (FUENTE,))
    return cur.fetchone()[0]


def upsert_batch(conn, records: list):
    """
    Batch upsert records into the fallos table.
    Uses ON CONFLICT (fuente, id_externo) DO UPDATE.
    """
    if not records:
        return

    sql = """
        INSERT INTO fallos (
            fuente, id_externo, tribunal, jurisdiccion, provincia, materia,
            fecha, caratula, actor, demandado, magistrados, tipo_fallo,
            voces, sumario, texto_completo, url_original, url_pdf, metadata,
            created_at, updated_at
        ) VALUES (
            %(fuente)s, %(id_externo)s, %(tribunal)s, %(jurisdiccion)s,
            %(provincia)s, %(materia)s, %(fecha)s, %(caratula)s, %(actor)s,
            %(demandado)s, %(magistrados)s, %(tipo_fallo)s, %(voces)s,
            %(sumario)s, %(texto_completo)s, %(url_original)s, %(url_pdf)s,
            %(metadata)s::jsonb, NOW(), NOW()
        )
        ON CONFLICT (fuente, id_externo) DO UPDATE SET
            tribunal = COALESCE(EXCLUDED.tribunal, fallos.tribunal),
            jurisdiccion = COALESCE(EXCLUDED.jurisdiccion, fallos.jurisdiccion),
            provincia = COALESCE(EXCLUDED.provincia, fallos.provincia),
            materia = COALESCE(EXCLUDED.materia, fallos.materia),
            fecha = COALESCE(EXCLUDED.fecha, fallos.fecha),
            caratula = COALESCE(EXCLUDED.caratula, fallos.caratula),
            actor = COALESCE(EXCLUDED.actor, fallos.actor),
            demandado = COALESCE(EXCLUDED.demandado, fallos.demandado),
            magistrados = COALESCE(EXCLUDED.magistrados, fallos.magistrados),
            tipo_fallo = COALESCE(EXCLUDED.tipo_fallo, fallos.tipo_fallo),
            voces = COALESCE(EXCLUDED.voces, fallos.voces),
            sumario = COALESCE(EXCLUDED.sumario, fallos.sumario),
            texto_completo = COALESCE(EXCLUDED.texto_completo, fallos.texto_completo),
            url_original = COALESCE(EXCLUDED.url_original, fallos.url_original),
            url_pdf = COALESCE(EXCLUDED.url_pdf, fallos.url_pdf),
            metadata = COALESCE(EXCLUDED.metadata, fallos.metadata),
            updated_at = NOW()
    """

    cur = conn.cursor()
    try:
        psycopg2.extras.execute_batch(cur, sql, records, page_size=BATCH_SIZE)
        conn.commit()
    except Exception as e:
        conn.rollback()
        log.error(f"Batch upsert failed: {e}")
        # Try inserting one by one to find the problematic record
        for record in records:
            try:
                cur.execute(sql, record)
                conn.commit()
            except Exception as e2:
                conn.rollback()
                log.error(f"Single upsert failed for id_externo={record.get('id_externo')}: {e2}")


def enrich_voces_sumario(conn, id_fallo: int, voces: list, sumario_text: str):
    """Update an existing record with voces and/or sumario data."""
    updates = []
    params = []

    if voces:
        updates.append("voces = COALESCE(voces, %s::text[])")
        params.append(voces)
    if sumario_text:
        # Append sumario text if there's already content
        updates.append(
            "sumario = CASE "
            "WHEN sumario IS NULL OR sumario = '' THEN %s "
            "WHEN sumario NOT LIKE '%%' || %s || '%%' THEN sumario || E'\\n\\n---\\n\\n' || %s "
            "ELSE sumario END"
        )
        params.extend([sumario_text, sumario_text[:100], sumario_text])

    if not updates:
        return

    updates.append("updated_at = NOW()")
    sql = f"UPDATE fallos SET {', '.join(updates)} WHERE fuente = %s AND id_externo = %s"
    params.extend([FUENTE, str(id_fallo)])

    cur = conn.cursor()
    try:
        cur.execute(sql, params)
        conn.commit()
    except Exception as e:
        conn.rollback()
        log.error(f"Enrich failed for id_fallo={id_fallo}: {e}")


# ---------------------------------------------------------------------------
# Find max idFallo
# ---------------------------------------------------------------------------

def find_max_id_fallo(session: requests.Session) -> int:
    """
    Find the highest idFallo with actual data in JUBA.

    JUBA IDs have known gaps (e.g., ~128000-170000 is empty).
    Simple binary search fails across gaps, so we probe known high
    ranges first, then binary-search within the highest active range.
    """
    log.info("Finding maximum idFallo with actual data...")

    def has_data(fid: int) -> bool:
        resp = fetch_with_retry(session, DETAIL_URL.format(id=fid), max_retries=2, timeout=15)
        if not resp:
            return False
        return bool(extract_span(resp.text, "lblMateria"))

    # Probe high ranges to find the highest active zone
    # Known structure: IDs 1-~128000 active, gap, ~170000-~197000 active
    probe_points = [250000, 220000, 200000, 197000, 196000, 195000,
                    190000, 180000, 170000, 150000, 130000, 128000]

    highest_active = 0
    for probe in probe_points:
        time.sleep(REQUEST_DELAY)
        if has_data(probe):
            highest_active = probe
            log.info(f"  Probe {probe}: active")
            break
        else:
            log.debug(f"  Probe {probe}: empty")

    if highest_active == 0:
        # Fallback: start from 1 and go up
        highest_active = 1

    # Now binary search for the exact max above highest_active
    lo = highest_active
    hi = lo + 50000  # search up to 50k above the highest known active

    # First verify hi is empty
    while has_data(hi):
        time.sleep(REQUEST_DELAY)
        lo = hi
        hi += 50000

    # Binary search between lo and hi
    while lo < hi - 1:
        mid = (lo + hi) // 2
        time.sleep(REQUEST_DELAY)
        if has_data(mid):
            lo = mid
            log.debug(f"  {mid}: HAS DATA")
        else:
            hi = mid
            log.debug(f"  {mid}: EMPTY")

    log.info(f"Maximum idFallo with data: {lo}")
    return lo


# ---------------------------------------------------------------------------
# Phase 1: Scrape fallos by idFallo iteration
# ---------------------------------------------------------------------------

def scrape_fallos(session: requests.Session, conn, start_id: int, end_id: int):
    """
    Scrape fallos from JUBA by iterating VerTextoCompleto pages.
    Automatically skips the known ID gap (127965-167786) to avoid
    wasting ~40k requests on empty pages.
    """
    log.info(f"Scraping fallos from ID {start_id} to {end_id}...")

    # Build the list of IDs, skipping the known gap
    id_list = []
    for i in range(start_id, end_id + 1):
        if KNOWN_GAP_START <= i <= KNOWN_GAP_END:
            continue
        id_list.append(i)

    gap_skipped = (end_id - start_id + 1) - len(id_list)
    if gap_skipped > 0:
        log.info(f"Skipping {gap_skipped} IDs in known gap ({KNOWN_GAP_START}-{KNOWN_GAP_END})")

    batch = []
    scraped = 0
    skipped = 0
    errors = 0
    consecutive_empty = 0
    consecutive_errors = 0
    CONSECUTIVE_ERRORS_MAX = 50  # si el sitio falla 50 veces seguidas, abortar

    pbar = tqdm(id_list, desc="Scraping fallos", unit="fallo")
    for id_fallo in pbar:
        time.sleep(REQUEST_DELAY)

        url = DETAIL_URL.format(id=id_fallo)
        resp = fetch_with_retry(session, url)

        if not resp:
            errors += 1
            consecutive_errors += 1
            if consecutive_errors >= CONSECUTIVE_ERRORS_MAX:
                log.warning(
                    f"Abortando: {CONSECUTIVE_ERRORS_MAX} errores consecutivos (sitio JUBA caido o rate-limit). "
                    f"Stats: scraped={scraped}, empty={skipped}, errors={errors}"
                )
                break
            pbar.set_postfix(scraped=scraped, empty=skipped, errors=errors)
            continue

        consecutive_errors = 0
        fallo = extract_fallo_from_detail(resp.text, id_fallo)

        if fallo is None:
            skipped += 1
            consecutive_empty += 1
            if consecutive_empty >= CONCURRENT_EMPTY_THRESHOLD:
                log.info(
                    f"Reached {CONCURRENT_EMPTY_THRESHOLD} consecutive empty pages "
                    f"at ID {id_fallo}. Assuming end of data."
                )
                break
            pbar.set_postfix(scraped=scraped, empty=skipped, errors=errors)
            continue

        consecutive_empty = 0
        batch.append(fallo)
        scraped += 1

        if len(batch) >= BATCH_SIZE:
            upsert_batch(conn, batch)
            log.info(f"Upserted batch of {len(batch)} records (up to ID {id_fallo})")
            batch = []

        pbar.set_postfix(scraped=scraped, empty=skipped, errors=errors)

    # Final batch
    if batch:
        upsert_batch(conn, batch)
        log.info(f"Upserted final batch of {len(batch)} records")

    log.info(
        f"Scraping complete: {scraped} scraped, {skipped} empty, {errors} errors"
    )
    return scraped


# ---------------------------------------------------------------------------
# Phase 2: Enrich with voces/sumarios from search
# ---------------------------------------------------------------------------

def enrich_from_search(session: requests.Session, conn, materia: str = None):
    """
    Search JUBA by materia and extract voces/sumarios,
    then update existing DB records.
    """
    materias = [materia] if materia else JUBA_MATERIAS

    for mat in materias:
        log.info(f"Enriching from search: materia='{mat}'")

        # Get the initial search page
        time.sleep(REQUEST_DELAY)
        resp = fetch_with_retry(session, SEARCH_URL)
        if not resp:
            log.error(f"Could not load search page for materia={mat}")
            continue

        fields = get_asp_form_fields(resp.text)

        # Perform initial search
        search_data = {
            "__EVENTTARGET": "",
            "__EVENTARGUMENT": "",
            "__VIEWSTATE": fields["__VIEWSTATE"],
            "__VIEWSTATEGENERATOR": fields["__VIEWSTATEGENERATOR"],
            "__EVENTVALIDATION": fields["__EVENTVALIDATION"],
            "ctl00$cphMainContent$txtExpresionBusquedaRapida": "a",
            "ctl00$cphMainContent$ddlMateria": mat,
            "ctl00$cphMainContent$btnUnicaBusqueda": "Buscar",
        }

        time.sleep(REQUEST_DELAY)
        resp = fetch_with_retry(session, SEARCH_URL, method="POST", data=search_data, timeout=60)
        if not resp:
            log.error(f"Search failed for materia={mat}")
            continue

        # Get total count
        count_match = re.search(r"Resultado:\s*\d+\s*de\s*(\d+)", resp.text)
        total = int(count_match.group(1)) if count_match else 0
        log.info(f"  Found {total} results for materia='{mat}'")

        if total == 0:
            continue

        # Process first page
        page = 1
        enriched = 0
        results = extract_search_results(resp.text)
        for r in results:
            if r["id_fallo"]:
                enrich_voces_sumario(conn, r["id_fallo"], r["voces"], r["sumario_text"])
                enriched += 1

        # Paginate through results
        max_pages = (total + 19) // 20  # 20 results per page
        pbar = tqdm(range(2, max_pages + 1), desc=f"Enriching {mat}", unit="page")

        for page in pbar:
            time.sleep(REQUEST_DELAY)

            fields = get_asp_form_fields(resp.text)
            page_data = {
                "__EVENTTARGET": "ctl00$cphMainContent$lnkSiguiente",
                "__EVENTARGUMENT": "",
                "__VIEWSTATE": fields["__VIEWSTATE"],
                "__VIEWSTATEGENERATOR": fields["__VIEWSTATEGENERATOR"],
                "__EVENTVALIDATION": fields["__EVENTVALIDATION"],
                "ctl00$cphMainContent$txtExpresionBusquedaRapida": "a",
                "ctl00$cphMainContent$ddlMateria": mat,
            }

            resp = fetch_with_retry(
                session, SEARCH_URL, method="POST", data=page_data, timeout=60
            )
            if not resp:
                log.warning(f"  Page {page} failed, stopping pagination")
                break

            results = extract_search_results(resp.text)
            if not results:
                log.info(f"  No results on page {page}, stopping")
                break

            for r in results:
                if r["id_fallo"]:
                    enrich_voces_sumario(
                        conn, r["id_fallo"], r["voces"], r["sumario_text"]
                    )
                    enriched += 1

            pbar.set_postfix(enriched=enriched)

        log.info(f"  Enriched {enriched} records for materia='{mat}'")


# ---------------------------------------------------------------------------
# Main entry point
# ---------------------------------------------------------------------------

def main():
    global REQUEST_DELAY, BATCH_SIZE

    parser = argparse.ArgumentParser(
        description="JUBA Scraper - Jurisprudencia de Buenos Aires (SCBA)"
    )

    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument(
        "--full", action="store_true",
        help="Full scrape: iterate all fallos from start to end"
    )
    mode.add_argument(
        "--update", action="store_true",
        help="Update mode: only scrape fallos with ID above current DB max"
    )
    mode.add_argument(
        "--enrich", action="store_true",
        help="Enrich existing records with voces/sumarios from search"
    )
    mode.add_argument(
        "--find-max", action="store_true",
        help="Just find and print the current maximum idFallo"
    )

    parser.add_argument("--start", type=int, default=None, help="Start idFallo (default: 1)")
    parser.add_argument("--end", type=int, default=None, help="End idFallo (default: auto-detect)")
    parser.add_argument("--materia", type=str, default=None, help="Specific materia for --enrich")
    parser.add_argument("--delay", type=float, default=REQUEST_DELAY, help="Delay between requests (seconds)")
    parser.add_argument("--batch-size", type=int, default=BATCH_SIZE, help="Records per DB batch")
    parser.add_argument("--verbose", "-v", action="store_true", help="Verbose logging")

    args = parser.parse_args()

    if args.verbose:
        log.setLevel(logging.DEBUG)

    REQUEST_DELAY = args.delay
    BATCH_SIZE = args.batch_size

    session = create_session()

    if args.find_max:
        max_id = find_max_id_fallo(session)
        print(f"Maximum idFallo with data: {max_id}")
        return

    conn = get_db_connection()
    try:
        existing_count = get_count_in_db(conn)
        existing_max = get_max_id_in_db(conn)
        log.info(f"Existing JUBA records in DB: {existing_count} (max id_externo: {existing_max})")

        if args.full:
            start_id = args.start if args.start is not None else 1
            if args.end is not None:
                end_id = args.end
            else:
                end_id = find_max_id_fallo(session)

            log.info(f"Full scrape: ID range {start_id} to {end_id}")
            scraped = scrape_fallos(session, conn, start_id, end_id)

            final_count = get_count_in_db(conn)
            log.info(f"Done. Total JUBA records in DB: {final_count} (+{final_count - existing_count})")

        elif args.update:
            end_id = args.end if args.end is not None else find_max_id_fallo(session)

            # Si DB vacia, scrapeamos solo los ultimos UPDATE_WINDOW fallos (no desde ID=1)
            # Los IDs viejos del sitio JUBA devuelven 500 y desperdician tiempo/requests.
            UPDATE_WINDOW = int(os.environ.get("UPDATE_WINDOW", "30000"))
            if existing_max > 0:
                start_id = existing_max + 1
            else:
                start_id = max(1, end_id - UPDATE_WINDOW)
                log.info(f"DB sin fallos JUBA previos — arrancando en los ultimos {UPDATE_WINDOW} IDs (no desde ID=1)")

            if args.start is not None:
                start_id = max(start_id, args.start)

            if start_id > end_id:
                log.info(f"No new fallos to scrape (DB max: {existing_max}, JUBA max: {end_id})")
                return

            log.info(f"Update scrape: ID range {start_id} to {end_id}")
            scraped = scrape_fallos(session, conn, start_id, end_id)

            final_count = get_count_in_db(conn)
            log.info(f"Done. Total JUBA records in DB: {final_count} (+{final_count - existing_count})")

        elif args.enrich:
            enrich_from_search(session, conn, materia=args.materia)
            log.info("Enrichment complete.")

    finally:
        conn.close()
        log.info("Database connection closed.")


if __name__ == "__main__":
    main()
