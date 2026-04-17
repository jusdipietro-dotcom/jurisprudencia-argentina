#!/usr/bin/env python3
"""
JUBA Search Scraper - 2021-2026 Jurisprudencia via Search Interface
====================================================================
The sequential ID scraper (scraper_juba.py) only reaches ~2020 data because
IDs above ~190000 are sparse. This scraper uses JUBA's advanced search
(Busquedas.aspx) to find records by date range and then fetches each fallo's
detail page.

Architecture:
  Phase 1 — Search by monthly date ranges, paginate through results, collect
            unique idFallo IDs plus sumario/voces data from the search pages.
  Phase 2 — Fetch each idFallo's detail page (VerTextoCompleto.aspx) to get
            full metadata and texto_completo.
  Upsert  — ON CONFLICT (fuente, id_externo) DO UPDATE merges both phases.

The search interface at Busquedas.aspx:
  - Uses ASP.NET postback (ViewState, EventValidation)
  - Integral search mode accepts: FechaDesdeFallo:dd/mm/yyyy Y FechaHastaFallo:dd/mm/yyyy
  - Returns 20 sumarios per page, paginated via lnkSiguiente postback
  - Each sumario can reference multiple fallos with VerTextoCompleto links
  - Date format: dd/mm/yyyy (datepicker format 'dd/mm/yy' = 4-digit year)
  - Returns 0 results if total exceeds ~5000, so we chunk by month

Usage:
  python scraper_juba_search.py                      # Scrape 2021-2026
  python scraper_juba_search.py --year 2024           # Scrape specific year
  python scraper_juba_search.py --from 2023-01 --to 2023-06  # Custom range
  python scraper_juba_search.py --ids-only            # Only collect IDs (skip detail fetch)
  python scraper_juba_search.py --details-only        # Only fetch details for IDs already in DB
  python scraper_juba_search.py --resume              # Resume from last incomplete month

Data source: https://juba.scba.gov.ar/
"""

import argparse
import calendar
import json
import logging
import os
import re
import sys
import time
from datetime import datetime, date, timedelta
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
    "host": "76.13.71.141",
    "port": 5434,
    "dbname": os.environ.get("DB_NAME", "jurisprudencia"),
    "user": os.environ.get("DB_USER", "juris_admin"),
    "password": os.environ.get("DB_PASSWORD", ""),
}

BASE_URL = "https://juba.scba.gov.ar"
SEARCH_URL = f"{BASE_URL}/Busquedas.aspx"
DETAIL_URL = f"{BASE_URL}/VerTextoCompleto.aspx?idFallo={{id}}"

FUENTE = "juba"
JURISDICCION = "Buenos Aires"
PROVINCIA = "Buenos Aires"

REQUEST_DELAY = 0.15         # seconds between requests
SEARCH_DELAY = 0.5           # seconds between search page requests (heavier)
BATCH_SIZE = 50              # records per DB upsert batch
MAX_RETRIES = 3              # retries per request
RETRY_BASE_DELAY = 2.0       # base delay for exponential backoff
RESULTS_PER_PAGE = 20        # JUBA returns 20 sumarios per search page

# Default date range: 2021-01 through current month
DEFAULT_START_YEAR = 2021
DEFAULT_START_MONTH = 1

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/125.0.0.0 Safari/537.36"
)

# State file to track progress (resume support)
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
STATE_FILE = os.path.join(SCRIPT_DIR, "scraper_juba_search_state.json")

# ---------------------------------------------------------------------------
# Logging setup
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(
            os.path.join(SCRIPT_DIR, "scraper_juba_search.log"),
            encoding="utf-8",
        ),
    ],
)
log = logging.getLogger("juba_search")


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
        "Referer": SEARCH_URL,
    })
    return s


def fetch_with_retry(session: requests.Session, url: str, method: str = "GET",
                     data: dict = None, max_retries: int = MAX_RETRIES,
                     timeout: int = 60) -> Optional[requests.Response]:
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
                log.warning(f"Server error 500 for {url[:80]}, attempt {attempt + 1}/{max_retries}")
            else:
                log.warning(f"HTTP {resp.status_code} for {url[:80]}, attempt {attempt + 1}/{max_retries}")

        except requests.exceptions.Timeout:
            log.warning(f"Timeout for {url[:80]}, attempt {attempt + 1}/{max_retries}")
        except requests.exceptions.ConnectionError:
            log.warning(f"Connection error for {url[:80]}, attempt {attempt + 1}/{max_retries}")
        except requests.exceptions.RequestException as e:
            log.warning(f"Request error for {url[:80]}: {e}, attempt {attempt + 1}/{max_retries}")

        if attempt < max_retries - 1:
            delay = RETRY_BASE_DELAY * (2 ** attempt)
            log.info(f"Retrying in {delay:.1f}s...")
            time.sleep(delay)

    log.error(f"Failed after {max_retries} attempts: {url[:80]}")
    return None


# ---------------------------------------------------------------------------
# ASP.NET form helpers
# ---------------------------------------------------------------------------

def get_asp_form_fields(html: str) -> dict:
    """Extract ASP.NET hidden form fields from HTML."""
    fields = {}
    for name in ["__VIEWSTATE", "__VIEWSTATEGENERATOR", "__EVENTVALIDATION",
                  "__PREVIOUSPAGE", "__EVENTTARGET", "__EVENTARGUMENT"]:
        match = re.search(rf'{name}.*?value="(.*?)"', html)
        fields[name] = match.group(1) if match else ""
    return fields


# ---------------------------------------------------------------------------
# HTML Parsing helpers (shared with scraper_juba.py)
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
    match = re.match(r"(.+?)\s+[Cc]/\s*(.+?)\s+[Ss]/", caratula)
    if match:
        return (match.group(1).strip(), match.group(2).strip())
    return ("", "")


# ---------------------------------------------------------------------------
# Search result parsing
# ---------------------------------------------------------------------------

def extract_fallo_ids_from_search(html: str) -> set:
    """Extract all unique idFallo values from search results page."""
    return set(re.findall(r'VerTextoCompleto\.aspx\?idFallo=(\d+)', html))


def extract_sumario_data_from_search(html: str) -> list:
    """
    Extract sumario records from a search results page.
    Each sumario contains: materia, sumario_id, voces, sumario_text,
    and linked idFallo values.
    """
    results = []
    # Find all resultado divs by splitting
    parts = re.split(r'<div class="resultado">', html)
    # Skip the first part (before any resultado div)
    for block in parts[1:]:
        # Extract materia (bold h2)
        materia_match = re.search(
            r'<h2[^>]*>\s*(.*?)\s*</h2>', block, re.DOTALL
        )
        materia = clean_html(materia_match.group(1)) if materia_match else ""

        # Extract sumario B-ID (bold text like B5093019)
        bid_match = re.search(
            r'style="font-weight:\s*bold;">\s*\n?\s*(B\d+)\s*\n?\s*</p>',
            block
        )
        if not bid_match:
            bid_match = re.search(r'(B\d{5,})', block[:2000])
        sumario_id = bid_match.group(1) if bid_match else ""

        # Extract voces (pipe-separated, in the third filaRepeater td)
        voces_blocks = re.findall(
            r'<td class="tdFilaRepeater" colspan="2">\s*<p tabindex="0">\s*(.*?)\s*</p>',
            block[:5000], re.DOTALL
        )
        voces = []
        if len(voces_blocks) >= 1:
            voces_raw = clean_html(voces_blocks[0])
            if "|" in voces_raw:
                voces = [
                    re.sub(r"\s+", " ", v).strip()
                    for v in voces_raw.split("|")
                    if v.strip()
                ]

        # Extract sumario text (the longer text block, usually second)
        sumario_text = ""
        if len(voces_blocks) >= 2:
            candidate = clean_html(voces_blocks[1])
            if len(candidate) > 50:
                sumario_text = candidate

        # Extract linked idFallo values
        fallo_ids = set(re.findall(
            r'VerTextoCompleto\.aspx\?idFallo=(\d+)', block
        ))

        # Extract fallo detail lines for enrichment
        # Pattern: "TC0001 LP  143600  15 S 05/02/2026 Juez CARRAL (SD)"
        fallo_details = re.findall(
            r'<br>([A-Z]{2}\d{4}\s+\w{2}\s+\d+.*?)<br>',
            block, re.DOTALL
        )

        results.append({
            "sumario_id": sumario_id,
            "materia": materia,
            "voces": voces,
            "sumario_text": sumario_text,
            "fallo_ids": fallo_ids,
            "fallo_details_raw": [clean_html(d) for d in fallo_details],
        })

    return results


# ---------------------------------------------------------------------------
# Detail page extraction (same as scraper_juba.py)
# ---------------------------------------------------------------------------

def extract_fallo_from_detail(html: str, id_fallo: int) -> Optional[dict]:
    """
    Extract all fields from a VerTextoCompleto.aspx page.
    Returns None if the page has no data.
    """
    materia = extract_span(html, "lblMateria")
    if not materia:
        return None

    tribunal_raw = extract_span(html, "lblTribunalEmisor")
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

    # Extract texto completo
    texto_completo = ""

    panel_end = html.find("</div>", html.find("cphMainContent_PanelDatosFallo") or 0)
    if panel_end > 0:
        after_panel = html[panel_end:]
        text_match = re.search(r"<html>(.*?)</html>", after_panel, re.DOTALL)
        if text_match:
            texto_completo = clean_html(text_match.group(1))

    if not texto_completo:
        idx_tc = html.find("TEXTO COMPLETO")
        if idx_tc > 0:
            remaining = html[idx_tc:]
            text_match = re.search(r"<html>(.*?)</html>", remaining, re.DOTALL)
            if text_match:
                texto_completo = clean_html(text_match.group(1))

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
        "voces": None,      # filled from search results in enrichment pass
        "sumario": None,     # filled from search results in enrichment pass
        "texto_completo": texto_completo if texto_completo else None,
        "url_original": url_original,
        "url_pdf": None,
        "metadata": json.dumps(metadata, ensure_ascii=False),
    }


# ---------------------------------------------------------------------------
# Database operations
# ---------------------------------------------------------------------------

def get_db_connection():
    """Create and return a PostgreSQL connection."""
    conn = psycopg2.connect(**DB_CONFIG)
    conn.autocommit = False
    return conn


def get_existing_ids(conn, id_list: list) -> set:
    """Check which idFallo values already exist in the DB."""
    if not id_list:
        return set()
    cur = conn.cursor()
    # Process in chunks to avoid too-long queries
    existing = set()
    for i in range(0, len(id_list), 1000):
        chunk = id_list[i:i + 1000]
        placeholders = ",".join(["%s"] * len(chunk))
        cur.execute(
            f"SELECT id_externo FROM fallos WHERE fuente = %s "
            f"AND id_externo IN ({placeholders})",
            [FUENTE] + [str(x) for x in chunk]
        )
        existing.update(row[0] for row in cur.fetchall())
    return existing


def get_ids_missing_text(conn, id_list: list) -> set:
    """Find IDs that exist in DB but lack texto_completo."""
    if not id_list:
        return set()
    cur = conn.cursor()
    missing = set()
    for i in range(0, len(id_list), 1000):
        chunk = id_list[i:i + 1000]
        placeholders = ",".join(["%s"] * len(chunk))
        cur.execute(
            f"SELECT id_externo FROM fallos WHERE fuente = %s "
            f"AND id_externo IN ({placeholders}) "
            f"AND (texto_completo IS NULL OR texto_completo = '')",
            [FUENTE] + [str(x) for x in chunk]
        )
        missing.update(row[0] for row in cur.fetchall())
    return missing


def upsert_batch(conn, records: list):
    """Batch upsert records into the fallos table."""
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
        for record in records:
            try:
                cur.execute(sql, record)
                conn.commit()
            except Exception as e2:
                conn.rollback()
                log.error(
                    f"Single upsert failed for id_externo={record.get('id_externo')}: {e2}"
                )


def enrich_voces_sumario(conn, id_fallo: int, voces: list, sumario_text: str):
    """Update an existing record with voces and/or sumario data from search."""
    updates = []
    params = []

    if voces:
        updates.append("voces = COALESCE(voces, %s::text[])")
        params.append(voces)
    if sumario_text:
        updates.append(
            "sumario = CASE "
            "WHEN sumario IS NULL OR sumario = '' THEN %s "
            "WHEN sumario NOT LIKE '%%' || %s || '%%' "
            "THEN sumario || E'\\n\\n---\\n\\n' || %s "
            "ELSE sumario END"
        )
        params.extend([sumario_text, sumario_text[:100], sumario_text])

    if not updates:
        return

    updates.append("updated_at = NOW()")
    sql = (
        f"UPDATE fallos SET {', '.join(updates)} "
        f"WHERE fuente = %s AND id_externo = %s"
    )
    params.extend([FUENTE, str(id_fallo)])

    cur = conn.cursor()
    try:
        cur.execute(sql, params)
        conn.commit()
    except Exception as e:
        conn.rollback()
        log.error(f"Enrich failed for id_fallo={id_fallo}: {e}")


# ---------------------------------------------------------------------------
# State management (resume support)
# ---------------------------------------------------------------------------

def load_state() -> dict:
    """Load scraper state from disk."""
    if os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
        except (json.JSONDecodeError, IOError):
            pass
    return {}


def save_state(state: dict):
    """Save scraper state to disk."""
    with open(STATE_FILE, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=2, ensure_ascii=False)


# ---------------------------------------------------------------------------
# Phase 1: Search and collect IDs + sumario data
# ---------------------------------------------------------------------------

def generate_month_ranges(start_year: int, start_month: int,
                          end_year: int, end_month: int) -> list:
    """Generate (desde_str, hasta_str, label) tuples for each month in range."""
    ranges = []
    y, m = start_year, start_month
    while (y, m) <= (end_year, end_month):
        last_day = calendar.monthrange(y, m)[1]
        desde = f"01/{m:02d}/{y}"
        hasta = f"{last_day:02d}/{m:02d}/{y}"
        label = f"{y}-{m:02d}"
        ranges.append((desde, hasta, label))
        m += 1
        if m > 12:
            m = 1
            y += 1
    return ranges


def search_month(session: requests.Session, desde: str, hasta: str,
                 label: str) -> tuple:
    """
    Search JUBA for a specific date range.
    Returns (set of idFallo, list of sumario_data dicts).

    Handles pagination through all result pages.
    """
    all_ids = set()
    all_sumarios = []

    # Step 1: Load the search page to get fresh ASP.NET tokens
    resp = fetch_with_retry(session, SEARCH_URL, timeout=30)
    if not resp:
        log.error(f"[{label}] Could not load search page")
        return all_ids, all_sumarios

    fields = get_asp_form_fields(resp.text)

    # Step 2: Submit the search
    query = f"FechaDesdeFallo:{desde} Y FechaHastaFallo:{hasta}"
    search_data = {
        "__EVENTTARGET": "",
        "__EVENTARGUMENT": "",
        "__VIEWSTATE": fields["__VIEWSTATE"],
        "__VIEWSTATEGENERATOR": fields["__VIEWSTATEGENERATOR"],
        "__EVENTVALIDATION": fields["__EVENTVALIDATION"],
        "__PREVIOUSPAGE": fields.get("__PREVIOUSPAGE", ""),
        "ctl00$cphMainContent$TipoBusqueda": "rdbBusquedaIntegral",
        "ctl00$cphMainContent$txtExpresionBusquedaIntegral": query,
        "ctl00$cphMainContent$txtExpresionBusquedaRapida": "",
        "ctl00$cphMainContent$btnRealizarBusqueda": "Buscar",
        "ctl00$cphMainContent$txtBusquedaAsistidaGenerada": "",
        "ctl00$cphMainContent$txtPrimeraCarga": "",
        "ctl00$cphMainContent$Anclar": "",
        "ctl00$cphMainContent$txtPalabrasResaltar": "",
        "ctl00$cphMainContent$txtDivImprimir": "",
        "ctl00$cphMainContent$txtFechaFalloDesde": desde,
        "ctl00$cphMainContent$txtFechaFalloHasta": hasta,
    }

    time.sleep(SEARCH_DELAY)
    resp = fetch_with_retry(session, SEARCH_URL, method="POST",
                            data=search_data, timeout=90)
    if not resp:
        log.error(f"[{label}] Search request failed")
        return all_ids, all_sumarios

    # Check total results
    count_match = re.search(r"Resultado:\s*\d+\s*de\s*(\d+)", resp.text)
    if not count_match:
        log.info(f"[{label}] No results found (query may exceed limit)")
        return all_ids, all_sumarios

    total = int(count_match.group(1))
    max_pages = (total + RESULTS_PER_PAGE - 1) // RESULTS_PER_PAGE
    log.info(f"[{label}] Found {total} sumarios ({max_pages} pages)")

    # Process page 1
    page_ids = extract_fallo_ids_from_search(resp.text)
    all_ids.update(page_ids)
    sumarios = extract_sumario_data_from_search(resp.text)
    all_sumarios.extend(sumarios)

    # Paginate through remaining pages
    for page in range(2, max_pages + 1):
        time.sleep(SEARCH_DELAY)

        fields = get_asp_form_fields(resp.text)
        page_data = {
            "__EVENTTARGET": "ctl00$cphMainContent$lnkSiguiente",
            "__EVENTARGUMENT": "",
            "__VIEWSTATE": fields["__VIEWSTATE"],
            "__VIEWSTATEGENERATOR": fields["__VIEWSTATEGENERATOR"],
            "__EVENTVALIDATION": fields["__EVENTVALIDATION"],
            "__PREVIOUSPAGE": fields.get("__PREVIOUSPAGE", ""),
            "ctl00$cphMainContent$TipoBusqueda": "rdbBusquedaIntegral",
            "ctl00$cphMainContent$txtExpresionBusquedaIntegral": query,
            "ctl00$cphMainContent$txtExpresionBusquedaRapida": "",
            "ctl00$cphMainContent$txtBusquedaAsistidaGenerada": "",
            "ctl00$cphMainContent$txtPrimeraCarga": "",
            "ctl00$cphMainContent$Anclar": "1",
            "ctl00$cphMainContent$txtPalabrasResaltar": "",
            "ctl00$cphMainContent$txtDivImprimir": "",
            "ctl00$cphMainContent$txtFechaFalloDesde": desde,
            "ctl00$cphMainContent$txtFechaFalloHasta": hasta,
        }

        resp = fetch_with_retry(session, SEARCH_URL, method="POST",
                                data=page_data, timeout=90)
        if not resp:
            log.warning(f"[{label}] Page {page}/{max_pages} failed, stopping pagination")
            break

        page_ids = extract_fallo_ids_from_search(resp.text)
        if not page_ids:
            # Verify we actually got a results page
            if "Resultado:" not in resp.text:
                log.warning(f"[{label}] Page {page} returned no results page, stopping")
                break

        all_ids.update(page_ids)
        sumarios = extract_sumario_data_from_search(resp.text)
        all_sumarios.extend(sumarios)

        if page % 10 == 0:
            log.info(
                f"[{label}] Page {page}/{max_pages}: "
                f"{len(all_ids)} unique IDs so far"
            )

    log.info(
        f"[{label}] Collected {len(all_ids)} unique fallo IDs "
        f"from {len(all_sumarios)} sumarios"
    )
    return all_ids, all_sumarios


# ---------------------------------------------------------------------------
# Phase 2: Fetch fallo details
# ---------------------------------------------------------------------------

def fetch_fallo_details(session: requests.Session, conn,
                        fallo_ids: set, skip_existing: bool = True) -> int:
    """
    Fetch detail pages for each idFallo and upsert into DB.
    Returns count of successfully scraped records.
    """
    ids_to_fetch = sorted(int(x) for x in fallo_ids)

    if skip_existing:
        existing = get_existing_ids(conn, ids_to_fetch)
        # Also check which existing records are missing texto_completo
        missing_text = get_ids_missing_text(conn, ids_to_fetch)
        # Skip IDs that exist AND have texto_completo
        ids_to_skip = existing - set(str(x) for x in ids_to_fetch if str(x) in missing_text)
        ids_to_fetch = [x for x in ids_to_fetch if str(x) not in ids_to_skip]
        log.info(
            f"Skipping {len(ids_to_skip)} IDs already in DB with texto_completo. "
            f"Fetching {len(ids_to_fetch)} IDs "
            f"({len(missing_text)} existing but missing texto_completo)."
        )

    if not ids_to_fetch:
        log.info("No fallo details to fetch.")
        return 0

    batch = []
    scraped = 0
    errors = 0

    pbar = tqdm(ids_to_fetch, desc="Fetching fallo details", unit="fallo")
    for id_fallo in pbar:
        time.sleep(REQUEST_DELAY)

        url = DETAIL_URL.format(id=id_fallo)
        resp = fetch_with_retry(session, url, timeout=30)

        if not resp:
            errors += 1
            pbar.set_postfix(scraped=scraped, errors=errors)
            continue

        fallo = extract_fallo_from_detail(resp.text, id_fallo)

        if fallo is None:
            # Page exists but has no data (empty template)
            log.debug(f"ID {id_fallo}: empty detail page")
            errors += 1
            pbar.set_postfix(scraped=scraped, errors=errors)
            continue

        batch.append(fallo)
        scraped += 1

        if len(batch) >= BATCH_SIZE:
            upsert_batch(conn, batch)
            batch = []

        pbar.set_postfix(scraped=scraped, errors=errors)

    # Final batch
    if batch:
        upsert_batch(conn, batch)

    log.info(f"Detail fetch complete: {scraped} scraped, {errors} errors")
    return scraped


# ---------------------------------------------------------------------------
# Phase 3: Enrich with sumario/voces from search data
# ---------------------------------------------------------------------------

def enrich_from_sumarios(conn, all_sumarios: list) -> int:
    """
    Use sumario data collected during search to enrich DB records
    with voces and sumario text.
    Returns count of enriched records.
    """
    enriched = 0
    for sumario in all_sumarios:
        voces = sumario.get("voces", [])
        sumario_text = sumario.get("sumario_text", "")
        fallo_ids = sumario.get("fallo_ids", set())

        if not voces and not sumario_text:
            continue

        for fid in fallo_ids:
            enrich_voces_sumario(conn, int(fid), voces, sumario_text)
            enriched += 1

    log.info(f"Enriched {enriched} fallo-sumario links")
    return enriched


# ---------------------------------------------------------------------------
# Main orchestration
# ---------------------------------------------------------------------------

def run_scraper(start_year: int, start_month: int,
                end_year: int, end_month: int,
                ids_only: bool = False,
                details_only: bool = False,
                resume: bool = False,
                skip_existing: bool = True):
    """
    Main scraper orchestration.

    1. For each month in range, search and collect fallo IDs + sumario data
    2. Fetch detail pages for all collected IDs
    3. Enrich records with voces/sumario from search data
    """
    session = create_session()
    conn = get_db_connection()

    try:
        # Load state for resume
        state = load_state() if resume else {}
        completed_months = set(state.get("completed_months", []))
        all_collected_ids = set(state.get("collected_ids", []))

        month_ranges = generate_month_ranges(
            start_year, start_month, end_year, end_month
        )

        if not details_only:
            # Phase 1: Search and collect IDs
            log.info(
                f"=== Phase 1: Searching {len(month_ranges)} months "
                f"({start_year}-{start_month:02d} to "
                f"{end_year}-{end_month:02d}) ==="
            )

            all_sumarios = []
            total_sumario_count = 0

            for desde, hasta, label in month_ranges:
                if resume and label in completed_months:
                    log.info(f"[{label}] Already completed (resume), skipping")
                    continue

                month_ids, month_sumarios = search_month(
                    session, desde, hasta, label
                )
                all_collected_ids.update(month_ids)
                all_sumarios.extend(month_sumarios)
                total_sumario_count += len(month_sumarios)

                # Save state after each month
                completed_months.add(label)
                save_state({
                    "completed_months": sorted(completed_months),
                    "collected_ids": sorted(all_collected_ids),
                    "last_update": datetime.now().isoformat(),
                })

                log.info(
                    f"[{label}] Running total: {len(all_collected_ids)} unique IDs, "
                    f"{total_sumario_count} sumarios"
                )

            log.info(
                f"=== Phase 1 complete: {len(all_collected_ids)} unique fallo IDs "
                f"from {total_sumario_count} sumarios ==="
            )

            if ids_only:
                log.info("--ids-only mode: stopping after ID collection")
                return

        else:
            # details-only mode: load IDs from state file
            state = load_state()
            all_collected_ids = set(state.get("collected_ids", []))
            all_sumarios = []  # no sumarios in details-only mode
            if not all_collected_ids:
                log.error(
                    "No collected IDs found in state file. "
                    "Run without --details-only first."
                )
                return
            log.info(
                f"Loaded {len(all_collected_ids)} IDs from state file"
            )

        # Phase 2: Fetch detail pages (run BEFORE enrichment so records exist)
        log.info(
            f"=== Phase 2: Fetching details for "
            f"{len(all_collected_ids)} unique IDs ==="
        )
        scraped = fetch_fallo_details(
            session, conn, all_collected_ids,
            skip_existing=skip_existing
        )

        # Phase 3: Enrich with voces/sumario (AFTER records exist in DB)
        if all_sumarios:
            log.info(
                f"=== Phase 3: Enriching from "
                f"{len(all_sumarios)} sumario records ==="
            )
            enrich_from_sumarios(conn, all_sumarios)

        log.info(f"=== All phases complete. {scraped} records upserted. ===")

    finally:
        conn.close()
        log.info("Database connection closed.")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main():
    global REQUEST_DELAY, SEARCH_DELAY, BATCH_SIZE

    parser = argparse.ArgumentParser(
        description=(
            "JUBA Search Scraper - Collect 2021-2026 jurisprudencia "
            "via the JUBA search interface"
        )
    )

    parser.add_argument(
        "--year", type=int, default=None,
        help="Scrape a specific year only (e.g. 2024)"
    )
    parser.add_argument(
        "--from", dest="from_month", type=str, default=None,
        help="Start month in YYYY-MM format (default: 2021-01)"
    )
    parser.add_argument(
        "--to", dest="to_month", type=str, default=None,
        help="End month in YYYY-MM format (default: current month)"
    )
    parser.add_argument(
        "--ids-only", action="store_true",
        help="Only search and collect IDs (skip detail fetching)"
    )
    parser.add_argument(
        "--details-only", action="store_true",
        help="Only fetch details for IDs already collected (from state file)"
    )
    parser.add_argument(
        "--resume", action="store_true",
        help="Resume from last incomplete month (uses state file)"
    )
    parser.add_argument(
        "--no-skip", action="store_true",
        help="Do not skip existing records (re-fetch everything)"
    )
    parser.add_argument(
        "--delay", type=float, default=REQUEST_DELAY,
        help=f"Delay between detail requests in seconds (default: {REQUEST_DELAY})"
    )
    parser.add_argument(
        "--search-delay", type=float, default=SEARCH_DELAY,
        help=f"Delay between search page requests in seconds (default: {SEARCH_DELAY})"
    )
    parser.add_argument(
        "--batch-size", type=int, default=BATCH_SIZE,
        help=f"Records per DB batch (default: {BATCH_SIZE})"
    )
    parser.add_argument(
        "--verbose", "-v", action="store_true",
        help="Verbose (DEBUG) logging"
    )

    args = parser.parse_args()

    if args.verbose:
        log.setLevel(logging.DEBUG)

    REQUEST_DELAY = args.delay
    SEARCH_DELAY = args.search_delay
    BATCH_SIZE = args.batch_size

    # Determine date range
    now = datetime.now()

    if args.year:
        start_year, start_month = args.year, 1
        if args.year < now.year:
            end_year, end_month = args.year, 12
        else:
            end_year, end_month = now.year, now.month
    elif args.from_month:
        parts = args.from_month.split("-")
        start_year, start_month = int(parts[0]), int(parts[1])
        if args.to_month:
            parts = args.to_month.split("-")
            end_year, end_month = int(parts[0]), int(parts[1])
        else:
            end_year, end_month = now.year, now.month
    else:
        start_year, start_month = DEFAULT_START_YEAR, DEFAULT_START_MONTH
        end_year, end_month = now.year, now.month

    log.info(
        f"JUBA Search Scraper starting: "
        f"{start_year}-{start_month:02d} to {end_year}-{end_month:02d}"
    )
    log.info(
        f"Settings: delay={REQUEST_DELAY}s, search_delay={SEARCH_DELAY}s, "
        f"batch_size={BATCH_SIZE}"
    )

    run_scraper(
        start_year=start_year,
        start_month=start_month,
        end_year=end_year,
        end_month=end_month,
        ids_only=args.ids_only,
        details_only=args.details_only,
        resume=args.resume,
        skip_existing=not args.no_skip,
    )


if __name__ == "__main__":
    main()
