#!/usr/bin/env python3
"""
CABA Jurisprudence Scraper
==========================
Scrapes jurisprudence records from CABA's Tribunal Superior de Justicia (TSJ)
using two complementary data sources:

1. TSJ Open Data (CKAN): CSV files with sentencias metadata (2016-2026)
   https://datos.tsjbaires.gob.ar/dataset/sentencias
   Fast bulk import of structured metadata.

2. TSJ Jurisprudence Search (ASP): Full-text search with PDF download links
   http://jurisprudencia.tsjbaires.gob.ar/jurisprudencia/
   HTML scraping for richer data (caratula, tesauro terms, PDF links).

Note on JURISTECA (juristeca.jusbaires.gob.ar):
  The Inmagic/ASP backend is currently down (503). WordPress frontend only
  has 2 test records. When it comes back, we could add a JURISTECA scraper
  that queries the WP REST API (custom post types: fallo, sumario).

Modes:
  --full            Import ALL records from both sources
  --update          Incremental: only recent records (last 90 days)
  --source ckan     Only import from CKAN CSV files
  --source tsj      Only scrape from TSJ ASP search
  --year 2025       Specific year (for CKAN source)
  --date-from/--date-to  Date range for TSJ search (DD/MM/YYYY)

Usage examples:
  python scraper_caba.py --full
  python scraper_caba.py --full --source ckan
  python scraper_caba.py --full --source tsj
  python scraper_caba.py --update
  python scraper_caba.py --full --source ckan --year 2025
  python scraper_caba.py --full --source tsj --date-from 01/01/2026 --date-to 31/03/2026

Data sources validated March 2026:
  - CKAN API: ~24K sentencias records across 2016-2026 CSVs
  - TSJ ASP search: 24,668 records (1998-2026), HTML scraping
  - PDF downloads via expedientes_download_EJE.php / expedientes_download.php
"""

import argparse
import csv
import hashlib
import io
import json
import logging
import os
import re
import sys
import time
from datetime import datetime, timedelta
from html import unescape
from typing import Any, Dict, List, Optional, Tuple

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

# TSJ CKAN (Open Data Portal)
CKAN_BASE_URL = "https://datos.tsjbaires.gob.ar"
CKAN_API_URL = f"{CKAN_BASE_URL}/api/3/action/package_show"
CKAN_DATASET_ID = "sentencias"
# CKAN file URLs use a different host
CKAN_DOWNLOAD_HOST = "https://ckanprodtsjbaires.mole.guru"

# TSJ Jurisprudence ASP Search (HTTP only - HTTPS returns 404)
TSJ_SEARCH_URL = "http://jurisprudencia.tsjbaires.gob.ar/jurisprudencia/resultadoBusqueda.asp"
TSJ_CLASIF_URL = "http://jurisprudencia.tsjbaires.gob.ar/jurisprudencia/clasificaciones.asp"
TSJ_PDF_BASE_EJE = "http://www.tsjbaires.gov.ar/components/com_expedientes/expedientes_download_EJE.php"
TSJ_PDF_BASE_LEGACY = "http://www.tsjbaires.gov.ar/components/com_expedientes/expedientes_download.php"

PAGE_SIZE = 100          # records per page for TSJ search
REQUEST_DELAY = 0.5      # seconds between requests
MAX_RETRIES = 3
RETRY_BACKOFF = 2        # exponential backoff multiplier
BATCH_SIZE = 100         # rows per INSERT batch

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
log = logging.getLogger("caba_scraper")


# ---------------------------------------------------------------------------
# HTTP helpers
# ---------------------------------------------------------------------------

_session: Optional[requests.Session] = None


def get_session() -> requests.Session:
    """Get or create a requests Session."""
    global _session
    if _session is None:
        _session = requests.Session()
        _session.headers.update({
            "User-Agent": BROWSER_UA,
            "Accept-Language": "es-AR,es;q=0.9",
        })
    return _session


def _session_reset():
    """Reset HTTP session."""
    global _session
    _session = None


def request_with_retry(
    url: str,
    method: str = "GET",
    params: Optional[dict] = None,
    data: Optional[dict] = None,
    retries: int = MAX_RETRIES,
    timeout: int = 60,
) -> requests.Response:
    """Make an HTTP request with retries and exponential backoff."""
    session = get_session()
    for attempt in range(1, retries + 1):
        try:
            if method.upper() == "POST":
                resp = session.post(url, data=data, params=params, timeout=timeout)
            else:
                resp = session.get(url, params=params, timeout=timeout)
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
            if attempt == 2:
                _session_reset()
    raise RuntimeError("request_with_retry exhausted retries")


# ---------------------------------------------------------------------------
# Database
# ---------------------------------------------------------------------------

_conn = None


def get_connection():
    """Get or create PostgreSQL connection."""
    global _conn
    if _conn is None or _conn.closed:
        _conn = psycopg2.connect(**DB_CONFIG)
        _conn.autocommit = False
    return _conn


def upsert_batch(records: List[Dict[str, Any]]) -> int:
    """
    Batch upsert records into the fallos table.
    Returns number of rows affected.
    """
    if not records:
        return 0

    conn = get_connection()
    sql = """
        INSERT INTO fallos (
            fuente, id_externo, tribunal, jurisdiccion, provincia,
            materia, fecha, caratula, magistrados, tipo_fallo,
            voces, sumario, texto_completo, url_original, url_pdf,
            metadata, updated_at
        ) VALUES (
            %(fuente)s, %(id_externo)s, %(tribunal)s, %(jurisdiccion)s, %(provincia)s,
            %(materia)s, %(fecha)s, %(caratula)s, %(magistrados)s, %(tipo_fallo)s,
            %(voces)s, %(sumario)s, %(texto_completo)s, %(url_original)s, %(url_pdf)s,
            %(metadata)s, now()
        )
        ON CONFLICT (fuente, id_externo) DO UPDATE SET
            tribunal      = COALESCE(EXCLUDED.tribunal, fallos.tribunal),
            jurisdiccion  = COALESCE(EXCLUDED.jurisdiccion, fallos.jurisdiccion),
            provincia     = COALESCE(EXCLUDED.provincia, fallos.provincia),
            materia       = COALESCE(EXCLUDED.materia, fallos.materia),
            fecha         = COALESCE(EXCLUDED.fecha, fallos.fecha),
            caratula      = COALESCE(EXCLUDED.caratula, fallos.caratula),
            magistrados   = COALESCE(EXCLUDED.magistrados, fallos.magistrados),
            tipo_fallo    = COALESCE(EXCLUDED.tipo_fallo, fallos.tipo_fallo),
            voces         = CASE WHEN EXCLUDED.voces IS NOT NULL AND array_length(EXCLUDED.voces, 1) > 0
                            THEN EXCLUDED.voces ELSE fallos.voces END,
            sumario       = COALESCE(EXCLUDED.sumario, fallos.sumario),
            texto_completo = COALESCE(EXCLUDED.texto_completo, fallos.texto_completo),
            url_original  = COALESCE(EXCLUDED.url_original, fallos.url_original),
            url_pdf       = COALESCE(EXCLUDED.url_pdf, fallos.url_pdf),
            metadata      = fallos.metadata || EXCLUDED.metadata,
            updated_at    = now()
    """
    try:
        with conn.cursor() as cur:
            psycopg2.extras.execute_batch(cur, sql, records, page_size=BATCH_SIZE)
        conn.commit()
        return len(records)
    except Exception as exc:
        conn.rollback()
        log.error("Upsert batch failed: %s", exc)
        raise


# ---------------------------------------------------------------------------
# Source 1: CKAN CSV Import
# ---------------------------------------------------------------------------

# CKAN resource IDs for sentencias CSVs (validated March 2026)
CKAN_SENTENCIAS_RESOURCES = {
    2016: {"csv_id": "701006a3-88aa-4c8a-8075-aae9793e15b8", "delimiter": ","},
    2017: {"csv_id": "66990d0e-466f-4ee1-a34c-163d86086655", "delimiter": ";"},
    2018: {"csv_id": "e565d6cb-eff1-468d-8333-93fb0a7b6fde", "delimiter": ";"},
    2019: {"csv_id": "0c73cf1f-130c-426f-a599-8eb60d670443", "delimiter": ";"},
    2020: {"csv_id": "523349ad-05c9-423e-bec3-3ac0c4d53967", "delimiter": ";"},
    2021: {"csv_id": "7845bddb-1ef3-4df1-9451-9b808bf2bcc3", "delimiter": ";"},
    2022: {"csv_id": "64edc7bf-3bbb-41fc-a873-15d22519331e", "delimiter": ";"},
    2023: {"csv_id": "b1292277-98dd-40f9-ba66-587c26ac35d9", "delimiter": ";"},
    2024: {"csv_id": "4d62bcf1-629d-4695-8efe-528c2c15be8e", "delimiter": ";"},
    2025: {"csv_id": "79dc283e-8275-4516-8236-cd99cb408214", "delimiter": ";"},
    2026: {"csv_id": "38447d24-1712-427c-9ad6-84457b27b1c6", "delimiter": ";"},
}

# Dataset ID for building download URL
CKAN_DATASET_UUID = "82b2f876-d12f-41cd-a6a9-8b7ca9960d71"

# Column name normalization map (2016 uses 'fecha_resolucion', 2026 uses 'fecha')
CKAN_COLUMN_MAP = {
    "tipo_resolucion": "tipo_resolucion",
    "fecha": "fecha",
    "fecha_resolucion": "fecha",
    "secretaria_tramite": "secretaria_tramite",
    "objeto_procesal": "objeto_procesal",
    "juez_tramite": "juez_tramite",
    "inicio_expediente": "inicio_expediente",
    "numero_registro": "numero_registro",
    "resolutivo": "resolutivo",
    "acumulado": "acumulado",
}


def download_ckan_csv(year: int) -> str:
    """Download a CKAN CSV file for a given year and return its content as string."""
    resource_info = CKAN_SENTENCIAS_RESOURCES.get(year)
    if not resource_info:
        raise ValueError(f"No CKAN resource configured for year {year}")

    csv_id = resource_info["csv_id"]
    url = (
        f"{CKAN_DOWNLOAD_HOST}/dataset/{CKAN_DATASET_UUID}"
        f"/resource/{csv_id}/download/sentencias-{year}.csv"
    )
    # Special filename for 2016
    if year == 2016:
        url = (
            f"{CKAN_DOWNLOAD_HOST}/dataset/{CKAN_DATASET_UUID}"
            f"/resource/{csv_id}/download/sentencias-{year}.csv"
        )

    log.info("Downloading CKAN CSV for year %d: %s", year, url)
    resp = request_with_retry(url, timeout=120)
    resp.encoding = "utf-8"  # Try UTF-8 first
    content = resp.text

    # If we see mojibake, try latin-1
    if "\ufffd" in content or "\\x" in repr(content[:200]):
        resp.encoding = "latin-1"
        content = resp.text

    return content


def parse_date_flexible(date_str: str) -> Optional[str]:
    """
    Parse dates from various formats used in CKAN CSVs.
    Returns ISO format YYYY-MM-DD or None.

    Formats seen:
      - DD/MM/YYYY (2017+)
      - D/M/YYYY (2017+ without leading zeros)
      - YYYY-MM-DD (2016)
    """
    if not date_str or not date_str.strip():
        return None
    date_str = date_str.strip()

    # ISO format
    if re.match(r"\d{4}-\d{2}-\d{2}", date_str):
        return date_str[:10]

    # DD/MM/YYYY or D/M/YYYY
    parts = date_str.split("/")
    if len(parts) == 3:
        try:
            day = int(parts[0])
            month = int(parts[1])
            year = int(parts[2])
            return f"{year:04d}-{month:02d}-{day:02d}"
        except (ValueError, IndexError):
            pass

    log.debug("Could not parse date: '%s'", date_str)
    return None


def normalize_secretaria(sec: str) -> str:
    """Normalize secretaria abbreviations to full names."""
    sec = sec.strip().upper()
    mapping = {
        "SAC": "Secretaria de Asuntos Civiles y Comerciales",
        "SAO": "Secretaria de Asuntos Originarios",
        "SACAYT": "Secretaria de Asuntos Contencioso-Administrativos y Tributarios",
        "SAL": "Secretaria de Asuntos Laborales",
        "SACYC": "Secretaria de Asuntos Civiles y Comerciales",
        "SAPPJCYF": "Secretaria de Asuntos Penales, Penales Juveniles, Contravencionales y de Faltas",
        "SAOYRC": "Secretaria de Asuntos Originarios y Relaciones Comunitarias",
        "TSN": "Tribunal Superior - Asuntos No Contenciosos",
    }
    return mapping.get(sec, sec)


def generate_ckan_id(year: int, numero_registro: str, fecha: str, tipo: str) -> str:
    """Generate a deterministic id_externo for a CKAN record."""
    raw = f"ckan_{year}_{numero_registro}_{fecha}_{tipo}"
    return hashlib.md5(raw.encode("utf-8")).hexdigest()[:16]


def parse_ckan_row(row: dict, year: int) -> Optional[Dict[str, Any]]:
    """Parse a single CKAN CSV row into a record dict for upsert."""
    # Normalize column names
    normalized = {}
    for col, val in row.items():
        col_lower = col.strip().lower()
        mapped = CKAN_COLUMN_MAP.get(col_lower)
        if mapped:
            normalized[mapped] = val.strip() if val else ""

    # Skip empty rows
    if not any(normalized.values()):
        return None

    fecha = parse_date_flexible(normalized.get("fecha", ""))
    numero_registro = normalized.get("numero_registro", "")
    tipo_resolucion = normalized.get("tipo_resolucion", "")

    # Generate a stable unique ID
    id_externo = f"tsj_ckan_{year}_{numero_registro}"

    secretaria = normalized.get("secretaria_tramite", "")
    objeto_procesal = normalized.get("objeto_procesal", "")
    juez = normalized.get("juez_tramite", "")
    resolutivo = normalized.get("resolutivo", "")
    acumulado = normalized.get("acumulado", "")
    inicio_exp = normalized.get("inicio_expediente", "")

    # Build metadata
    metadata = {
        "source": "ckan_open_data",
        "year_file": year,
        "numero_registro": numero_registro,
        "resolutivo": resolutivo,
        "acumulado": acumulado,
        "inicio_expediente": inicio_exp,
        "objeto_procesal": objeto_procesal,
        "secretaria_tramite": secretaria,
    }

    return {
        "fuente": "tsj_caba",
        "id_externo": id_externo,
        "tribunal": "Tribunal Superior de Justicia de la CABA",
        "jurisdiccion": "CABA",
        "provincia": "CABA",
        "materia": objeto_procesal or None,
        "fecha": fecha,
        "caratula": objeto_procesal or None,
        "magistrados": juez or None,
        "tipo_fallo": tipo_resolucion or None,
        "voces": None,
        "sumario": f"Resolutivo: {resolutivo}" if resolutivo else None,
        "texto_completo": None,
        "url_original": None,
        "url_pdf": None,
        "metadata": json.dumps(metadata, ensure_ascii=False),
    }


def import_ckan_year(year: int) -> Tuple[int, int]:
    """
    Import all sentencias from a CKAN CSV for a given year.
    Returns (fetched, upserted).
    """
    resource_info = CKAN_SENTENCIAS_RESOURCES.get(year)
    if not resource_info:
        log.warning("No CKAN resource for year %d, skipping.", year)
        return 0, 0

    content = download_ckan_csv(year)
    delimiter = resource_info["delimiter"]

    reader = csv.DictReader(io.StringIO(content), delimiter=delimiter)

    records = []
    fetched = 0
    upserted = 0

    for row in reader:
        rec = parse_ckan_row(row, year)
        if rec is None:
            continue
        records.append(rec)
        fetched += 1

        if len(records) >= BATCH_SIZE:
            upserted += upsert_batch(records)
            records = []

    if records:
        upserted += upsert_batch(records)

    log.info("CKAN year %d: fetched=%d, upserted=%d", year, fetched, upserted)
    return fetched, upserted


def import_ckan_all(years: Optional[List[int]] = None) -> Tuple[int, int]:
    """
    Import sentencias from all CKAN CSV files.
    Returns (total_fetched, total_upserted).
    """
    if years is None:
        years = sorted(CKAN_SENTENCIAS_RESOURCES.keys())

    total_fetched = 0
    total_upserted = 0

    for year in tqdm(years, desc="CKAN years"):
        try:
            f, u = import_ckan_year(year)
            total_fetched += f
            total_upserted += u
            time.sleep(REQUEST_DELAY)
        except Exception as exc:
            log.error("Failed to import CKAN year %d: %s", year, exc)

    return total_fetched, total_upserted


# ---------------------------------------------------------------------------
# Source 2: TSJ ASP Jurisprudence Search (HTML Scraping)
# ---------------------------------------------------------------------------


def tsj_search(
    date_from: str = "",
    date_to: str = "",
    caratula: str = "",
    texto: str = "",
    page: int = 1,
    page_size: int = PAGE_SIZE,
) -> str:
    """
    Execute a search on the TSJ jurisprudence ASP system.
    Returns raw HTML response.

    Form fields (validated March 2026):
      expNro, expFechaResDesde, expFechaResHasta, expCaratula,
      textoLibreTodas, textoLibreFrase, textoLibreAlgunas, textoLibreExcluyendo,
      hdnPaginaOrigen, sModoOpe, pag, cantRegPagina,
      termino_elegido, IDtermino_elegido, ordenInicial, ordenResCampo, ordenResTipo,
      rebusq, rebusqIdTermino, rebusqDescTermino, limpiarBusq
    """
    form_data = {
        "expNro": "",
        "expFechaResDesde": date_from,
        "expFechaResHasta": date_to,
        "expCaratula": caratula,
        "textoLibreTodas": texto,
        "textoLibreFrase": "",
        "textoLibreAlgunas": "",
        "textoLibreExcluyendo": "",
        "hdnPaginaOrigen": "busqueda.asp",
        "sModoOpe": "",
        "pag": str(page),
        "cantRegPagina": str(page_size),
        "termino_elegido": "",
        "IDtermino_elegido": "",
        "ordenInicial": "",
        "ordenResCampo": "",
        "ordenResTipo": "",
        "rebusq": "",
        "rebusqIdTermino": "",
        "rebusqDescTermino": "",
        "limpiarBusq": "",
    }

    resp = request_with_retry(
        TSJ_SEARCH_URL, method="POST", data=form_data, timeout=60
    )
    # TSJ uses ISO-8859-1 encoding
    resp.encoding = "iso-8859-1"
    return resp.text


def parse_total_results(html: str) -> int:
    """Extract total result count from TSJ search results HTML."""
    match = re.search(
        r'Se encontraron\s*<span[^>]*>(\d+)</span>\s*resultados', html
    )
    if match:
        return int(match.group(1))
    return 0


def parse_tsj_results(html: str) -> List[Dict[str, Any]]:
    """
    Parse TSJ search results HTML into a list of record dicts.

    The HTML table structure per result is two <tr> rows:
      Row 1: <td>row_num</td> <td>exp_nro</td> <td>caratula</td>
             <td>secretaria</td> <td>fecha</td> <td>downloadPDF link</td>
             <td>checkbox</td>
      Row 2: <td colspan=7> tesauro terms + sentencias-vinculadas div

    We use the checkbox value as primary data source since it contains
    all structured fields: "nroExp_anio_incidente_movimiento_origen"
    """
    records = []

    # Pattern for the checkbox which contains all key fields
    # Value format: "363796_2026_0_514248_EJE"
    checkbox_pattern = re.compile(
        r'class="js-checkbox-expediente"\s+type="checkbox"\s+name="expediente"\s+'
        r'value="(\d+)_(\d+)_(\d+)_(\d+)_([^"]+)"'
    )

    # Extract all rows with caratulas using the Dest class for row numbers
    row_pattern = re.compile(
        r'<td[^>]*class="resultadoFila(Impar|Par)Dest"[^>]*><b>(\d+)\.</b></td>\s*'
        r'<td[^>]*class="resultadoFila\1"[^>]*><b>(\d+)</b></td>\s*'
        r'<td[^>]*class="resultadoFila\1"[^>]*><b>(.*?)</b></td>\s*'
        r'<td[^>]*class="resultadoFila\1"[^>]*(?:\s+title="([^"]*)")?[^>]*>(.*?)</td>\s*'
        r'<td[^>]*class="resultadoFila\1"[^>]*>(.*?)</td>',
        re.DOTALL,
    )

    # PDF download pattern
    pdf_pattern = re.compile(
        r"downloadPDF\('([^']+)',\s*'(\d+)',\s*'(\d+)',\s*'(\d+)',\s*'(\d+)'\)"
    )

    # sentencias-vinculadas data attributes
    clasif_pattern = re.compile(
        r'data-id-clasif="(\d+)"'
    )

    # Tesauro terms: busqPorTerminoTesauro('65108', 'QUEJA POR DENEGACION...')
    tesauro_pattern = re.compile(
        r"busqPorTerminoTesauro\('(\d+)',\s*'([^']+)'\)"
    )

    for match in row_pattern.finditer(html):
        row_type = match.group(1)  # Impar or Par
        row_num = match.group(2)
        exp_nro = match.group(3)
        caratula_html = match.group(4)
        secretaria_title = match.group(5) or ""
        secretaria = match.group(6)
        fecha_str = match.group(7)

        # Clean HTML tags from caratula
        caratula = re.sub(r"<[^>]+>", "", caratula_html).strip()
        caratula = unescape(caratula)
        secretaria = re.sub(r"<[^>]+>", "", secretaria).strip()
        fecha_str = re.sub(r"<[^>]+>", "", fecha_str).strip()
        fecha = parse_date_flexible(fecha_str)

        # Search forward from current match position -- use 8000 chars to
        # cover the PDF link, SVG icons (~4KB), checkbox, tesauro terms,
        # and clasif_id which appear in a second <tr> row below the main one.
        search_region = html[match.end():match.end() + 8000]

        pdf_match = pdf_pattern.search(search_region)
        pdf_url = None
        origen = ""
        movimiento = ""
        anio_exp = ""
        if pdf_match:
            origen = pdf_match.group(1)
            pdf_exp = pdf_match.group(2)
            pdf_inci = pdf_match.group(3)
            movimiento = pdf_match.group(4)
            anio_exp = pdf_match.group(5)
            if origen == "EJE":
                pdf_url = (
                    f"{TSJ_PDF_BASE_EJE}?expediente={pdf_exp}"
                    f"&anio={anio_exp}&incidente={pdf_inci}&movimiento={movimiento}"
                )
            else:
                pdf_url = (
                    f"{TSJ_PDF_BASE_LEGACY}?expediente={pdf_exp}"
                    f"&incidente={pdf_inci}&movimiento={movimiento}"
                )

        # Get clasificacion ID for tesauro terms
        clasif_match = clasif_pattern.search(search_region)
        clasif_id = clasif_match.group(1) if clasif_match else None

        # Extract tesauro terms (voces)
        voces = []
        for t_match in tesauro_pattern.finditer(search_region):
            term = t_match.group(2).strip()
            if term:
                voces.append(term)
            # Stop if we've hit the next result row
            if '<td' in search_region[t_match.end():t_match.end() + 100]:
                if 'resultadoFila' in search_region[t_match.end():t_match.end() + 200]:
                    break

        # Build id_externo
        id_externo = f"tsj_exp_{exp_nro}_{anio_exp or 'na'}_{movimiento or '0'}"

        records.append({
            "exp_nro": exp_nro,
            "caratula": caratula,
            "secretaria": secretaria_title or secretaria,
            "fecha": fecha,
            "fecha_str": fecha_str,
            "pdf_url": pdf_url,
            "origen": origen,
            "movimiento": movimiento,
            "anio_exp": anio_exp,
            "clasif_id": clasif_id,
            "voces": voces if voces else None,
            "id_externo": id_externo,
        })

    return records


def fetch_clasificacion(clasif_id: str) -> Optional[dict]:
    """Fetch clasificacion/tesauro data for a sentencia."""
    if not clasif_id:
        return None
    try:
        resp = request_with_retry(
            TSJ_CLASIF_URL, params={"id": clasif_id}, timeout=15
        )
        return resp.json()
    except Exception as exc:
        log.debug("Failed to fetch clasificacion %s: %s", clasif_id, exc)
        return None


def tsj_record_to_db(record: dict) -> Dict[str, Any]:
    """Convert a parsed TSJ search record into a DB record dict."""
    metadata = {
        "source": "tsj_asp_search",
        "exp_nro": record.get("exp_nro"),
        "origen": record.get("origen"),
        "movimiento": record.get("movimiento"),
        "anio_expediente": record.get("anio_exp"),
        "clasif_id": record.get("clasif_id"),
        "secretaria": record.get("secretaria"),
    }

    voces = record.get("voces")

    return {
        "fuente": "tsj_caba",
        "id_externo": record["id_externo"],
        "tribunal": "Tribunal Superior de Justicia de la CABA",
        "jurisdiccion": "CABA",
        "provincia": "CABA",
        "materia": None,
        "fecha": record.get("fecha"),
        "caratula": record.get("caratula"),
        "magistrados": None,
        "tipo_fallo": None,
        "voces": voces if voces else None,
        "sumario": None,
        "texto_completo": None,
        "url_original": (
            f"http://jurisprudencia.tsjbaires.gob.ar/jurisprudencia/"
            f"resultadoBusqueda.asp"
        ),
        "url_pdf": record.get("pdf_url"),
        "metadata": json.dumps(metadata, ensure_ascii=False),
    }


def scrape_tsj_date_range(
    date_from: str,
    date_to: str,
    fetch_clasif: bool = False,
) -> Tuple[int, int]:
    """
    Scrape TSJ jurisprudence search for a date range.
    date_from, date_to in DD/MM/YYYY format.
    Returns (total_fetched, total_upserted).
    """
    log.info("TSJ search: %s to %s", date_from, date_to)

    # First request to get total count
    html = tsj_search(date_from=date_from, date_to=date_to, page=1, page_size=PAGE_SIZE)
    total = parse_total_results(html)
    log.info("TSJ search found %d results", total)

    if total == 0:
        return 0, 0

    total_pages = (total + PAGE_SIZE - 1) // PAGE_SIZE
    total_fetched = 0
    total_upserted = 0

    # Parse first page (already fetched)
    results = parse_tsj_results(html)
    batch = []

    for rec in results:
        if fetch_clasif and rec.get("clasif_id"):
            time.sleep(REQUEST_DELAY * 0.5)
            clasif = fetch_clasificacion(rec["clasif_id"])
            if clasif:
                rec["clasif_data"] = clasif

        db_rec = tsj_record_to_db(rec)
        batch.append(db_rec)
        total_fetched += 1

        if len(batch) >= BATCH_SIZE:
            total_upserted += upsert_batch(batch)
            batch = []

    # Remaining pages
    for page in tqdm(range(2, total_pages + 1), desc="TSJ pages", initial=1, total=total_pages):
        time.sleep(REQUEST_DELAY)
        try:
            html = tsj_search(
                date_from=date_from, date_to=date_to,
                page=page, page_size=PAGE_SIZE,
            )
            results = parse_tsj_results(html)
            if not results:
                log.warning("No results parsed on page %d", page)
                continue

            for rec in results:
                if fetch_clasif and rec.get("clasif_id"):
                    time.sleep(REQUEST_DELAY * 0.5)
                    clasif = fetch_clasificacion(rec["clasif_id"])
                    if clasif:
                        rec["clasif_data"] = clasif

                db_rec = tsj_record_to_db(rec)
                batch.append(db_rec)
                total_fetched += 1

                if len(batch) >= BATCH_SIZE:
                    total_upserted += upsert_batch(batch)
                    batch = []

        except Exception as exc:
            log.error("Failed on page %d: %s", page, exc)

    if batch:
        total_upserted += upsert_batch(batch)

    log.info(
        "TSJ scrape complete: fetched=%d, upserted=%d",
        total_fetched, total_upserted,
    )
    return total_fetched, total_upserted


def scrape_tsj_full() -> Tuple[int, int]:
    """
    Scrape ALL TSJ jurisprudence by iterating year by year.
    This avoids overloading the server with a single massive query.
    """
    total_fetched = 0
    total_upserted = 0

    current_year = datetime.now().year
    years = list(range(1998, current_year + 1))

    for year in tqdm(years, desc="TSJ years"):
        date_from = f"01/01/{year}"
        date_to = f"31/12/{year}"
        try:
            f, u = scrape_tsj_date_range(date_from, date_to)
            total_fetched += f
            total_upserted += u
            log.info("Year %d: fetched=%d, upserted=%d (running total: %d/%d)",
                     year, f, u, total_fetched, total_upserted)
        except Exception as exc:
            log.error("Failed year %d: %s", year, exc)

    return total_fetched, total_upserted


def scrape_tsj_update(days: int = 90) -> Tuple[int, int]:
    """Scrape recent TSJ records (last N days)."""
    date_to_dt = datetime.now()
    date_from_dt = date_to_dt - timedelta(days=days)
    date_from = date_from_dt.strftime("%d/%m/%Y")
    date_to = date_to_dt.strftime("%d/%m/%Y")
    return scrape_tsj_date_range(date_from, date_to)


# ---------------------------------------------------------------------------
# Main orchestration
# ---------------------------------------------------------------------------


def run_full(source: Optional[str] = None, year: Optional[int] = None,
             date_from: Optional[str] = None, date_to: Optional[str] = None):
    """Run full import from specified sources."""
    total_fetched = 0
    total_upserted = 0
    errors = 0
    started = datetime.now()

    if source in (None, "ckan"):
        log.info("=" * 60)
        log.info("Starting CKAN Open Data import...")
        log.info("=" * 60)
        try:
            years = [year] if year else None
            f, u = import_ckan_all(years=years)
            total_fetched += f
            total_upserted += u
            log.info("CKAN import done: fetched=%d, upserted=%d", f, u)
        except Exception as exc:
            log.error("CKAN import failed: %s", exc)
            errors += 1

    if source in (None, "tsj"):
        log.info("=" * 60)
        log.info("Starting TSJ ASP Search scrape...")
        log.info("=" * 60)
        try:
            if date_from and date_to:
                f, u = scrape_tsj_date_range(date_from, date_to)
            else:
                f, u = scrape_tsj_full()
            total_fetched += f
            total_upserted += u
            log.info("TSJ scrape done: fetched=%d, upserted=%d", f, u)
        except Exception as exc:
            log.error("TSJ scrape failed: %s", exc)
            errors += 1

    elapsed = datetime.now() - started
    log.info("=" * 60)
    log.info("FULL IMPORT COMPLETE")
    log.info("  Total fetched:  %d", total_fetched)
    log.info("  Total upserted: %d", total_upserted)
    log.info("  Errors:         %d", errors)
    log.info("  Elapsed:        %s", elapsed)
    log.info("=" * 60)


def run_update(source: Optional[str] = None, days: int = 90):
    """Run incremental update from specified sources."""
    total_fetched = 0
    total_upserted = 0
    errors = 0
    started = datetime.now()

    current_year = datetime.now().year

    if source in (None, "ckan"):
        log.info("=" * 60)
        log.info("Starting CKAN incremental update (current year)...")
        log.info("=" * 60)
        try:
            f, u = import_ckan_all(years=[current_year])
            total_fetched += f
            total_upserted += u
        except Exception as exc:
            log.error("CKAN update failed: %s", exc)
            errors += 1

    if source in (None, "tsj"):
        log.info("=" * 60)
        log.info("Starting TSJ incremental update (last %d days)...", days)
        log.info("=" * 60)
        try:
            f, u = scrape_tsj_update(days=days)
            total_fetched += f
            total_upserted += u
        except Exception as exc:
            log.error("TSJ update failed: %s", exc)
            errors += 1

    elapsed = datetime.now() - started
    log.info("=" * 60)
    log.info("UPDATE COMPLETE")
    log.info("  Total fetched:  %d", total_fetched)
    log.info("  Total upserted: %d", total_upserted)
    log.info("  Errors:         %d", errors)
    log.info("  Elapsed:        %s", elapsed)
    log.info("=" * 60)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def main():
    parser = argparse.ArgumentParser(
        description="CABA Jurisprudence Scraper (TSJ + CKAN)",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python scraper_caba.py --full                          # All sources, all records
  python scraper_caba.py --full --source ckan            # Only CKAN CSVs
  python scraper_caba.py --full --source tsj             # Only TSJ search
  python scraper_caba.py --full --source ckan --year 2025
  python scraper_caba.py --full --source tsj --date-from 01/01/2026 --date-to 31/03/2026
  python scraper_caba.py --update                        # Last 90 days
  python scraper_caba.py --update --days 30              # Last 30 days
  python scraper_caba.py --test                          # Dry run test
        """,
    )

    mode_group = parser.add_mutually_exclusive_group(required=True)
    mode_group.add_argument("--full", action="store_true", help="Full import")
    mode_group.add_argument("--update", action="store_true", help="Incremental update")
    mode_group.add_argument("--test", action="store_true", help="Test endpoints without DB writes")

    parser.add_argument(
        "--source", choices=["ckan", "tsj"], default=None,
        help="Limit to a specific data source (default: both)",
    )
    parser.add_argument(
        "--year", type=int, default=None,
        help="Specific year for CKAN import (e.g. 2025)",
    )
    parser.add_argument(
        "--date-from", dest="date_from", default=None,
        help="Start date for TSJ search (DD/MM/YYYY)",
    )
    parser.add_argument(
        "--date-to", dest="date_to", default=None,
        help="End date for TSJ search (DD/MM/YYYY)",
    )
    parser.add_argument(
        "--days", type=int, default=int(os.environ.get("UPDATE_DAYS", "365")),
        help="Days to look back in update mode (default: 365 or UPDATE_DAYS env)",
    )
    parser.add_argument(
        "--verbose", "-v", action="store_true",
        help="Enable debug logging",
    )

    args = parser.parse_args()

    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    if args.test:
        run_test()
    elif args.full:
        run_full(
            source=args.source,
            year=args.year,
            date_from=args.date_from,
            date_to=args.date_to,
        )
    elif args.update:
        run_update(source=args.source, days=args.days)


# ---------------------------------------------------------------------------
# Test mode
# ---------------------------------------------------------------------------


def run_test():
    """Test endpoints and parsing without writing to DB."""
    log.info("=" * 60)
    log.info("RUNNING ENDPOINT TESTS")
    log.info("=" * 60)

    # Test 1: CKAN API
    log.info("\n--- Test 1: CKAN API ---")
    try:
        resp = request_with_retry(
            CKAN_API_URL, params={"id": CKAN_DATASET_ID}
        )
        data = resp.json()
        resources = data.get("result", {}).get("resources", [])
        csv_resources = [r for r in resources if r.get("format", "").upper() == "CSV"]
        log.info("CKAN API OK. Found %d CSV resources.", len(csv_resources))
    except Exception as exc:
        log.error("CKAN API FAILED: %s", exc)

    # Test 2: CKAN CSV download (2026 - smallest file)
    log.info("\n--- Test 2: CKAN CSV Download (2026) ---")
    try:
        content = download_ckan_csv(2026)
        reader = csv.DictReader(
            io.StringIO(content),
            delimiter=CKAN_SENTENCIAS_RESOURCES[2026]["delimiter"],
        )
        rows = list(reader)
        log.info("CSV downloaded OK. %d rows found.", len(rows))
        if rows:
            rec = parse_ckan_row(rows[0], 2026)
            log.info("Sample parsed record: %s", json.dumps(rec, indent=2, ensure_ascii=False, default=str))
    except Exception as exc:
        log.error("CKAN CSV download FAILED: %s", exc)

    # Test 3: TSJ ASP Search
    log.info("\n--- Test 3: TSJ ASP Search ---")
    try:
        html = tsj_search(
            date_from="01/01/2026", date_to="31/03/2026",
            page=1, page_size=20,
        )
        total = parse_total_results(html)
        results = parse_tsj_results(html)
        log.info("TSJ search OK. Total results: %d, parsed from page 1: %d", total, len(results))
        if results:
            log.info("Sample record:")
            for k, v in results[0].items():
                log.info("  %s: %s", k, v)
            db_rec = tsj_record_to_db(results[0])
            log.info("Sample DB record: %s", json.dumps(db_rec, indent=2, ensure_ascii=False, default=str))
    except Exception as exc:
        log.error("TSJ search FAILED: %s", exc)

    # Test 4: TSJ Clasificaciones
    log.info("\n--- Test 4: TSJ Clasificaciones ---")
    try:
        # Use a known clasif_id from search results
        if results and results[0].get("clasif_id"):
            clasif = fetch_clasificacion(results[0]["clasif_id"])
            if clasif:
                log.info("Clasificacion OK: %s", json.dumps(clasif, indent=2, ensure_ascii=False))
            else:
                log.warning("Clasificacion returned None")
        else:
            log.info("No clasif_id available to test")
    except Exception as exc:
        log.error("Clasificacion FAILED: %s", exc)

    # Test 5: DB Connection
    log.info("\n--- Test 5: Database Connection ---")
    try:
        conn = get_connection()
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM fallos WHERE fuente = 'tsj_caba'")
            count = cur.fetchone()[0]
            log.info("DB connection OK. Existing tsj_caba records: %d", count)
        conn.rollback()  # Don't write anything in test mode
    except Exception as exc:
        log.error("DB connection FAILED: %s", exc)

    log.info("\n" + "=" * 60)
    log.info("TESTS COMPLETE")
    log.info("=" * 60)


if __name__ == "__main__":
    main()
