import os
"""
Scraper: Poder Judicial de Mendoza - Servicio de Información Jurídica
Fuente: pj_mendoza
URL: https://wwwjuri.jus.mendoza.gov.ar/jurisprudencia/consultar/index.php
Periodo: 2015-2026

Architecture:
  The Mendoza system uses a PHP backend that constructs SQL queries server-side.
  Client sends form params to funciones/buscar.php via AJAX POST.

  Flow:
    1. POST to buscar.php with funcion=armarSql + search params -> returns SQL@@count
    2. POST to buscar.php with funcion=buscar + sql + pagination -> returns HTML results

  Tribunal codes (instancia):
    SC = Suprema Corte
    CC = Cámaras Civiles (CC1_1 through CC7_2)
    CR = Cámaras Penales (CR1_1 through CR1_3)
    CA = Apelación Criminal
    CF = Cámara Familia
    CM = Tribunales Penales Menores
    CT = Cámaras Laborales (CT1_1 through CT2_3)
    CO = Correccionales
    JC = Juzgados Civiles
    GC = Gestión Asociada
"""

import re
import sys
import time
import logging
from datetime import datetime, date
from urllib.parse import urljoin

import requests
import psycopg2
from psycopg2.extras import execute_values, Json
from bs4 import BeautifulSoup
from tqdm import tqdm

# ── Config ───────────────────────────────────────────────────────────
DB_CONFIG = dict(
    host=os.environ.get("DB_HOST", "siteai-db"),
    port=int(os.environ.get("DB_PORT", "5432")),
    dbname=os.environ.get("DB_NAME", "jurisprudencia"),
    user=os.environ.get("DB_USER", "postgres"),
    password=os.environ.get("DB_PASSWORD", ""),
)
FUENTE = "pj_mendoza"
BASE = "https://wwwjuri.jus.mendoza.gov.ar/jurisprudencia/consultar"
SEARCH_URL = f"{BASE}/funciones/buscar.php"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
    "X-Requested-With": "XMLHttpRequest",
    "Referer": f"{BASE}/index.php",
}

# Tribunal types to scrape
TRIBUNALES = [
    ("SC", "Suprema Corte de Justicia de Mendoza"),
    ("CC", "Cámaras Civiles"),
    ("CR", "Cámaras Penales"),
    ("CA", "Cámara de Apelación en lo Criminal"),
    ("CF", "Cámara de Apelación de Familia"),
    ("CM", "Tribunales Penales de Menores"),
    ("CT", "Cámaras Laborales"),
    ("CO", "Juzgados Correccionales"),
    ("JC", "Juzgados Civiles de Primera Instancia"),
    ("GC", "Tribunales de Gestión Asociada"),
]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("mendoza")

session = requests.Session()
session.headers.update(HEADERS)


# ── Helpers ──────────────────────────────────────────────────────────

def build_sql(instancia: str, fecha_desde: str = "", fecha_hasta: str = "",
              libre: str = "") -> tuple:
    """
    Call armarSql to get the server-generated SQL and total count.
    Returns (sql_string, total_count).
    """
    params = {
        "funcion": "armarSql",
        "t": instancia[:2] if instancia == "SC" else instancia[:2] + "I",
        "instancia": instancia + "%",
    }

    if instancia == "SC":
        params["instancia"] = "SC"
        params["t"] = "SC"

    if fecha_desde:
        params["cota"] = ">="
        params["fecha"] = fecha_desde
    if libre:
        params["libre"] = libre

    for attempt in range(3):
        try:
            resp = session.post(SEARCH_URL, data=params, timeout=60)
            resp.raise_for_status()
            break
        except Exception as e:
            log.warning(f"armarSql attempt {attempt+1} failed: {e}")
            time.sleep(5 * (attempt + 1))
    else:
        raise RuntimeError(f"armarSql failed after 3 attempts")

    text = resp.text.strip()
    if "@@" not in text:
        log.warning(f"Unexpected armarSql response: {text[:200]}")
        return "", 0

    parts = text.split("@@")
    sql = parts[0].strip()
    count = 0
    try:
        count = int(parts[1].strip())
    except (IndexError, ValueError):
        pass

    return sql, count


def search_page(sql: str, instancia: str, offset: int = 0, mostrar: int = 10) -> str:
    """
    Fetch a page of search results.
    Returns HTML string with result cards.
    """
    params = {
        "funcion": "buscar",
        "sql": sql,
        "next_p": str(offset) if offset > 0 else "",
        "mostrar": str(mostrar),
        "t": instancia[:2] if instancia == "SC" else instancia[:2] + "I",
        "encontrados": "999999",
    }

    for attempt in range(3):
        try:
            resp = session.post(SEARCH_URL, data=params, timeout=60)
            resp.raise_for_status()
            break
        except Exception as e:
            log.warning(f"Search attempt {attempt+1} failed: {e}")
            time.sleep(5 * (attempt + 1))
    else:
        return ""

    return resp.text


def parse_results(html: str) -> list:
    """
    Parse the HTML results from the search.
    Format: navigation@@cards_html@@info
    Each card contains structured data about a fallo.
    """
    parts = html.split("@@")
    if len(parts) < 2:
        return []

    cards_html = parts[1]
    soup = BeautifulSoup(cards_html, "lxml")
    results = []

    # Each result is in a <div class="ficha"> or similar container
    # The HTML structure uses various div elements with fallo data
    # Let's parse the raw text looking for pattern markers
    text = cards_html

    # Mendoza results come as HTML cards with fields like:
    # <div class="caratula">TEXT</div>
    # <span class="campo">Label:</span> Value
    # Or simpler: field labels followed by values

    # Try parsing divs with class "ficha"
    fichas = soup.find_all("div", class_=re.compile("ficha|resultado|item"))
    if fichas:
        for ficha in fichas:
            record = parse_ficha(ficha)
            if record:
                results.append(record)
    else:
        # Fallback: try to parse the entire HTML as one or more records
        # The Mendoza system returns cards separated by <hr> or similar
        record = parse_ficha(soup)
        if record:
            results.append(record)

    return results


def parse_ficha(element) -> dict:
    """Parse a single result card into structured data."""
    text = element.get_text("\n", strip=True)
    if len(text) < 20:
        return None

    record = {
        "caratula": "",
        "fecha": None,
        "tribunal": "",
        "magistrados": "",
        "materia": "",
        "ubicacion": "",
        "expediente": "",
        "texto": "",
    }

    lines = [l.strip() for l in text.split("\n") if l.strip()]

    for i, line in enumerate(lines):
        lower = line.lower()
        if "carátula" in lower or "caratula" in lower:
            val = line.split(":", 1)[-1].strip() if ":" in line else (lines[i+1] if i+1 < len(lines) else "")
            record["caratula"] = val
        elif "fecha" in lower and ":" in line:
            val = line.split(":", 1)[-1].strip()
            record["fecha"] = parse_date(val)
        elif "tribunal" in lower and ":" in line:
            record["tribunal"] = line.split(":", 1)[-1].strip()
        elif "preopinante" in lower or "magistrado" in lower or "juez" in lower:
            record["magistrados"] = line.split(":", 1)[-1].strip()
        elif "materia" in lower and ":" in line:
            record["materia"] = line.split(":", 1)[-1].strip()
        elif "ubicación" in lower or "ubicacion" in lower:
            record["ubicacion"] = line.split(":", 1)[-1].strip()
        elif "expediente" in lower and ":" in line:
            record["expediente"] = line.split(":", 1)[-1].strip()

    # If no structured parsing worked, use the full text
    if not record["caratula"] and lines:
        # First long line is usually the caratula
        for line in lines:
            if len(line) > 30 and ("c/" in line or "s/" in line):
                record["caratula"] = line
                break

    if not record["caratula"]:
        record["caratula"] = lines[0] if lines else ""

    record["texto"] = text

    return record if record["caratula"] else None


def parse_date(fecha_str: str):
    """Parse date from various formats."""
    if not fecha_str:
        return None
    fecha_str = fecha_str.strip()
    for fmt in ("%d/%m/%Y", "%d-%m-%Y"):
        try:
            return datetime.strptime(fecha_str, fmt).date()
        except ValueError:
            continue
    return None


def make_id_externo(instancia: str, caratula: str, fecha, ubicacion: str = "") -> str:
    """Generate a stable id_externo from the record data."""
    import hashlib
    key = f"{instancia}|{caratula}|{fecha}|{ubicacion}"
    return hashlib.md5(key.encode("utf-8")).hexdigest()[:16]


def parse_actor_demandado(caratula: str) -> tuple:
    """Try to extract actor and demandado from caratula."""
    m = re.match(r'^(.+?)\s+[cC]/\s+(.+?)(?:\s*[-sS]/.*|$)', caratula)
    if m:
        return m.group(1).strip()[:500], m.group(2).strip()[:500]
    return "", ""


# ── Alternative approach: direct page scraping ──────────────────────

def fetch_fallo_by_reference(instancia: str, fallo_ref: str, sumario_ref: str = "") -> dict:
    """
    Fetch a specific fallo using the buscaporFallo function.
    """
    params = {
        "funcion": "buscaporFallo",
        "instancia": instancia,
        "fallo": fallo_ref,
        "sumario": sumario_ref,
    }

    for attempt in range(3):
        try:
            resp = session.post(SEARCH_URL, data=params, timeout=60)
            resp.raise_for_status()
            break
        except Exception as e:
            log.warning(f"buscaporFallo attempt {attempt+1}: {e}")
            time.sleep(3 * (attempt + 1))
    else:
        return None

    results = parse_results(resp.text)
    return results[0] if results else None


# ── Database ─────────────────────────────────────────────────────────

def upsert_batch(conn, records: list, instancia_name: str = "") -> int:
    """Batch upsert records into fallos table."""
    if not records:
        return 0

    sql = """
        INSERT INTO fallos (
            fuente, id_externo, tribunal, jurisdiccion, provincia,
            materia, fecha, caratula, actor, demandado,
            magistrados, tipo_fallo, voces, sumario, texto_completo,
            url_original, metadata, created_at, updated_at
        ) VALUES %s
        ON CONFLICT (fuente, id_externo) DO UPDATE SET
            tribunal = COALESCE(NULLIF(EXCLUDED.tribunal, ''), fallos.tribunal),
            magistrados = COALESCE(NULLIF(EXCLUDED.magistrados, ''), fallos.magistrados),
            texto_completo = COALESCE(NULLIF(EXCLUDED.texto_completo, ''), fallos.texto_completo),
            sumario = COALESCE(NULLIF(EXCLUDED.sumario, ''), fallos.sumario),
            materia = COALESCE(NULLIF(EXCLUDED.materia, ''), fallos.materia),
            metadata = EXCLUDED.metadata,
            updated_at = NOW()
    """

    rows = []
    now = datetime.utcnow()
    for r in records:
        actor, demandado = parse_actor_demandado(r.get("caratula", ""))
        id_ext = make_id_externo(
            instancia_name,
            r.get("caratula", ""),
            r.get("fecha"),
            r.get("ubicacion", ""),
        )
        tribunal = r.get("tribunal", "") or instancia_name
        rows.append((
            FUENTE,
            id_ext,
            tribunal,
            "provincial",
            "Mendoza",
            r.get("materia", ""),
            r.get("fecha"),
            r.get("caratula", ""),
            actor,
            demandado,
            r.get("magistrados", ""),
            "sentencia",
            [],  # voces not easily available
            "",  # sumario in the text
            r.get("texto", ""),
            f"{BASE}/index.php",
            Json({
                "ubicacion": r.get("ubicacion", ""),
                "expediente": r.get("expediente", ""),
                "instancia": instancia_name,
            }),
            now,
            now,
        ))

    # Dedup by (fuente, id_externo) to avoid ON CONFLICT affecting same row twice in a batch
    _seen: dict = {}
    for _row in rows:
        _seen[(_row[0], _row[1])] = _row
    rows = list(_seen.values())

    with conn.cursor() as cur:
        execute_values(cur, sql, rows, page_size=50)
    conn.commit()
    return len(rows)


# ── Main ─────────────────────────────────────────────────────────────

def scrape_tribunal(conn, instancia: str, nombre: str, year_from: int = 2015, year_to: int = 2026):
    """Scrape all fallos for a given tribunal type and year range."""

    for year in range(year_from, year_to + 1):
        fecha_desde = f"01/01/{year}"

        log.info(f"[{nombre}] Querying year {year}...")
        try:
            sql_query, total = build_sql(instancia, fecha_desde=fecha_desde)
        except Exception as e:
            log.error(f"[{nombre}] armarSql failed for {year}: {e}")
            continue

        if total == 0 or not sql_query:
            log.info(f"[{nombre}] Year {year}: 0 results, skipping")
            continue

        log.info(f"[{nombre}] Year {year}: {total} results found")

        # Fetch pages
        page_size = 10
        all_records = []

        for offset in tqdm(range(0, min(total, 5000), page_size),
                           desc=f"  {nombre} {year}", unit="page"):
            try:
                html = search_page(sql_query, instancia, offset=offset, mostrar=page_size)
                records = parse_results(html)
                all_records.extend(records)
            except Exception as e:
                log.error(f"[{nombre}] Page error at offset {offset}: {e}")

            time.sleep(0.5)

        log.info(f"[{nombre}] Year {year}: parsed {len(all_records)} records")

        if all_records:
            n = upsert_batch(conn, all_records, instancia_name=nombre)
            log.info(f"[{nombre}] Year {year}: upserted {n} records")


def main():
    conn = psycopg2.connect(**DB_CONFIG)
    log.info("Connected to database")

    # Select which tribunales to scrape. Ignora --update/--full (siempre recorre
    # todos los tribunales — cada tribunal tiene su propia paginacion y se corta
    # cuando encuentra fallos ya insertados).
    tribunales = TRIBUNALES
    args = [a for a in sys.argv[1:] if a not in ("--update", "--full")]
    if args:
        # Filter by code prefix
        codes = [a.upper() for a in args]
        tribunales = [(c, n) for c, n in TRIBUNALES if c in codes]

    log.info(f"Will scrape {len(tribunales)} tribunal types")

    try:
        for instancia, nombre in tribunales:
            log.info(f"=== Starting {nombre} ({instancia}) ===")
            scrape_tribunal(conn, instancia, nombre)
            log.info(f"=== Completed {nombre} ===")
    except KeyboardInterrupt:
        log.info("Interrupted by user")
    finally:
        conn.close()
        log.info("Done.")


if __name__ == "__main__":
    main()
