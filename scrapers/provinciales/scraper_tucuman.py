import os
"""
Scraper: Poder Judicial de Tucumán - Jurisprudencia
Fuente: pj_tucuman
URL: https://juris.justucuman.gov.ar/
Periodo: 2015-2026
Estimación: 100,000+ records (118K+ just for "alimentos")

Architecture:
  GET form submission to busca_juris_resultado_tabs_new.php
  Returns HTML with panel-heading (tribunal) + panel-body (fallo details)

  Parameters:
    - descriptores: free text search
    - cantsuma: results per page (max ~50)
    - flagsubmit: "1"
    - opcsumario: "on" (search in sumario)
    - opctitulo: "on" (search in title)
    - opcfallo: "on" (search in full text)
    - tribunal: 0 (all) or specific tribunal code
    - fechad: start date DD/MM/YYYY
    - fechah: end date DD/MM/YYYY
    - sentencia: sentence reference
    - nexpte: case number
    - causa: cause reference
    - listareg: registry

  Individual fallo pages may be accessible via separate PHP.

  Strategy: iterate by date ranges (month by month) to avoid huge result sets,
  and parse the accordion-style results.
"""

import re
import sys
import time
import logging
import hashlib
from datetime import datetime, date, timedelta
from calendar import monthrange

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
FUENTE = "pj_tucuman"
BASE = "https://juris.justucuman.gov.ar"
SEARCH_URL = f"{BASE}/busca_juris_resultado_tabs_new.php"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "es-AR,es;q=0.9,en;q=0.8",
    "Referer": f"{BASE}/",
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("tucuman")

session = requests.Session()
session.headers.update(HEADERS)


# ── Search ───────────────────────────────────────────────────────────

def search(fecha_desde: str, fecha_hasta: str, cantsuma: int = 50,
           descriptores: str = "", tribunal: int = 0) -> tuple:
    """
    Search Tucuman jurisprudence.
    Returns (total_count, list_of_parsed_records).
    """
    # Build query string manually to avoid URL-encoding of slashes in dates
    # Also: sending tribunal=0 breaks the search (returns 0), so omit it
    qs_parts = [
        f"descriptores={descriptores}",
        f"cantsuma={cantsuma}",
        "flagsubmit=1",
        "opcsumario=on",
    ]
    if tribunal and tribunal > 0:
        qs_parts.append(f"tribunal={tribunal}")
    if fecha_desde:
        qs_parts.append(f"fechad={fecha_desde}")
    if fecha_hasta:
        qs_parts.append(f"fechah={fecha_hasta}")

    url = SEARCH_URL + "?" + "&".join(qs_parts)

    for attempt in range(3):
        try:
            resp = session.get(url, timeout=120)
            resp.raise_for_status()
            break
        except Exception as e:
            log.warning(f"Search attempt {attempt+1} failed: {e}")
            time.sleep(5 * (attempt + 1))
    else:
        raise RuntimeError(f"Search failed after 3 attempts")

    return parse_search_results(resp.text)


def parse_search_results(html: str) -> tuple:
    """
    Parse the Tucuman search results page.
    Returns (total_count, list_of_record_dicts).
    """
    soup = BeautifulSoup(html, "lxml")
    total = 0

    # Find total count
    total_match = re.search(r'Registros encontrados:\s*(\d+)', html)
    if total_match:
        total = int(total_match.group(1))

    records = []

    # Results are in panels: panel-heading has tribunal + metadata, panel-body has sumario
    # Heading structure:
    #   <h3 class="panel-title">
    #     <input ... Value="0007299901">
    #     <strong>1) </strong>
    #     <strong>TRIBUNAL NAME</strong>
    #   </h3>
    #   followed by caratula text, "Nro. Expte:", "Nro. Sent:", "Fecha Sentencia:"
    # Body: sumario text in <strong> inside <p>

    panels = soup.find_all("div", class_="panel")

    for panel in panels:
        heading = panel.find("div", class_="panel-heading")
        body = panel.find("div", class_="panel-body")

        if not heading:
            continue

        # Parse the heading which contains ALL the metadata
        record = parse_panel_heading(heading)
        if not record:
            continue

        # Parse body for sumario
        if body:
            body_text = body.get_text("\n", strip=True)
            if "no generó resultados" in body_text.lower():
                continue
            # The body sumario is in a <strong> or <p> tag
            strong = body.find("strong")
            if strong:
                record["sumario"] = strong.get_text(strip=True)[:5000]
            elif body_text:
                record["sumario"] = body_text[:5000]

            # Full text from body
            record["texto_completo"] = body_text[:50000] if body_text else ""

        if record.get("caratula") or record.get("sumario"):
            records.append(record)

    return total, records


def parse_panel_heading(heading) -> dict:
    """
    Parse the panel heading which contains tribunal, caratula, expediente, etc.
    The heading text is a concatenation like:
      1)CAMARA DE FERIA...PEREZ LUCAS SEBASTIAN Vs. FUENTES CARLOS... S/ DAÑOS...
      Nro. Expte: 2694/00 Nro. Sent: 0  Fecha Sentencia: 02/01/2025
    """
    record = {
        "tribunal": "",
        "caratula": "",
        "fecha": None,
        "fecha_str": "",
        "sentencia": "",
        "expediente": "",
        "magistrados": "",
        "sumario": "",
        "texto_completo": "",
        "materia": "",
        "voces": [],
        "fallo_value": "",
    }

    h3 = heading.find("h3", class_="panel-title")
    if not h3:
        return None

    # Get the fallo value from the checkbox input
    checkbox = h3.find("input", attrs={"name": "MyGroup"})
    if checkbox:
        record["fallo_value"] = checkbox.get("value", "")

    # Get all strong tags - first is number, second is tribunal
    strongs = h3.find_all("strong")
    if len(strongs) >= 2:
        record["tribunal"] = strongs[1].get_text(strip=True)
    elif len(strongs) == 1:
        text = strongs[0].get_text(strip=True)
        # Remove leading number
        text = re.sub(r'^\d+\)\s*', '', text)
        record["tribunal"] = text

    if not record["tribunal"] or "búsqueda" in record["tribunal"].lower():
        return None

    # Get full heading text for extracting the rest
    full_text = heading.get_text(" ", strip=True)

    # Extract caratula: text between tribunal name and "Nro. Expte"
    # Pattern: TRIBUNAL_NAME then CARATULA then "Nro. Expte:"
    tribunal_end = full_text.find(record["tribunal"])
    if tribunal_end >= 0:
        after_tribunal = full_text[tribunal_end + len(record["tribunal"]):]
    else:
        after_tribunal = full_text

    # Find expediente, sentencia, fecha in the heading
    exp_match = re.search(r'Nro\.\s*Expte\.?:?\s*(\S+)', after_tribunal, re.I)
    if exp_match:
        record["expediente"] = exp_match.group(1).strip()
        # Caratula is everything before "Nro. Expte"
        idx = after_tribunal.find("Nro. Expte")
        if idx > 0:
            record["caratula"] = after_tribunal[:idx].strip()[:500]

    sent_match = re.search(r'Nro\.\s*Sent\.?:?\s*(\S+)', after_tribunal, re.I)
    if sent_match:
        record["sentencia"] = sent_match.group(1).strip()

    fecha_match = re.search(r'Fecha\s*Sent(?:encia)?\.?:?\s*(\d{1,2}/\d{1,2}/\d{4})', after_tribunal, re.I)
    if fecha_match:
        record["fecha_str"] = fecha_match.group(1)
        record["fecha"] = parse_date(record["fecha_str"])

    # If no caratula extracted yet, try to find "Vs." or "c/" pattern
    if not record["caratula"]:
        vs_match = re.search(r'([A-ZÁÉÍÓÚÑ][A-ZÁÉÍÓÚÑ\s,]+(?:Vs\.|c/|C/).+?)(?:Nro\.|$)', after_tribunal)
        if vs_match:
            record["caratula"] = vs_match.group(1).strip()[:500]

    # If still no caratula, use what's between number and Nro
    if not record["caratula"]:
        # Remove leading "N) " pattern
        cleaned = re.sub(r'^\d+\)\s*', '', after_tribunal).strip()
        if "Nro." in cleaned:
            record["caratula"] = cleaned[:cleaned.find("Nro.")].strip()[:500]
        elif len(cleaned) > 20:
            record["caratula"] = cleaned[:500]

    return record


def parse_date(fecha_str: str):
    """Parse DD/MM/YYYY date."""
    if not fecha_str:
        return None
    try:
        return datetime.strptime(fecha_str.strip(), "%d/%m/%Y").date()
    except ValueError:
        return None


def make_id_externo(tribunal: str, caratula: str, fecha, sentencia: str = "") -> str:
    """Generate stable id_externo."""
    key = f"{tribunal}|{caratula}|{fecha}|{sentencia}"
    return hashlib.md5(key.encode("utf-8")).hexdigest()[:16]


def parse_actor_demandado(caratula: str) -> tuple:
    m = re.match(r'^(.+?)\s+[cC]/\s+(.+?)(?:\s*[-sS]/.*|$)', caratula)
    if m:
        return m.group(1).strip()[:500], m.group(2).strip()[:500]
    return "", ""


# ── Database ─────────────────────────────────────────────────────────

def upsert_batch(conn, records: list) -> int:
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
            r.get("tribunal", ""),
            r.get("caratula", ""),
            r.get("fecha"),
            r.get("sentencia", ""),
        )
        rows.append((
            FUENTE,
            id_ext,
            r.get("tribunal", ""),
            "provincial",
            "Tucumán",
            r.get("materia", ""),
            r.get("fecha"),
            r.get("caratula", ""),
            actor,
            demandado,
            r.get("magistrados", ""),
            "sentencia",
            r.get("voces", []),
            r.get("sumario", ""),
            r.get("texto_completo", ""),
            f"{BASE}/",
            Json({
                "sentencia": r.get("sentencia", ""),
                "expediente": r.get("expediente", ""),
                "fecha_str": r.get("fecha_str", ""),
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

def generate_month_ranges(year_from: int, year_to: int):
    """Generate (fecha_desde, fecha_hasta) pairs for each month."""
    ranges = []
    for year in range(year_from, year_to + 1):
        for month in range(1, 13):
            if year == 2026 and month > 3:
                break
            _, last_day = monthrange(year, month)
            desde = f"01/{month:02d}/{year}"
            hasta = f"{last_day:02d}/{month:02d}/{year}"
            ranges.append((desde, hasta, year, month))
    return ranges


def scrape_month(conn, fecha_desde: str, fecha_hasta: str, year: int, month: int):
    """Scrape all fallos for a given month."""
    try:
        total, records = search(fecha_desde, fecha_hasta, cantsuma=50)
    except Exception as e:
        log.error(f"{year}-{month:02d}: Search failed: {e}")
        return 0

    if total == 0:
        return 0

    log.info(f"{year}-{month:02d}: {total} total records, got {len(records)} on first page")

    # The Tucuman system returns up to cantsuma results per page
    # For months with many results, we may need to subdivide further
    if total > 50 and len(records) < total:
        log.warning(f"{year}-{month:02d}: Only got {len(records)}/{total} records "
                     "(pagination not available via GET params)")
        # Try to get more by splitting the month into smaller ranges
        if total > 100:
            mid_day = 15
            r1_hasta = f"{mid_day}/{month:02d}/{year}"
            r2_desde = f"{mid_day+1}/{month:02d}/{year}"
            try:
                _, records1 = search(fecha_desde, r1_hasta, cantsuma=50)
                _, records2 = search(r2_desde, fecha_hasta, cantsuma=50)
                records = records1 + records2
                log.info(f"{year}-{month:02d}: Split fetch got {len(records)} records")
            except Exception as e:
                log.warning(f"{year}-{month:02d}: Split search failed: {e}")

    if not records:
        return 0

    inserted = upsert_batch(conn, records)
    return inserted


def main():
    conn = psycopg2.connect(**DB_CONFIG)
    log.info("Connected to database")

    # Aceptar flags estandar del sistema --update/--full ademas de year_from year_to
    args = [a for a in sys.argv[1:] if a not in ("--update", "--full")]
    is_update = "--update" in sys.argv
    current_year = datetime.now().year
    if is_update:
        # Modo update: solo ultimo ano (o UPDATE_YEARS env)
        years_back = int(os.environ.get("UPDATE_YEARS", "1"))
        year_from = current_year - years_back + 1
        year_to = current_year
    elif args:
        year_from = int(args[0])
        year_to = int(args[1]) if len(args) > 1 else current_year
    else:
        year_from = 2015
        year_to = current_year

    month_ranges = generate_month_ranges(year_from, year_to)
    log.info(f"Will scrape {len(month_ranges)} months from {year_from} to {year_to}")

    total_inserted = 0
    try:
        for desde, hasta, year, month in tqdm(month_ranges, desc="Months", unit="month"):
            n = scrape_month(conn, desde, hasta, year, month)
            total_inserted += n
            if n > 0:
                log.info(f"{year}-{month:02d}: inserted {n} records")
            time.sleep(1.0)  # be polite between months
    except KeyboardInterrupt:
        log.info("Interrupted by user")
    finally:
        conn.close()
        log.info(f"Done. Total inserted: {total_inserted}")


if __name__ == "__main__":
    main()
