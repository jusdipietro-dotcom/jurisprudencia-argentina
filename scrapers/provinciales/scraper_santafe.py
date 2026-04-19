import os
"""
Scraper: Corte Suprema de Justicia de Santa Fe
Fuente: bdj_santafe
URL: https://bdj.justiciasantafe.gov.ar/
Periodo: 2015-2026
Estimación: ~7,000-10,000 fallos (Corte Suprema)

Endpoints:
  - Search AJAX: POST /modulos/busqueda/ajax/funciones_ajax.php
  - Detail page: GET /index.php?pg=bus&m=busqueda&c=busqueda&a=get&id={id}
  - Pagination: param 'inicio' (offset by 30)
"""

import re
import sys
import time
import logging
import hashlib
from datetime import datetime, date

import requests
import psycopg2
from psycopg2.extras import execute_values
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
FUENTE = "bdj_santafe"
BASE = "https://bdj.justiciasantafe.gov.ar"
AJAX_URL = f"{BASE}/modulos/busqueda/ajax/funciones_ajax.php"
DETAIL_URL = f"{BASE}/index.php?pg=bus&m=busqueda&c=busqueda&a=get&id={{id}}"
PAGE_SIZE = 30  # server returns 30 per page

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "X-Requested-With": "XMLHttpRequest",
    "Referer": f"{BASE}/index.php",
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("santafe")

session = requests.Session()
session.headers.update(HEADERS)


# ── Helpers ──────────────────────────────────────────────────────────

def search_fallos(fecha_desde: str, fecha_hasta: str, inicio: int = 0) -> tuple:
    """
    Search fallos via AJAX endpoint.
    Returns (total_count, list_of_ids_with_snippets).
    Each snippet is (id, caratula_snippet, fecha_str, cita).
    """
    data = {
        "x": "default",
        "ax": "fun_resultado_buscador",
        "m": "busqueda",
        "mo": "busquedaModel",
        "a": "buscador_fallos",
        "inicio": str(inicio),
        "session": "fallos",
        "fecha_desde": fecha_desde,
        "fecha_hasta": fecha_hasta,
    }

    for attempt in range(3):
        try:
            resp = session.post(AJAX_URL, data=data, timeout=60)
            resp.raise_for_status()
            break
        except Exception as e:
            log.warning(f"Search attempt {attempt+1} failed: {e}")
            time.sleep(5 * (attempt + 1))
    else:
        raise RuntimeError(f"Search failed after 3 attempts: {fecha_desde}-{fecha_hasta} offset={inicio}")

    html = resp.text
    total = 0
    m = re.search(r'"(\d+)"\s*resultados', html)
    if m:
        total = int(m.group(1))

    items = []
    # Parse each fallo link
    soup = BeautifulSoup(html, "lxml")
    for link in soup.find_all("a", href=True):
        href = link.get("href", "")
        id_match = re.search(r'id=(\d+)', href)
        if id_match:
            fallo_id = id_match.group(1)
            text = link.get_text(strip=True)
            # Parse: CARATULA /// TRIBUNAL, localidad, localidad; FECHA; FUENTE; CITA
            items.append((fallo_id, text))

    return total, items


def parse_snippet(text: str) -> dict:
    """Parse the search result snippet text into structured fields."""
    result = {"caratula": "", "tribunal": "", "fecha_str": "", "cita": ""}

    # Pattern: CARATULA /// TRIBUNAL, loc, loc; FECHA; FUENTE; CITA
    parts = text.split("///")
    if len(parts) >= 2:
        result["caratula"] = parts[0].strip()
        rest = parts[1].strip()
        # Split by semicolons
        subparts = [s.strip() for s in rest.split(";")]
        if len(subparts) >= 1:
            result["tribunal"] = subparts[0].strip()
        if len(subparts) >= 2:
            result["fecha_str"] = subparts[1].strip()
        if len(subparts) >= 4:
            result["cita"] = subparts[3].strip()
    else:
        result["caratula"] = text

    return result


def parse_date(fecha_str: str):
    """Parse date from DD/MM/YYYY or DD-mes-YYYY format."""
    # Try DD-mes-YYYY (e.g. "23-dic-2024")
    meses = {
        "ene": 1, "feb": 2, "mar": 3, "abr": 4, "may": 5, "jun": 6,
        "jul": 7, "ago": 8, "sep": 9, "oct": 10, "nov": 11, "dic": 12,
    }
    m = re.match(r'(\d{1,2})-(\w{3})-(\d{4})', fecha_str)
    if m:
        day, mon, year = int(m.group(1)), meses.get(m.group(2).lower()), int(m.group(3))
        if mon:
            return date(year, mon, day)

    # Try DD/MM/YYYY
    for fmt in ("%d/%m/%Y", "%d-%m-%Y"):
        try:
            return datetime.strptime(fecha_str, fmt).date()
        except ValueError:
            continue
    return None


def fetch_detail(fallo_id: str) -> dict:
    """Fetch a single fallo detail page and parse it."""
    url = DETAIL_URL.format(id=fallo_id)
    for attempt in range(3):
        try:
            resp = session.get(url, timeout=60)
            resp.raise_for_status()
            break
        except Exception as e:
            log.warning(f"Detail {fallo_id} attempt {attempt+1} failed: {e}")
            time.sleep(3 * (attempt + 1))
    else:
        log.error(f"Could not fetch detail for fallo {fallo_id}")
        return None

    soup = BeautifulSoup(resp.text, "lxml")
    detail = {
        "id_externo": fallo_id,
        "caratula": "",
        "fecha": None,
        "tribunal": "",
        "magistrados": "",
        "n_expediente": "",
        "n_cuij": "",
        "n_saij": "",
        "cita": "",
        "tomo_anio": "",
        "resolucion": "",
        "texto_completo": "",
        "sumario": "",
        "voces": [],
        "materia": "",
    }

    # Parse structured fields from <ul class="detalle_fallo">
    for li in soup.select("ul.detalle_fallo li"):
        text = li.get_text(strip=True)
        if text.startswith("Carátula:"):
            detail["caratula"] = text.replace("Carátula:", "").strip()
        elif text.startswith("Fecha:"):
            fecha_str = text.replace("Fecha:", "").strip()
            detail["fecha"] = parse_date(fecha_str)
        elif text.startswith("Tribunal:"):
            detail["tribunal"] = text.replace("Tribunal:", "").strip()
        elif text.startswith("Jueces:"):
            detail["magistrados"] = text.replace("Jueces:", "").strip().rstrip("-").strip()
        elif "expediente" in text.lower():
            detail["n_expediente"] = text.split(":", 1)[-1].strip()
        elif text.startswith("Cita:"):
            detail["cita"] = text.replace("Cita:", "").strip()
        elif "SAIJ" in text:
            detail["n_saij"] = text.split(":", 1)[-1].strip()
        elif "CUIJ" in text:
            detail["n_cuij"] = text.split(":", 1)[-1].strip()
        elif "Tomo" in text:
            detail["tomo_anio"] = text.split(":", 1)[-1].strip()
        elif "Resolución" in text or "Resoluci" in text:
            detail["resolucion"] = text.split(":", 1)[-1].strip()

    # Full text
    texto_div = soup.find("div", id="texto_fallo")
    if texto_div:
        # Remove the <h3> header
        for h3 in texto_div.find_all("h3"):
            h3.decompose()
        detail["texto_completo"] = texto_div.get_text("\n", strip=True)

    # Sumarios
    sumario_parts = []
    for h4 in soup.find_all("h4"):
        if "Sumario" in h4.get_text():
            # Collect text until next h4 or end
            for sib in h4.find_next_siblings():
                if sib.name == "h4":
                    break
                txt = sib.get_text(" ", strip=True)
                if txt:
                    sumario_parts.append(txt)

    if sumario_parts:
        detail["sumario"] = "\n".join(sumario_parts)

    # Extract materia from sumario section (bold text before first h6)
    materia_spans = soup.find_all("span", class_="negrita")
    for sp in materia_spans:
        t = sp.get_text(strip=True)
        if t and len(t) < 200 and any(w in t.upper() for w in ["CIVIL", "PENAL", "LABORAL", "ADMINISTRATIVO", "CONSTITUCIONAL", "COMERCIAL", "PROCESAL"]):
            detail["materia"] = t
            break

    # Extract voces from Tesauro spans
    for h6 in soup.find_all("h6"):
        h6_text = h6.get_text(strip=True)
        if "Tesauro" in h6_text:
            # Get the second span (after "Tesauro >")
            spans = h6.find_all("span")
            if len(spans) >= 2:
                voz = spans[-1].get_text(strip=True)
                if voz and voz not in detail["voces"]:
                    detail["voces"].append(voz)

    return detail


def parse_actor_demandado(caratula: str) -> tuple:
    """Try to extract actor and demandado from caratula."""
    # Pattern: ACTOR c/ DEMANDADO -TIPO-
    m = re.match(r'^(.+?)\s+[cC]/\s+(.+?)(?:\s*-.*|$)', caratula)
    if m:
        return m.group(1).strip(), m.group(2).strip()
    return "", ""


# ── Database ─────────────────────────────────────────────────────────

def upsert_batch(conn, records: list):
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
            tribunal = EXCLUDED.tribunal,
            magistrados = EXCLUDED.magistrados,
            texto_completo = EXCLUDED.texto_completo,
            sumario = EXCLUDED.sumario,
            voces = EXCLUDED.voces,
            materia = EXCLUDED.materia,
            metadata = EXCLUDED.metadata,
            updated_at = NOW()
    """

    rows = []
    now = datetime.utcnow()
    for r in records:
        actor, demandado = parse_actor_demandado(r.get("caratula", ""))
        rows.append((
            FUENTE,
            str(r["id_externo"]),
            r.get("tribunal", "Corte Suprema de Justicia de Santa Fe"),
            "provincial",
            "Santa Fe",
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
            DETAIL_URL.format(id=r["id_externo"]),
            psycopg2.extras.Json({
                "cita": r.get("cita", ""),
                "n_saij": r.get("n_saij", ""),
                "n_cuij": r.get("n_cuij", ""),
                "n_expediente": r.get("n_expediente", ""),
                "tomo_anio": r.get("tomo_anio", ""),
                "resolucion": r.get("resolucion", ""),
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

def scrape_year(conn, year: int):
    """Scrape all fallos for a given year."""
    fecha_desde = f"01/01/{year}"
    fecha_hasta = f"31/12/{year}"

    log.info(f"Searching fallos for year {year}...")
    total, first_items = search_fallos(fecha_desde, fecha_hasta, inicio=0)
    log.info(f"Year {year}: {total} fallos found")

    if total == 0:
        return

    # Collect all IDs across pages
    all_ids = []
    for _, text in first_items:
        all_ids.append(text)

    # Need to collect IDs for all fallo_ids from the search listing
    # First, gather just the IDs from the first page
    first_ids = [(fid, txt) for fid, txt in first_items]

    # Paginate
    all_fallo_ids = [fid for fid, _ in first_items]
    if total > PAGE_SIZE:
        for offset in tqdm(range(PAGE_SIZE, total, PAGE_SIZE), desc=f"  Listing {year}", unit="page"):
            try:
                _, items = search_fallos(fecha_desde, fecha_hasta, inicio=offset)
                all_fallo_ids.extend([fid for fid, _ in items])
                time.sleep(0.5)  # be polite
            except Exception as e:
                log.error(f"Pagination error at offset {offset}: {e}")
                continue

    log.info(f"Year {year}: collected {len(all_fallo_ids)} unique IDs")

    # Check which IDs already exist in DB
    with conn.cursor() as cur:
        cur.execute(
            "SELECT id_externo FROM fallos WHERE fuente = %s AND id_externo = ANY(%s)",
            (FUENTE, all_fallo_ids),
        )
        existing = {r[0] for r in cur.fetchall()}

    new_ids = [fid for fid in all_fallo_ids if fid not in existing]
    log.info(f"Year {year}: {len(new_ids)} new fallos to fetch (skipping {len(existing)} existing)")

    # Fetch details and upsert in batches
    batch = []
    BATCH_SIZE = 20
    inserted = 0

    for fallo_id in tqdm(new_ids, desc=f"  Fetching {year}", unit="fallo"):
        try:
            detail = fetch_detail(fallo_id)
            if detail and detail.get("caratula"):
                batch.append(detail)
        except Exception as e:
            log.error(f"Error fetching {fallo_id}: {e}")

        if len(batch) >= BATCH_SIZE:
            n = upsert_batch(conn, batch)
            inserted += n
            batch = []

        time.sleep(0.3)  # rate limit

    if batch:
        n = upsert_batch(conn, batch)
        inserted += n

    log.info(f"Year {year}: inserted/updated {inserted} fallos")


def main():
    # Aceptar --update/--full ademas de years explicitos
    args = [a for a in sys.argv[1:] if a not in ("--update", "--full")]
    is_update = "--update" in sys.argv
    current_year = datetime.now().year
    if is_update:
        years_back = int(os.environ.get("UPDATE_YEARS", "1"))
        years = list(range(current_year - years_back + 1, current_year + 1))
    elif args:
        years = [int(y) for y in args]
    else:
        years = list(range(2015, current_year + 1))

    conn = psycopg2.connect(**DB_CONFIG)
    log.info(f"Connected to database. Will scrape years: {years}")

    try:
        for year in years:
            scrape_year(conn, year)
            log.info(f"--- Completed year {year} ---")
    except KeyboardInterrupt:
        log.info("Interrupted by user")
    finally:
        conn.close()
        log.info("Done.")


if __name__ == "__main__":
    main()
