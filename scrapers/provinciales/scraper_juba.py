import os
"""
Scraper: JUBA - Suprema Corte de Buenos Aires (SCBA)
Fuente: juba
URL: https://juba.scba.gov.ar/
Periodo: 2024-2026 (extending existing data that goes to 2024-04)

Strategy:
  JUBA uses ASP.NET WebForms with ViewState - hard to search programmatically.
  However, individual fallos are accessible via sequential numeric IDs:
    https://juba.scba.gov.ar/VerTextoCompleto.aspx?idFallo={id}

  The existing DB has JUBA records with id_externo as sequential numbers (1..N).
  We start from the max existing id and scan forward for new records.

  Also scrape the search listing pages by fetching organisms and using
  the postback mechanism.
"""

import re
import sys
import time
import logging
from datetime import datetime, date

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
FUENTE = "juba"
BASE = "https://juba.scba.gov.ar"
DETAIL_URL = f"{BASE}/VerTextoCompleto.aspx?idFallo={{id}}"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "es-AR,es;q=0.9,en;q=0.8",
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("juba")

session = requests.Session()
session.headers.update(HEADERS)


# ── Helpers ──────────────────────────────────────────────────────────

def parse_date(fecha_str: str):
    """Parse date from DD/MM/YYYY or other common formats."""
    if not fecha_str:
        return None
    fecha_str = fecha_str.strip()
    for fmt in ("%d/%m/%Y", "%d-%m-%Y", "%d.%m.%Y"):
        try:
            return datetime.strptime(fecha_str, fmt).date()
        except ValueError:
            continue
    # Try parsing "15 de marzo de 2024"
    meses = {
        "enero": 1, "febrero": 2, "marzo": 3, "abril": 4, "mayo": 5,
        "junio": 6, "julio": 7, "agosto": 8, "septiembre": 9, "setiembre": 9,
        "octubre": 10, "noviembre": 11, "diciembre": 12,
    }
    m = re.search(r'(\d{1,2})\s+de\s+(\w+)\s+de\s+(\d{4})', fecha_str.lower())
    if m:
        day = int(m.group(1))
        mon = meses.get(m.group(2))
        year = int(m.group(3))
        if mon:
            return date(year, mon, day)
    return None


def fetch_fallo(fallo_id: int) -> dict | None:
    """
    Fetch a single JUBA fallo by ID.
    Returns parsed dict or None if page is empty/error/not found.

    JUBA uses ASP.NET WebForms. The detail page has labeled spans:
      #lblMateria, #lblTipoDeFallo, #lblTribunalEmisor, #lblCausa,
      #lblFecha, #lblCaratulaPublica, #lblmagistradosVotantes,
      #lblTribunalOrigen, #lblAlcance, etc.
    The full text is in <div id="cphMainContent_PanelDatosFallo"> after the table.
    """
    url = DETAIL_URL.format(id=fallo_id)
    for attempt in range(3):
        try:
            resp = session.get(url, timeout=60)
            if resp.status_code == 404:
                return None
            resp.raise_for_status()
            break
        except requests.exceptions.HTTPError:
            if resp.status_code == 404:
                return None
            log.warning(f"Fallo {fallo_id} attempt {attempt+1}: HTTP {resp.status_code}")
            time.sleep(3 * (attempt + 1))
        except Exception as e:
            log.warning(f"Fallo {fallo_id} attempt {attempt+1}: {e}")
            time.sleep(3 * (attempt + 1))
    else:
        return None

    html = resp.text
    if "Fuera De Servicio" in html or "FueraDeServicio" in html:
        return None

    soup = BeautifulSoup(html, "lxml")

    # Check for the main data panel
    data_panel = soup.find("div", id="cphMainContent_PanelDatosFallo")
    if not data_panel:
        # Try text length as fallback
        body_text = soup.get_text(strip=True)
        if len(body_text) < 300:
            return None

    detail = {
        "id_externo": str(fallo_id),
        "caratula": "",
        "causa": "",
        "fecha": None,
        "tribunal": "",
        "tribunal_origen": "",
        "magistrados": "",
        "tipo_fallo": "",
        "materia": "",
        "voces": [],
        "sumario": "",
        "texto_completo": "",
        "url_original": url,
    }

    # ── Parse ASP.NET labeled spans ──
    def get_label(label_id: str) -> str:
        el = soup.find("span", id=label_id)
        if el:
            return el.get_text(strip=True)
        # Try partial match (ASP.NET may add prefix)
        el = soup.find("span", id=re.compile(label_id, re.I))
        return el.get_text(strip=True) if el else ""

    detail["materia"] = get_label("lblMateria")
    detail["tipo_fallo"] = get_label("lblTipoDeFallo")
    detail["tribunal"] = get_label("lblTribunalEmisor")
    detail["causa"] = get_label("lblCausa")
    detail["caratula"] = get_label("lblCaratulaPublica")
    detail["magistrados"] = get_label("lblmagistradosVotantes")
    detail["tribunal_origen"] = get_label("lblTribunalOrigen")

    # Parse date
    fecha_str = get_label("lblFecha")
    if fecha_str:
        detail["fecha"] = parse_date(fecha_str)

    # ── Full text ──
    # The text appears after the data table, as direct HTML in the panel
    if data_panel:
        # Get all text after the last </table> or after the structured data
        tables = data_panel.find_all("table")
        if tables:
            last_table = tables[-1]
            # Everything after the last table is the fallo text
            text_parts = []
            for sibling in last_table.find_next_siblings():
                t = sibling.get_text("\n", strip=True)
                if t:
                    text_parts.append(t)
            # Also check for text nodes directly in the panel
            if not text_parts:
                full = data_panel.get_text("\n", strip=True)
                # Remove the structured header part
                idx = full.find("Funcionario Firmante")
                if idx == -1:
                    idx = full.find("Suscripto")
                text_parts = [full]

            detail["texto_completo"] = "\n".join(text_parts)[:100000]
        else:
            detail["texto_completo"] = data_panel.get_text("\n", strip=True)[:100000]
    else:
        # Fallback
        body = soup.find("body")
        if body:
            detail["texto_completo"] = body.get_text("\n", strip=True)[:50000]

    # ── Sumarios ──
    # Look for sumario sections (often in separate panels or after main text)
    sumario_parts = []
    for el in soup.find_all(["div", "td", "p"]):
        el_text = el.get_text(strip=True)
        if "SUMARIO" in el_text[:20].upper() or "Doctrina" in el_text[:20]:
            sumario_parts.append(el_text)
    if sumario_parts:
        detail["sumario"] = "\n".join(sumario_parts)[:10000]

    # ── Voces ──
    if detail["materia"]:
        detail["voces"] = [detail["materia"]]

    # Only return if we got meaningful data
    if not detail["caratula"] and not detail["texto_completo"]:
        return None

    return detail


def parse_actor_demandado(caratula: str) -> tuple:
    """Try to extract actor and demandado from caratula."""
    m = re.match(r'^(.+?)\s+[cC]/\s+(.+?)(?:\s*[-sS]/.*|$)', caratula)
    if m:
        return m.group(1).strip()[:500], m.group(2).strip()[:500]
    return "", ""


# ── Database ─────────────────────────────────────────────────────────

def get_max_id(conn) -> int:
    """Get the maximum numeric id_externo from existing JUBA records."""
    with conn.cursor() as cur:
        cur.execute("""
            SELECT MAX(CAST(id_externo AS INTEGER))
            FROM fallos
            WHERE fuente = %s AND id_externo ~ '^[0-9]+$'
        """, (FUENTE,))
        result = cur.fetchone()[0]
        return result or 0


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
            voces = CASE WHEN EXCLUDED.voces != '{}' THEN EXCLUDED.voces ELSE fallos.voces END,
            materia = COALESCE(NULLIF(EXCLUDED.materia, ''), fallos.materia),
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
            r.get("tribunal", ""),
            "provincial",
            "Buenos Aires",
            r.get("materia", ""),
            r.get("fecha"),
            r.get("caratula", ""),
            actor,
            demandado,
            r.get("magistrados", ""),
            r.get("tipo_fallo", "sentencia"),
            r.get("voces", []),
            r.get("sumario", ""),
            r.get("texto_completo", ""),
            r.get("url_original", ""),
            Json({"causa": r.get("causa", "")}),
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

def scan_forward(conn, start_id: int, max_empty: int = 200):
    """
    Scan forward from start_id, fetching each fallo.
    Stops after max_empty consecutive empty/missing pages.
    """
    log.info(f"Starting forward scan from ID {start_id}, max_empty={max_empty}")
    current_id = start_id
    consecutive_empty = 0
    batch = []
    total_found = 0
    total_empty = 0
    BATCH_SIZE = 20

    pbar = tqdm(desc="Scanning JUBA IDs", unit="id")

    while consecutive_empty < max_empty:
        current_id += 1
        pbar.update(1)
        pbar.set_postfix(id=current_id, found=total_found, empty=consecutive_empty)

        try:
            detail = fetch_fallo(current_id)
        except Exception as e:
            log.error(f"Error fetching {current_id}: {e}")
            consecutive_empty += 1
            time.sleep(1)
            continue

        if detail is None:
            consecutive_empty += 1
            total_empty += 1
        else:
            consecutive_empty = 0
            total_found += 1
            batch.append(detail)

            if len(batch) >= BATCH_SIZE:
                n = upsert_batch(conn, batch)
                log.info(f"Upserted {n} records (latest ID: {current_id})")
                batch = []

        time.sleep(0.2)  # rate limit

    pbar.close()

    # Final batch
    if batch:
        n = upsert_batch(conn, batch)
        log.info(f"Final upsert: {n} records")

    log.info(f"Scan complete. Found {total_found} new fallos, {total_empty} empty IDs")
    return total_found


def main():
    conn = psycopg2.connect(**DB_CONFIG)

    max_id = get_max_id(conn)
    log.info(f"Current max JUBA id_externo: {max_id}")

    # Allow overriding start ID
    start_id = max_id
    max_empty = 200  # stop after 200 consecutive empty pages

    if len(sys.argv) > 1:
        start_id = int(sys.argv[1])
    if len(sys.argv) > 2:
        max_empty = int(sys.argv[2])

    log.info(f"Will scan from ID {start_id} with max_empty={max_empty}")

    try:
        found = scan_forward(conn, start_id, max_empty)
        log.info(f"Total new records found: {found}")
    except KeyboardInterrupt:
        log.info("Interrupted by user")
    finally:
        conn.close()
        log.info("Done.")


if __name__ == "__main__":
    main()
