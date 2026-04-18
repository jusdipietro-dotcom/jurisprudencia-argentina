import os
#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
Scraper PJN — Poder Judicial de la Nación (Argentina)
=====================================================
Fuente: https://www.csjn.gov.ar/tribunales-federales-nacionales/sentencias.html

Extrae sentencias de tribunales federales y nacionales publicadas en el
buscador oficial de la CSJN (post-Acordada 10/2025, que reemplazó al CIJ).

Campos disponibles por sentencia:
  - Tribunal
  - Expediente (número)
  - Carátula (partes)
  - Fecha de sentencia
  - Tipo de fallo (Interlocutoria, Definitiva, Plenario, Veredicto)
  - PDF URL (UUID-based)
  - Firmantes (cuando se filtra)

Estrategia de scraping:
  El buscador devuelve máximo 20 resultados por request (POST de formulario HTML).
  No hay paginación confiable vía curl (requiere sesión browser). Para obtener
  todos los resultados, se itera por rango de fechas (día a día), y si un día
  retorna exactamente 20 resultados, se subdivide por jurisdicción para no
  perder datos.

Uso:
  python scraper_pjn.py --full                # scraping completo 2015-hoy
  python scraper_pjn.py --update              # últimos 30 días
  python scraper_pjn.py --from 2024-01-01 --to 2024-12-31  # rango custom
  python scraper_pjn.py --update --days 7     # últimos 7 días
"""

import argparse
import hashlib
import html as html_module
import json
import logging
import re
import sys
import time
from datetime import datetime, timedelta
from typing import Any, Optional
from urllib.parse import urljoin

import psycopg2
import psycopg2.extras
import requests
from bs4 import BeautifulSoup
from tqdm import tqdm

# ---------------------------------------------------------------------------
# Configuración
# ---------------------------------------------------------------------------

BASE_URL = "https://www.csjn.gov.ar/tribunales-federales-nacionales/sentencias.html"
PDF_BASE_URL = "https://www.csjn.gov.ar/tribunales-federales-nacionales/"

DB_CONFIG = {
    "host": os.environ.get("DB_HOST", "siteai-db"),
    "port": int(os.environ.get("DB_PORT", "5432")),
    "dbname": os.environ.get("DB_NAME", "jurisprudencia"),
    "user": os.environ.get("DB_USER", "postgres"),
    "password": os.environ.get("DB_PASSWORD", ""),
}

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "es-AR,es;q=0.9,en;q=0.8",
    "Origin": "https://www.csjn.gov.ar",
    "Referer": BASE_URL,
    "Content-Type": "application/x-www-form-urlencoded",
}

FUENTE = "pjn"
MAX_RESULTS_PER_PAGE = 20
BATCH_SIZE = 100
REQUEST_DELAY = 1.5  # seconds between requests (be polite)
MAX_RETRIES = 3
RETRY_DELAY = 5  # seconds

# Jurisdicciones con sus códigos internos
# Formato: código-interno del select -> nombre legible
JURISDICCIONES = {
    "": "Indistinta",
    "1-1": "Buenos Aires",
    "24-2": "Catamarca",
    "3-3": "Chaco",
    "4-4": "Chubut",
    "5-5": "Ciudad de Buenos Aires",
    "6-6": "Córdoba",
    "7-7": "Corrientes",
    "8-8": "Entre Ríos",
    "3-9": "Formosa",
    "17-10": "Jujuy",
    "1-11": "La Pampa",
    "6-12": "La Rioja",
    "13-13": "Mendoza",
    "14-14": "Misiones",
    "16-15": "Neuquén",
    "16-16": "Río Negro",
    "17-17": "Salta",
    "13-18": "San Juan",
    "13-19": "San Luis",
    "4-20": "Santa Cruz",
    "21-21": "Santa Fe",
    "24-22": "Santiago del Estero",
    "4-23": "Tierra del Fuego",
    "24-24": "Tucumán",
}

# Nombres de jurisdicción tal como los espera el POST (texto, no código)
JURISDICCION_NOMBRES = [
    "Buenos Aires",
    "Catamarca",
    "Chaco",
    "Chubut",
    "Ciudad de Buenos Aires",
    "Córdoba",
    "Corrientes",
    "Entre Ríos",
    "Formosa",
    "Jujuy",
    "La Pampa",
    "La Rioja",
    "Mendoza",
    "Misiones",
    "Neuquén",
    "Río Negro",
    "Salta",
    "San Juan",
    "San Luis",
    "Santa Cruz",
    "Santa Fe",
    "Santiago del Estero",
    "Tierra del Fuego",
    "Tucumán",
]

TIPOS_FALLO = ["", "Interlocutoria", "Definitiva", "Plenario", "Veredicto"]

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("scraper_pjn")


# ---------------------------------------------------------------------------
# HTTP helpers
# ---------------------------------------------------------------------------

def create_session() -> requests.Session:
    """Crea una sesión HTTP con reintentos configurados."""
    session = requests.Session()
    session.headers.update(HEADERS)
    adapter = requests.adapters.HTTPAdapter(
        max_retries=requests.adapters.Retry(
            total=MAX_RETRIES,
            backoff_factor=1,
            status_forcelist=[429, 500, 502, 503, 504],
        )
    )
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def fetch_sentencias_page(
    session: requests.Session,
    fecha_desde: str,
    fecha_hasta: str,
    jurisdiccion: str = "",
    tipo_fallo: str = "",
    tid: str = "",
    pagina: int = 0,
    attempt: int = 0,
) -> Optional[str]:
    """
    POST al buscador de sentencias y retorna el HTML de respuesta.

    Args:
        fecha_desde/hasta: formato dd/mm/yyyy
        jurisdiccion: nombre de jurisdicción (texto) o vacío para todas
        tipo_fallo: tipo de fallo o vacío para todos
        tid: tribunal ID (vacío para todos)
        pagina: número de página (0-indexed)
        attempt: intento actual (para retry)

    Returns:
        HTML string o None si falla
    """
    data = {
        "tipo": "fallo",
        "expediente": "",
        "caratula": "",
        "fecha_fallo_desde": fecha_desde,
        "fecha_fallo_hasta": fecha_hasta,
        "firmantes": "",
        "tipofallo": tipo_fallo,
        "jurisdiccion": jurisdiccion,
        "tid": tid,
        "camara_id": "",
        "pagina": str(pagina),
        "paginado": "0" if pagina == 0 else "1",
    }

    try:
        # No usar cookies de sesión — sin cookies obtenemos los 20 resultados
        # Con cookies la sesión PHP limita resultados
        resp = requests.post(
            BASE_URL,
            data=data,
            headers=HEADERS,
            timeout=60,
        )
        resp.raise_for_status()
        return resp.text
    except requests.RequestException as e:
        if attempt < MAX_RETRIES:
            wait = RETRY_DELAY * (attempt + 1)
            log.warning(
                "Request falló (intento %d/%d): %s. Reintentando en %ds...",
                attempt + 1,
                MAX_RETRIES,
                str(e)[:200],
                wait,
            )
            time.sleep(wait)
            return fetch_sentencias_page(
                session, fecha_desde, fecha_hasta, jurisdiccion,
                tipo_fallo, tid, pagina, attempt + 1,
            )
        log.error("Request falló tras %d intentos: %s", MAX_RETRIES, str(e)[:300])
        return None


# ---------------------------------------------------------------------------
# HTML parsing
# ---------------------------------------------------------------------------

def parse_sentencias(html_text: str) -> list[dict[str, Any]]:
    """
    Parsea el HTML de resultados y extrae las sentencias.

    Returns:
        Lista de diccionarios con los campos de cada sentencia.
    """
    soup = BeautifulSoup(html_text, "lxml")
    results = soup.find_all("div", class_="result")
    sentencias = []

    for div in results:
        try:
            record = parse_single_result(div)
            if record:
                sentencias.append(record)
        except Exception as e:
            log.warning("Error parseando resultado: %s", str(e)[:200])
            continue

    return sentencias


def parse_single_result(div) -> Optional[dict[str, Any]]:
    """Parsea un div.result individual."""
    info_items = div.find_all("li")
    data: dict[str, str] = {}

    for li in info_items:
        span = li.find("span", class_="s2")
        if span:
            key = span.get_text(strip=True).rstrip(":")
            # El valor es el texto del li menos el texto del span
            value = li.get_text(strip=True)
            value = value.replace(span.get_text(strip=True), "", 1).strip()
            data[key] = value

    tribunal = data.get("Tribunal", "").strip()
    expediente_raw = data.get("Expediente N°", data.get("Expediente Nº", "")).strip()
    caratula = data.get("Carátula", "").strip()
    fecha_str = data.get("Fecha de sentencia", "").strip()
    tipo_fallo = data.get("Tipo de sentencia", data.get("Tipo", "")).strip()
    firmantes = data.get("Firmantes", "").strip()

    if not tribunal and not caratula:
        return None

    # Extraer PDF URL
    pdf_link = div.find("a", href=re.compile(r"sentencia.*\.pdf"))
    pdf_url = ""
    uuid = ""
    if pdf_link:
        href = pdf_link.get("href", "")
        if href.startswith("d/"):
            pdf_url = urljoin(PDF_BASE_URL, href)
        else:
            pdf_url = href
        # Extraer UUID del nombre del PDF: sentencia-SGU-<uuid>.pdf
        uuid_match = re.search(r"sentencia-SGU-([a-f0-9\-]+)\.pdf", pdf_url)
        if uuid_match:
            uuid = uuid_match.group(1)

    # Extraer viewer URL (contiene info codificada en base64)
    viewer_link = div.find("a", href=re.compile(r"visor/"))
    viewer_url = ""
    if viewer_link:
        viewer_url = viewer_link.get("href", "")

    # Parsear fecha
    fecha = None
    if fecha_str:
        try:
            fecha = datetime.strptime(fecha_str, "%d/%m/%Y").date()
        except ValueError:
            log.warning("Fecha no parseable: %s", fecha_str)

    # Extraer actor y demandado de la carátula
    actor, demandado = parse_caratula(caratula)

    # Determinar jurisdicción del tribunal
    jurisdiccion = inferir_jurisdiccion(tribunal)

    # Generar id_externo único
    if uuid:
        id_externo = f"SGU-{uuid}"
    else:
        # Fallback: hash de tribunal + expediente + fecha
        raw = f"{tribunal}|{expediente_raw}|{fecha_str}"
        id_externo = f"hash-{hashlib.md5(raw.encode()).hexdigest()}"

    return {
        "fuente": FUENTE,
        "id_externo": id_externo,
        "uuid_saij": None,  # No aplica para PJN/CSJN
        "tribunal": tribunal,
        "jurisdiccion": jurisdiccion,
        "provincia": jurisdiccion if jurisdiccion != "Nacional" else None,
        "materia": inferir_materia(tribunal, caratula),
        "fecha": fecha,
        "caratula": caratula,
        "actor": actor,
        "demandado": demandado,
        "magistrados": firmantes if firmantes else None,
        "tipo_fallo": tipo_fallo if tipo_fallo else inferir_tipo_fallo(tribunal),
        "voces": None,  # No disponible en este buscador
        "sumario": None,  # No disponible (solo PDF completo)
        "texto_completo": None,  # Se podría extraer del PDF en un paso posterior
        "url_original": viewer_url or pdf_url,
        "url_pdf": pdf_url,
        "metadata": json.dumps(
            {
                "expediente": expediente_raw,
                "fuente_detalle": "csjn-tribunales-federales-nacionales",
                "uuid_sgu": uuid,
                "scraper_version": "1.0.0",
                "scraped_at": datetime.utcnow().isoformat(),
            },
            ensure_ascii=False,
        ),
    }


def parse_caratula(caratula: str) -> tuple[str, str]:
    """
    Extrae actor y demandado de la carátula.
    Formato típico: "APELLIDO, NOMBRE c/ DEMANDADO s/MATERIA"
    """
    actor = ""
    demandado = ""

    if not caratula:
        return actor, demandado

    # Patrón: ACTOR c/ DEMANDADO s/ MATERIA
    match = re.match(
        r"^(.+?)\s+[cC]/\s+(.+?)(?:\s+[sS]/.*)?$",
        caratula,
    )
    if match:
        actor = match.group(1).strip()
        demandado = match.group(2).strip()
    else:
        # Puede ser "ACTOR s/ MATERIA" (sin demandado)
        match2 = re.match(r"^(.+?)\s+[sS]/(.+)$", caratula)
        if match2:
            actor = match2.group(1).strip()

    return actor, demandado


def inferir_jurisdiccion(tribunal: str) -> str:
    """Infiere la jurisdicción a partir del nombre del tribunal."""
    tribunal_upper = tribunal.upper()

    # Tribunales nacionales (Ciudad de Buenos Aires)
    if "NACIONAL" in tribunal_upper:
        return "Nacional"

    # Tribunales federales con indicación de provincia
    provincias_map = {
        "BAHIA BLANCA": "Buenos Aires",
        "BAHÍA BLANCA": "Buenos Aires",
        "LA PLATA": "Buenos Aires",
        "MAR DEL PLATA": "Buenos Aires",
        "SAN MARTIN": "Buenos Aires",
        "SAN MARTÍN": "Buenos Aires",
        "CATAMARCA": "Catamarca",
        "RESISTENCIA": "Chaco",
        "RAWSON": "Chubut",
        "COMODORO RIVADAVIA": "Chubut",
        "CAPITAL FEDERAL": "Ciudad de Buenos Aires",
        "CABA": "Ciudad de Buenos Aires",
        "CORDOBA": "Córdoba",
        "CÓRDOBA": "Córdoba",
        "CORRIENTES": "Corrientes",
        "PARANA": "Entre Ríos",
        "PARANÁ": "Entre Ríos",
        "FORMOSA": "Formosa",
        "JUJUY": "Jujuy",
        "SANTA ROSA": "La Pampa",
        "LA RIOJA": "La Rioja",
        "MENDOZA": "Mendoza",
        "POSADAS": "Misiones",
        "NEUQUEN": "Neuquén",
        "NEUQUÉN": "Neuquén",
        "GENERAL ROCA": "Río Negro",
        "VIEDMA": "Río Negro",
        "SALTA": "Salta",
        "SAN JUAN": "San Juan",
        "SAN LUIS": "San Luis",
        "RIO GALLEGOS": "Santa Cruz",
        "RÍO GALLEGOS": "Santa Cruz",
        "ROSARIO": "Santa Fe",
        "SANTA FE": "Santa Fe",
        "SANTIAGO DEL ESTERO": "Santiago del Estero",
        "USHUAIA": "Tierra del Fuego",
        "TUCUMAN": "Tucumán",
        "TUCUMÁN": "Tucumán",
    }

    for keyword, provincia in provincias_map.items():
        if keyword in tribunal_upper:
            return provincia

    if "FEDERAL" in tribunal_upper:
        return "Federal"

    return "Nacional"


def inferir_materia(tribunal: str, caratula: str) -> Optional[str]:
    """Infiere la materia (fuero) a partir del nombre del tribunal y carátula."""
    tribunal_upper = tribunal.upper()

    materias_map = {
        "TRABAJO": "Laboral",
        "LABORAL": "Laboral",
        "PENAL": "Penal",
        "CRIMINAL": "Penal",
        "CORRECCIONAL": "Penal",
        "ORAL EN LO CRIMINAL": "Penal",
        "MENORES": "Penal de Menores",
        "CIVIL": "Civil",
        "COMERCIAL": "Comercial",
        "CIVIL Y COMERCIAL": "Civil y Comercial",
        "CONTENCIOSO ADMINISTRATIVO": "Contencioso Administrativo",
        "CONT. ADM.": "Contencioso Administrativo",
        "SEGURIDAD SOCIAL": "Seguridad Social",
        "ELECTORAL": "Electoral",
        "PENAL ECONOMICO": "Penal Económico",
        "PENAL ECONÓMICO": "Penal Económico",
        "PENAL TRIBUTARIO": "Penal Tributario",
        "CASACION PENAL": "Casación Penal",
        "CASACIÓN PENAL": "Casación Penal",
    }

    for keyword, materia in materias_map.items():
        if keyword in tribunal_upper:
            return materia

    return None


def inferir_tipo_fallo(tribunal: str) -> Optional[str]:
    """Infiere el tipo de fallo según si es cámara, juzgado, etc."""
    tribunal_upper = tribunal.upper()
    if "CAMARA" in tribunal_upper or "CÁMARA" in tribunal_upper:
        return "Definitiva"
    if "ORAL" in tribunal_upper:
        return "Definitiva"
    return None


# ---------------------------------------------------------------------------
# Estrategia de iteración por fechas
# ---------------------------------------------------------------------------

def generate_date_ranges(
    start_date: datetime,
    end_date: datetime,
    step_days: int = 1,
) -> list[tuple[datetime, datetime]]:
    """Genera rangos de fecha para iterar."""
    ranges = []
    current = start_date
    while current <= end_date:
        range_end = min(current + timedelta(days=step_days - 1), end_date)
        ranges.append((current, range_end))
        current = range_end + timedelta(days=1)
    return ranges


def scrape_date_range(
    session: requests.Session,
    fecha_desde: datetime,
    fecha_hasta: datetime,
    jurisdiccion: str = "",
    stats: Optional[dict] = None,
) -> list[dict[str, Any]]:
    """
    Scrapea sentencias para un rango de fechas dado.
    Si el resultado tiene exactamente MAX_RESULTS_PER_PAGE (20), subdivide
    por jurisdicción para no perder datos.

    Returns:
        Lista de sentencias parseadas.
    """
    if stats is None:
        stats = {"requests": 0, "results": 0}

    desde_str = fecha_desde.strftime("%d/%m/%Y")
    hasta_str = fecha_hasta.strftime("%d/%m/%Y")

    time.sleep(REQUEST_DELAY)
    stats["requests"] += 1

    html = fetch_sentencias_page(
        session, desde_str, hasta_str, jurisdiccion=jurisdiccion
    )
    if not html:
        return []

    sentencias = parse_sentencias(html)
    count = len(sentencias)
    stats["results"] += count

    if count >= MAX_RESULTS_PER_PAGE:
        # Posible truncamiento — necesitamos subdividir
        if jurisdiccion == "":
            # Subdividir por jurisdicción
            log.info(
                "  %s→%s: %d resultados (posible truncamiento). "
                "Subdividiendo por jurisdicción...",
                desde_str,
                hasta_str,
                count,
            )
            all_sentencias = []
            seen_ids = set()
            for juris in JURISDICCION_NOMBRES:
                sub_results = scrape_date_range(
                    session, fecha_desde, fecha_hasta, jurisdiccion=juris, stats=stats
                )
                for s in sub_results:
                    if s["id_externo"] not in seen_ids:
                        seen_ids.add(s["id_externo"])
                        all_sentencias.append(s)
            return all_sentencias
        elif (fecha_hasta - fecha_desde).days > 0:
            # Ya estamos filtrando por jurisdicción pero aún tenemos 20 resultados
            # Subdividir el rango de fechas
            log.info(
                "  %s→%s [%s]: %d resultados. Subdividiendo por fecha...",
                desde_str,
                hasta_str,
                jurisdiccion,
                count,
            )
            mid = fecha_desde + (fecha_hasta - fecha_desde) / 2
            mid_date = mid.replace(hour=0, minute=0, second=0, microsecond=0)
            if mid_date == fecha_desde:
                mid_date = fecha_desde + timedelta(days=1)

            all_sentencias = []
            seen_ids = set()

            part1 = scrape_date_range(
                session, fecha_desde, mid_date - timedelta(days=1),
                jurisdiccion=jurisdiccion, stats=stats,
            )
            part2 = scrape_date_range(
                session, mid_date, fecha_hasta,
                jurisdiccion=jurisdiccion, stats=stats,
            )

            for s in part1 + part2:
                if s["id_externo"] not in seen_ids:
                    seen_ids.add(s["id_externo"])
                    all_sentencias.append(s)
            return all_sentencias
        else:
            # Un solo día, una sola jurisdicción, 20 resultados — posiblemente
            # hay más pero no podemos paginar. Registrar advertencia.
            log.warning(
                "  %s [%s]: exactamente %d resultados — podrían faltar datos. "
                "No se puede subdividir más.",
                desde_str,
                jurisdiccion,
                count,
            )

    return sentencias


# ---------------------------------------------------------------------------
# Base de datos
# ---------------------------------------------------------------------------

def get_db_connection():
    """Crea conexión a la base de datos."""
    return psycopg2.connect(**DB_CONFIG)


def upsert_batch(conn, sentencias: list[dict[str, Any]]) -> int:
    """
    Inserta o actualiza un lote de sentencias usando ON CONFLICT.
    Returns: número de filas afectadas.
    """
    if not sentencias:
        return 0

    sql = """
        INSERT INTO fallos (
            fuente, id_externo, uuid_saij, tribunal, jurisdiccion, provincia,
            materia, fecha, caratula, actor, demandado, magistrados,
            tipo_fallo, voces, sumario, texto_completo, url_original,
            url_pdf, metadata, created_at, updated_at
        ) VALUES (
            %(fuente)s, %(id_externo)s, %(uuid_saij)s, %(tribunal)s,
            %(jurisdiccion)s, %(provincia)s, %(materia)s, %(fecha)s,
            %(caratula)s, %(actor)s, %(demandado)s, %(magistrados)s,
            %(tipo_fallo)s, %(voces)s, %(sumario)s, %(texto_completo)s,
            %(url_original)s, %(url_pdf)s, %(metadata)s::jsonb,
            NOW(), NOW()
        )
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
            tipo_fallo = EXCLUDED.tipo_fallo,
            url_original = EXCLUDED.url_original,
            url_pdf = EXCLUDED.url_pdf,
            metadata = EXCLUDED.metadata::jsonb,
            updated_at = NOW()
    """

    affected = 0
    with conn.cursor() as cur:
        for record in sentencias:
            try:
                cur.execute(sql, record)
                affected += cur.rowcount
            except Exception as e:
                conn.rollback()
                log.error(
                    "Error insertando %s: %s",
                    record.get("id_externo", "?"),
                    str(e)[:200],
                )
                # Reintentar uno a uno si hubo error en el lote
                continue
    conn.commit()
    return affected


# ---------------------------------------------------------------------------
# Modos de ejecución
# ---------------------------------------------------------------------------

def run_full(start_date: datetime, end_date: datetime):
    """Modo --full: scraping completo del rango de fechas."""
    log.info("=" * 60)
    log.info("SCRAPER PJN — Modo FULL")
    log.info("Rango: %s → %s", start_date.strftime("%Y-%m-%d"), end_date.strftime("%Y-%m-%d"))
    log.info("=" * 60)

    session = create_session()
    conn = get_db_connection()

    # Iterar día a día
    date_ranges = generate_date_ranges(start_date, end_date, step_days=1)
    total_inserted = 0
    total_results = 0
    stats = {"requests": 0, "results": 0}
    batch_buffer: list[dict[str, Any]] = []

    pbar = tqdm(date_ranges, desc="Fechas", unit="día")
    for fecha_desde, fecha_hasta in pbar:
        sentencias = scrape_date_range(session, fecha_desde, fecha_hasta, stats=stats)
        total_results += len(sentencias)
        batch_buffer.extend(sentencias)

        # Flush batch si supera BATCH_SIZE
        if len(batch_buffer) >= BATCH_SIZE:
            inserted = upsert_batch(conn, batch_buffer)
            total_inserted += inserted
            batch_buffer.clear()

        pbar.set_postfix(
            results=total_results,
            inserted=total_inserted,
            reqs=stats["requests"],
        )

    # Flush remaining
    if batch_buffer:
        inserted = upsert_batch(conn, batch_buffer)
        total_inserted += inserted

    conn.close()

    log.info("=" * 60)
    log.info("COMPLETADO")
    log.info("  Requests HTTP: %d", stats["requests"])
    log.info("  Sentencias encontradas: %d", total_results)
    log.info("  Filas insertadas/actualizadas: %d", total_inserted)
    log.info("=" * 60)


def run_update(days: int = 30):
    """Modo --update: últimos N días."""
    end_date = datetime.now()
    start_date = end_date - timedelta(days=days)
    log.info("Modo UPDATE — últimos %d días", days)
    run_full(start_date, end_date)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def parse_date(s: str) -> datetime:
    """Parsea fecha en formato YYYY-MM-DD."""
    try:
        return datetime.strptime(s, "%Y-%m-%d")
    except ValueError:
        raise argparse.ArgumentTypeError(f"Fecha inválida: {s}. Usar formato YYYY-MM-DD")


def main():
    global REQUEST_DELAY

    parser = argparse.ArgumentParser(
        description="Scraper PJN — Poder Judicial de la Nación (Argentina)",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Ejemplos:
  python scraper_pjn.py --full
  python scraper_pjn.py --update
  python scraper_pjn.py --update --days 7
  python scraper_pjn.py --from 2024-01-01 --to 2024-12-31
  python scraper_pjn.py --test
        """,
    )

    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument(
        "--full",
        action="store_true",
        help="Scraping completo (2015 hasta hoy, o rango custom con --from/--to)",
    )
    group.add_argument(
        "--update",
        action="store_true",
        help="Actualizar últimos N días (default 30, configurable con --days)",
    )
    group.add_argument(
        "--test",
        action="store_true",
        help="Modo test: scrape un solo día y muestra resultados sin guardar en DB",
    )

    parser.add_argument(
        "--from",
        dest="date_from",
        type=parse_date,
        default=None,
        help="Fecha inicio (YYYY-MM-DD). Default: 2015-01-01 en modo --full",
    )
    parser.add_argument(
        "--to",
        dest="date_to",
        type=parse_date,
        default=None,
        help="Fecha fin (YYYY-MM-DD). Default: hoy",
    )
    parser.add_argument(
        "--days",
        type=int,
        default=30,
        help="Días hacia atrás en modo --update (default: 30)",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=REQUEST_DELAY,
        help=f"Delay entre requests en segundos (default: {REQUEST_DELAY})",
    )
    parser.add_argument(
        "-v", "--verbose",
        action="store_true",
        help="Logging verbose (DEBUG)",
    )

    args = parser.parse_args()

    if args.verbose:
        log.setLevel(logging.DEBUG)

    REQUEST_DELAY = args.delay

    if args.test:
        run_test()
    elif args.update:
        run_update(days=args.days)
    elif args.full:
        start = args.date_from or datetime(2015, 1, 1)
        end = args.date_to or datetime.now()
        run_full(start, end)


def run_test():
    """Modo test: un solo request para verificar que todo funciona."""
    log.info("=" * 60)
    log.info("MODO TEST — verificando conectividad y parsing")
    log.info("=" * 60)

    session = create_session()

    # Test 1: Request al buscador
    log.info("Test 1: Request al buscador de sentencias...")
    hoy = datetime.now()
    hace_7 = hoy - timedelta(days=7)

    html = fetch_sentencias_page(
        session,
        hace_7.strftime("%d/%m/%Y"),
        hoy.strftime("%d/%m/%Y"),
        jurisdiccion="Ciudad de Buenos Aires",
    )

    if not html:
        log.error("FALLO: No se pudo obtener respuesta del buscador")
        sys.exit(1)

    log.info("  OK — Respuesta recibida (%d bytes)", len(html))

    # Test 2: Parsing
    log.info("Test 2: Parseando resultados...")
    sentencias = parse_sentencias(html)
    log.info("  OK — %d sentencias parseadas", len(sentencias))

    if sentencias:
        log.info("")
        log.info("Ejemplo de resultado:")
        for key, val in sentencias[0].items():
            if val is not None:
                display = str(val)[:100]
                log.info("  %-15s: %s", key, display)

    # Test 3: Conexión a DB
    log.info("")
    log.info("Test 3: Conexión a base de datos...")
    try:
        conn = get_db_connection()
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM fallos WHERE fuente = %s", (FUENTE,))
            count = cur.fetchone()[0]
        log.info("  OK — Conexión exitosa. Registros PJN existentes: %d", count)
        conn.close()
    except Exception as e:
        log.error("  FALLO DB: %s", str(e)[:200])
        log.info("  (Los resultados se parsearon correctamente, solo falla la DB)")

    # Mostrar primeros 5 resultados
    if sentencias:
        log.info("")
        log.info("Primeras %d sentencias:", min(5, len(sentencias)))
        log.info("-" * 60)
        for i, s in enumerate(sentencias[:5], 1):
            log.info(
                "%d. [%s] %s — %s (%s)",
                i,
                s.get("fecha", "?"),
                s.get("tribunal", "?")[:50],
                s.get("caratula", "?")[:60],
                s.get("id_externo", "?"),
            )
        log.info("-" * 60)

    log.info("")
    log.info("TEST COMPLETADO")
    log.info("=" * 60)


if __name__ == "__main__":
    main()
