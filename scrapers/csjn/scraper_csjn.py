#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
Scraper de Jurisprudencia - Corte Suprema de Justicia de la Nacion (CSJN)
=========================================================================
Fuente: Secretaria de Jurisprudencia CSJN (sjconsulta.csjn.gov.ar)

Estrategia:
  1. Itera por tomos (volumenes) de la coleccion Fallos (1 a N).
  2. Para cada tomo establece una sesion via buscarTomoPagina.html (sin captcha).
  3. Pagina los sumarios via paginarSumarios.html (JSON, 10 por pagina).
  4. Cada sumario incluye analisisDocumental con caratula, magistrados, materia, etc.
  5. Opcionalmente enriquece con datos de novedades (fallos destacados con cabecilla).
  6. Upsert en PostgreSQL tabla 'fallos' con ON CONFLICT (fuente, id_externo).

Uso:
  python scraper_csjn.py --full          # Descarga TODOS los tomos
  python scraper_csjn.py --update        # Solo ultimos 3 tomos (actualizacion)
  python scraper_csjn.py --tomo 348      # Solo un tomo especifico
  python scraper_csjn.py --novedades     # Solo fallos destacados/novedades
"""

import argparse
import html
import json
import logging
import os
import re
import sys
import time
from datetime import datetime, date
from typing import Optional

import psycopg2
import psycopg2.extras
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# ---------------------------------------------------------------------------
# Configuracion
# ---------------------------------------------------------------------------

DB_CONFIG = {
    "host": os.environ.get("DB_HOST", "76.13.71.141"),
    "port": int(os.environ.get("DB_PORT", "5434")),
    "dbname": os.environ.get("DB_NAME", "jurisprudencia"),
    "user": os.environ.get("DB_USER", "juris_admin"),
    "password": os.environ.get("DB_PASSWORD", ""),
}

BASE_URL = "https://sjconsulta.csjn.gov.ar/sjconsulta"
HOME_URL = "https://sj.csjn.gov.ar/homeSJ"

FUENTE = "csjn"
TRIBUNAL = "Corte Suprema de Justicia de la Nacion"
JURISDICCION = "Nacional"

REQUEST_DELAY = 0.6  # segundos entre requests
PAGE_SIZE = 10       # registros por pagina (fijo del servidor)
BATCH_SIZE = 50      # registros por batch de upsert

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/120.0.0.0 Safari/537.36"
)

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    stream=sys.stdout,
)
log = logging.getLogger("scraper_csjn")
# Forzar flush inmediato para que los logs aparezcan en tiempo real
sys.stdout.reconfigure(line_buffering=True) if hasattr(sys.stdout, 'reconfigure') else None

# ---------------------------------------------------------------------------
# HTTP Session con retry
# ---------------------------------------------------------------------------


def create_session() -> requests.Session:
    """Crea una sesion HTTP con retry automatico y headers de navegador."""
    session = requests.Session()
    retry_strategy = Retry(
        total=5,
        backoff_factor=1.5,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET", "POST"],
    )
    adapter = HTTPAdapter(max_retries=retry_strategy)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers.update({
        "User-Agent": USER_AGENT,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "es-AR,es;q=0.9,en;q=0.5",
        "Accept-Encoding": "gzip, deflate, br",
        "Connection": "keep-alive",
    })
    # Workaround: el servidor CSJN usa ISO-8859-1 en algunas respuestas
    # aunque declara UTF-8 en Content-Type
    session.trust_env = True
    return session


# ---------------------------------------------------------------------------
# Utilidades de parseo
# ---------------------------------------------------------------------------


def fix_double_encoded_utf8(text: str) -> str:
    """
    Corrige texto UTF-8 doblemente codificado.
    El servidor CSJN a veces envia UTF-8 interpretado como Latin-1.
    Ej: 'conden\u00c3\u00b3' -> 'condeno' (deberia ser 'condeno' con tilde).
    """
    try:
        # Intentar decodificar como si fuera Latin-1 re-encodificado
        fixed = text.encode("latin-1").decode("utf-8")
        return fixed
    except (UnicodeDecodeError, UnicodeEncodeError):
        return text


def strip_html(text: Optional[str]) -> Optional[str]:
    """Elimina tags HTML y decodifica entidades."""
    if not text:
        return None
    text = re.sub(r"<[^>]+>", "", text)
    text = html.unescape(text)
    text = fix_double_encoded_utf8(text)
    text = text.replace("\u00a0", " ")  # nbsp
    text = re.sub(r"\s+", " ", text).strip()
    return text if text else None


def extract_voces(sumario: dict) -> list:
    """Extrae lista de voces desde el campo vocesSumario o voces string."""
    voces_list = []
    voces_sumario = sumario.get("vocesSumario", [])
    if voces_sumario:
        for vs in voces_sumario:
            tipo_voz = vs.get("tipoVoz", {})
            if tipo_voz and tipo_voz.get("valor"):
                voces_list.append(tipo_voz["valor"].strip())
    if not voces_list:
        voces_str = sumario.get("voces", "")
        if voces_str:
            voces_list = [v.strip() for v in voces_str.split(" - ") if v.strip()]
    return voces_list


def timestamp_to_date(ts: Optional[int]) -> Optional[date]:
    """Convierte timestamp en milisegundos a date."""
    if not ts:
        return None
    try:
        return datetime.fromtimestamp(ts / 1000).date()
    except (ValueError, OSError, OverflowError):
        return None


def parse_fecha_string(fecha_str: Optional[str]) -> Optional[date]:
    """Parsea fecha en formato dd/mm/yyyy."""
    if not fecha_str:
        return None
    try:
        return datetime.strptime(fecha_str.strip(), "%d/%m/%Y").date()
    except ValueError:
        return None


def extract_magistrados(ad: dict) -> Optional[str]:
    """Extrae magistrados del analisisDocumental."""
    # stringVotosAnalisis tiene los nombres
    magistrados = ad.get("stringVotosAnalisis", "").strip()
    if magistrados:
        return magistrados

    # Intentar desde votosAnalisisDocumental
    votos = ad.get("votosAnalisisDocumental", [])
    if votos:
        nombres = []
        for voto in votos:
            ministro = voto.get("ministro", {})
            if ministro:
                nombre = ministro.get("valor", "")
                if nombre:
                    nombres.append(nombre.strip())
        if nombres:
            return ", ".join(nombres)

    return None


def extract_materia(ad: dict) -> Optional[str]:
    """Extrae materia del analisisDocumental."""
    # materiaSecretaria
    mat_sec = ad.get("materiaSecretaria")
    if mat_sec and isinstance(mat_sec, dict):
        val = mat_sec.get("valor")
        if val:
            return val.strip()

    # materias list
    materias = ad.get("materias", [])
    if materias:
        nombres = []
        for m in materias:
            if isinstance(m, dict):
                val = m.get("valor") or m.get("materia", {}).get("valor")
                if val:
                    nombres.append(val.strip())
        if nombres:
            return " - ".join(nombres)

    return None


def extract_tipo_fallo(ad: dict) -> Optional[str]:
    """Extrae tipo de recurso / sentido del pronunciamiento."""
    partes = []

    tipo_recurso = ad.get("tipoRecurso")
    if tipo_recurso and isinstance(tipo_recurso, dict):
        val = tipo_recurso.get("valor")
        if val:
            partes.append(val.strip())

    sentido = ad.get("sentidoPronunciamiento")
    if sentido and isinstance(sentido, dict):
        val = sentido.get("valor")
        if val:
            partes.append(val.strip())

    competencia = ad.get("competencia")
    if competencia and isinstance(competencia, dict):
        val = competencia.get("valor")
        if val:
            partes.append(val.strip())

    return " / ".join(partes) if partes else None


def extract_actor_demandado(caratula: Optional[str]):
    """Intenta extraer actor y demandado de la caratula."""
    actor = None
    demandado = None
    if not caratula:
        return actor, demandado

    # Patrones comunes: "ACTOR c/ DEMANDADO s/ ..."
    match = re.match(
        r"^(?:Recurso (?:Queja|Hecho)[^-]*-\s*)?(.+?)\s+[cC]/\s+(.+?)(?:\s+[sS]/.*)?$",
        caratula,
    )
    if match:
        actor = match.group(1).strip()
        demandado = match.group(2).strip()
        # Limpiar demandado de la causa
        demandado = re.sub(r"\s+[sS]/.*$", "", demandado).strip()

    return actor, demandado


def build_url_original(tomo: int, pagina: int) -> str:
    """Construye URL canonica del fallo."""
    return (
        f"https://sjconsulta.csjn.gov.ar/sjconsulta/consultaSumarios/"
        f"buscarTomoPagina.html?tomo={tomo}&pagina={pagina}"
    )


def build_url_pdf(link_documento: Optional[str]) -> Optional[str]:
    """Construye URL completa del documento PDF."""
    if not link_documento:
        return None
    if link_documento.startswith("http"):
        return link_documento
    return f"{BASE_URL}{link_documento}"


# ---------------------------------------------------------------------------
# API Helpers
# ---------------------------------------------------------------------------


def get_total_tomos(session: requests.Session) -> int:
    """Obtiene el numero total de tomos desde la API."""
    try:
        resp = session.get(f"{HOME_URL}/totalTomos/", timeout=30)
        resp.raise_for_status()
        return int(resp.text.strip())
    except Exception as e:
        log.warning("No se pudo obtener totalTomos: %s. Usando 349 por defecto.", e)
        return 349


def init_tomo_session(session: requests.Session, tomo: int) -> int:
    """
    Establece una sesion de busqueda para un tomo dado.
    Retorna el total de resultados para ese tomo.
    """
    url = f"{BASE_URL}/consultaSumarios/buscarTomoPagina.html?tomo={tomo}"
    resp = session.get(url, timeout=60)
    resp.raise_for_status()

    # Extraer totalResultados del HTML (puede ser con o sin comillas)
    match = re.search(r'var\s+totalResultados\s*=\s*"?(\d+)"?', resp.text)
    if match:
        return int(match.group(1))
    return 0


def fetch_sumarios_page(session: requests.Session, start_index: int) -> list:
    """Obtiene una pagina de sumarios (JSON) desde paginarSumarios."""
    url = f"{BASE_URL}/consultaSumarios/paginarSumarios.html?startIndex={start_index}"
    headers = {
        "X-Requested-With": "XMLHttpRequest",
        "Accept": "application/json, text/javascript, */*; q=0.01",
    }
    resp = session.get(url, headers=headers, timeout=60)
    resp.raise_for_status()

    # Forzar encoding correcto (el servidor a veces envia ISO-8859-1)
    resp.encoding = resp.apparent_encoding or "utf-8"

    data = resp.json()
    if isinstance(data, list):
        return data
    # Si viene como dict con error
    if isinstance(data, dict) and data.get("Result") == "ERROR":
        log.warning("Error en paginarSumarios: %s", data.get("Message"))
        return []
    return []


def fetch_novedades_page(session: requests.Session, indice: int) -> list:
    """Obtiene una pagina de novedades (fallos destacados)."""
    url = f"{BASE_URL}/novedades/paginarNovedades.html?indice={indice}"
    headers = {
        "X-Requested-With": "XMLHttpRequest",
        "Accept": "application/json, text/javascript, */*; q=0.01",
    }
    resp = session.get(url, headers=headers, timeout=60)
    resp.raise_for_status()

    resp.encoding = resp.apparent_encoding or "utf-8"

    data = resp.json()
    if isinstance(data, dict):
        records = data.get("Records", [])
        return records if records else []
    return []


def init_novedades_session(session: requests.Session):
    """Establece sesion para novedades."""
    url = f"{BASE_URL}/novedades/consulta.html"
    resp = session.get(url, timeout=60)
    resp.raise_for_status()


# ---------------------------------------------------------------------------
# Transformacion de datos
# ---------------------------------------------------------------------------


def group_sumarios_by_analysis(sumarios: list) -> dict:
    """
    Agrupa sumarios por analisisDocumental.id.
    Un fallo (analisis) puede tener multiples sumarios (puntos juridicos).
    Retorna dict: {ad_id: [sumario1, sumario2, ...]}.
    """
    groups = {}
    for sumario in sumarios:
        ad = sumario.get("analisisDocumental", {}) or {}
        ad_id = ad.get("id")
        if not ad_id:
            # Fallback: usar el sumario ID como unico
            ad_id = sumario.get("id")
        if ad_id:
            groups.setdefault(ad_id, []).append(sumario)
    return groups


def sumarios_group_to_db_record(ad_id: int, sumarios: list) -> Optional[dict]:
    """
    Transforma un grupo de sumarios (todos del mismo fallo/analisis) a un
    registro para la tabla fallos. Agrega todos los textos de sumarios.
    """
    if not sumarios:
        return None

    # Usar el primer sumario como base para metadatos del fallo
    first = sumarios[0]
    ad = first.get("analisisDocumental", {}) or {}

    id_externo = str(ad_id)

    # Caratula
    caratula = (
        ad.get("caratula")
        or first.get("caratulaWeb")
        or first.get("autos")
        or first.get("caratulaLex")
    )

    # Fecha
    fecha = timestamp_to_date(first.get("fechaFallo"))
    if not fecha:
        fecha = parse_fecha_string(first.get("fechaString"))

    # Sumario: concatenar TODOS los sumarios del fallo
    sumario_parts = []
    for idx, s in enumerate(sumarios, 1):
        text = strip_html(s.get("texto"))
        if text:
            holding = s.get("holding", 0)
            prefix = "[Holding] " if holding else ""
            if len(sumarios) > 1:
                sumario_parts.append(f"{prefix}{idx}. {text}")
            else:
                sumario_parts.append(f"{prefix}{text}")
    sumario_texto = "\n\n".join(sumario_parts) if sumario_parts else None

    # Texto completo: concatenar todos los fullText
    texto_parts = []
    for s in sumarios:
        ft = strip_html(s.get("fullText", ""))
        if ft:
            texto_parts.append(ft)
    texto_completo = "\n\n---\n\n".join(texto_parts) if texto_parts else None

    # Voces: union de todas las voces de todos los sumarios
    all_voces = []
    seen_voces = set()
    for s in sumarios:
        for v in extract_voces(s):
            if v not in seen_voces:
                all_voces.append(v)
                seen_voces.add(v)

    # Magistrados
    magistrados = extract_magistrados(ad)
    if not magistrados:
        # Intentar desde stringVotosAnalisis del sumario
        for s in sumarios:
            mag = s.get("stringVotosAnalisis", "").strip()
            if mag:
                magistrados = mag
                break

    # Materia
    materia = extract_materia(ad)

    # Tipo de fallo
    tipo_fallo = extract_tipo_fallo(ad)

    # Actor / Demandado
    actor, demandado = extract_actor_demandado(caratula)

    # URLs (del primer sumario)
    tomo = first.get("tomo")
    pagina = first.get("pagina")
    url_original = build_url_original(tomo, pagina) if tomo and pagina else None
    url_pdf = build_url_pdf(first.get("linkDocumento"))

    # Metadata JSONB
    sumario_ids = [s.get("id") for s in sumarios if s.get("id")]
    metadata = {
        "tomo": tomo,
        "pagina": pagina,
        "anioFallo": first.get("anioFallo"),
        "numeroID": first.get("numeroID"),
        "idFallo": first.get("idFallo"),
        "idRecurso": first.get("idRecurso"),
        "numeroExpediente": first.get("numeroExpediente"),
        "identificacionExpediente": ad.get("identificacionExpediente"),
        "inconstitucional": first.get("inconstitucional"),
        "sentenciaArbitraria": first.get("sentenciaArbitraria"),
        "tomoPagina": f"Fallos: {tomo}:{pagina}" if tomo and pagina else None,
        "publico": first.get("publico"),
        "competencia": (ad.get("competencia") or {}).get("valor"),
        "tipoRecurso": (ad.get("tipoRecurso") or {}).get("valor"),
        "sentidoPronunciamiento": (ad.get("sentidoPronunciamiento") or {}).get("valor"),
        "amicusCuriae": ad.get("amicue_curie"),
        "audienciaPublica": ad.get("audPublica"),
        "articulo16Ley48": ad.get("articulo16Ley48"),
        "sumario_ids": sumario_ids,
        "num_sumarios": len(sumarios),
    }
    # Limpiar None del metadata
    metadata = {k: v for k, v in metadata.items() if v is not None}

    return {
        "fuente": FUENTE,
        "id_externo": id_externo,
        "tribunal": TRIBUNAL,
        "jurisdiccion": JURISDICCION,
        "provincia": None,
        "materia": materia,
        "fecha": fecha,
        "caratula": caratula,
        "actor": actor,
        "demandado": demandado,
        "magistrados": magistrados,
        "tipo_fallo": tipo_fallo,
        "voces": all_voces if all_voces else None,
        "sumario": sumario_texto,
        "texto_completo": texto_completo,
        "url_original": url_original,
        "url_pdf": url_pdf,
        "metadata": json.dumps(metadata, ensure_ascii=False),
    }


def novedad_to_db_record(novedad: dict) -> Optional[dict]:
    """Transforma un registro de novedades a registro de la tabla fallos."""
    id_analisis = novedad.get("idAnalisis")
    if not id_analisis:
        return None

    id_externo = str(id_analisis)

    caratula = novedad.get("caratula")
    fecha = parse_fecha_string(novedad.get("fecha"))

    cabecilla = strip_html(novedad.get("cabecilla"))

    voces_str = novedad.get("materia", "")
    voces = [v.strip() for v in voces_str.split(" - ") if v.strip()] if voces_str else []

    actor, demandado = extract_actor_demandado(caratula)

    materia_sec = novedad.get("materiaSecretaria")

    tomo_pagina = novedad.get("tomoPagina", "")
    tomo_match = re.search(r"Fallos:\s*(\d+):(\d+)", tomo_pagina)
    tomo = int(tomo_match.group(1)) if tomo_match else None
    pagina = int(tomo_match.group(2)) if tomo_match else None

    url_original = build_url_original(tomo, pagina) if tomo and pagina else None

    metadata = {
        "tomo": tomo,
        "pagina": pagina,
        "tomoPagina": tomo_pagina,
        "titulo": novedad.get("titulo"),
        "idAnalisis": id_analisis,
        "identificadorExpediente": novedad.get("identificadorExpediente"),
        "inconstitucional": novedad.get("inconstitucional"),
        "sentenciaArbitraria": novedad.get("sentenciaArbitraria"),
        "relevancia": novedad.get("htmlRelevancia"),
        "fuente_tipo": "novedad",
    }
    metadata = {k: v for k, v in metadata.items() if v is not None}

    resumen_obj = novedad.get("resumen")
    resumen_text = None
    if resumen_obj and isinstance(resumen_obj, dict):
        resumen_text = resumen_obj.get("resumen")

    return {
        "fuente": FUENTE,
        "id_externo": id_externo,
        "tribunal": TRIBUNAL,
        "jurisdiccion": JURISDICCION,
        "provincia": None,
        "materia": materia_sec or (voces[0] if voces else None),
        "fecha": fecha,
        "caratula": caratula,
        "actor": actor,
        "demandado": demandado,
        "magistrados": None,
        "tipo_fallo": None,
        "voces": voces if voces else None,
        "sumario": cabecilla or resumen_text,
        "texto_completo": cabecilla,
        "url_original": url_original,
        "url_pdf": None,
        "metadata": json.dumps(metadata, ensure_ascii=False),
    }


# ---------------------------------------------------------------------------
# Base de datos
# ---------------------------------------------------------------------------

UPSERT_SQL = """
INSERT INTO fallos (
    fuente, id_externo, tribunal, jurisdiccion, provincia, materia,
    fecha, caratula, actor, demandado, magistrados, tipo_fallo,
    voces, sumario, texto_completo, url_original, url_pdf, metadata,
    created_at, updated_at
) VALUES (
    %(fuente)s, %(id_externo)s, %(tribunal)s, %(jurisdiccion)s, %(provincia)s,
    %(materia)s, %(fecha)s, %(caratula)s, %(actor)s, %(demandado)s,
    %(magistrados)s, %(tipo_fallo)s, %(voces)s, %(sumario)s,
    %(texto_completo)s, %(url_original)s, %(url_pdf)s,
    %(metadata)s::jsonb, NOW(), NOW()
)
ON CONFLICT (fuente, id_externo)
DO UPDATE SET
    tribunal     = EXCLUDED.tribunal,
    jurisdiccion = EXCLUDED.jurisdiccion,
    materia      = COALESCE(EXCLUDED.materia, fallos.materia),
    fecha        = COALESCE(EXCLUDED.fecha, fallos.fecha),
    caratula     = COALESCE(EXCLUDED.caratula, fallos.caratula),
    actor        = COALESCE(EXCLUDED.actor, fallos.actor),
    demandado    = COALESCE(EXCLUDED.demandado, fallos.demandado),
    magistrados  = COALESCE(EXCLUDED.magistrados, fallos.magistrados),
    tipo_fallo   = COALESCE(EXCLUDED.tipo_fallo, fallos.tipo_fallo),
    voces        = COALESCE(EXCLUDED.voces, fallos.voces),
    sumario      = CASE
                     WHEN length(EXCLUDED.sumario) > COALESCE(length(fallos.sumario), 0)
                     THEN EXCLUDED.sumario
                     ELSE COALESCE(fallos.sumario, EXCLUDED.sumario)
                   END,
    texto_completo = CASE
                       WHEN length(EXCLUDED.texto_completo) > COALESCE(length(fallos.texto_completo), 0)
                       THEN EXCLUDED.texto_completo
                       ELSE COALESCE(fallos.texto_completo, EXCLUDED.texto_completo)
                     END,
    url_original = COALESCE(EXCLUDED.url_original, fallos.url_original),
    url_pdf      = COALESCE(EXCLUDED.url_pdf, fallos.url_pdf),
    metadata     = fallos.metadata || EXCLUDED.metadata::jsonb,
    updated_at   = NOW()
"""


def get_db_connection():
    """Establece conexion a PostgreSQL."""
    return psycopg2.connect(**DB_CONFIG)


def batch_upsert(conn, records: list) -> int:
    """Inserta o actualiza un lote de registros. Retorna cantidad insertada."""
    if not records:
        return 0

    inserted = 0
    with conn.cursor() as cur:
        for record in records:
            try:
                # Use SAVEPOINT per record to avoid losing the entire batch on error
                cur.execute("SAVEPOINT sp_upsert")
                cur.execute(UPSERT_SQL, record)
                cur.execute("RELEASE SAVEPOINT sp_upsert")
                inserted += 1
            except Exception as e:
                cur.execute("ROLLBACK TO SAVEPOINT sp_upsert")
                log.error(
                    "Error upserting id_externo=%s: %s",
                    record.get("id_externo"),
                    e,
                )
                continue
        conn.commit()
    return inserted


# ---------------------------------------------------------------------------
# Scraper principal - Por Tomos
# ---------------------------------------------------------------------------


def scrape_tomo(session: requests.Session, conn, tomo: int, stats: dict):
    """Scrapea todos los sumarios de un tomo dado, agrupandolos por fallo."""
    log.info("=== Tomo %d ===", tomo)

    try:
        total = init_tomo_session(session, tomo)
    except requests.RequestException as e:
        log.error("Error iniciando sesion para tomo %d: %s", tomo, e)
        stats["errors"] += 1
        return

    if total == 0:
        log.info("  Tomo %d: sin resultados, saltando.", tomo)
        return

    log.info("  Tomo %d: %d sumarios encontrados", tomo, total)
    time.sleep(REQUEST_DELAY)

    # Paso 1: recoger TODOS los sumarios del tomo
    all_sumarios = []
    pages = (total + PAGE_SIZE - 1) // PAGE_SIZE
    SESSION_REFRESH_INTERVAL = 40  # Re-init session cada N paginas para evitar timeout
    consecutive_failures = 0
    MAX_CONSECUTIVE_FAILURES = 5

    for page_num in range(pages):
        start_index = page_num * PAGE_SIZE

        # Refrescar sesion periodicamente para evitar timeout
        if page_num > 0 and page_num % SESSION_REFRESH_INTERVAL == 0:
            log.info(
                "  Tomo %d: refrescando sesion (pagina %d/%d, %d sumarios acumulados)",
                tomo, page_num, pages, len(all_sumarios),
            )
            try:
                init_tomo_session(session, tomo)
                time.sleep(REQUEST_DELAY)
            except Exception as e:
                log.warning("  Error refrescando sesion: %s", e)

        try:
            sumarios = fetch_sumarios_page(session, start_index)
        except Exception as e:
            log.error(
                "  Error paginando tomo %d, pagina %d/%d: %s", tomo, page_num, pages, e
            )
            consecutive_failures += 1
            stats["errors"] += 1

            if consecutive_failures >= MAX_CONSECUTIVE_FAILURES:
                log.error("  Demasiados errores consecutivos, abortando tomo %d", tomo)
                break

            # Intentar re-iniciar sesion
            try:
                time.sleep(REQUEST_DELAY * 2)
                init_tomo_session(session, tomo)
                time.sleep(REQUEST_DELAY)
                sumarios = fetch_sumarios_page(session, start_index)
            except Exception:
                time.sleep(REQUEST_DELAY * 3)
                continue

        if not sumarios:
            log.warning(
                "  Tomo %d, pagina %d/%d: sin datos (sesion expirada?)", tomo, page_num, pages
            )
            consecutive_failures += 1

            if consecutive_failures >= MAX_CONSECUTIVE_FAILURES:
                log.error("  Demasiados fallos consecutivos, abortando tomo %d", tomo)
                break

            # Intentar re-iniciar sesion
            try:
                init_tomo_session(session, tomo)
                time.sleep(REQUEST_DELAY)
                sumarios = fetch_sumarios_page(session, start_index)
                if not sumarios:
                    continue
            except Exception:
                continue

        consecutive_failures = 0  # Reset on success
        all_sumarios.extend(sumarios)

        # Progreso cada 25 paginas
        if page_num > 0 and page_num % 25 == 0:
            log.info(
                "  Tomo %d: pagina %d/%d (%d sumarios acumulados)",
                tomo, page_num, pages, len(all_sumarios),
            )

        time.sleep(REQUEST_DELAY)

    # Paso 2: agrupar por analisis documental (fallo)
    groups = group_sumarios_by_analysis(all_sumarios)
    log.info(
        "  Tomo %d: %d sumarios -> %d fallos unicos",
        tomo, len(all_sumarios), len(groups),
    )

    # Paso 3: convertir cada grupo en un registro de DB y upsert
    records_buffer = []
    for ad_id, group_sumarios in groups.items():
        record = sumarios_group_to_db_record(ad_id, group_sumarios)
        if record:
            records_buffer.append(record)
            stats["processed"] += 1

        if len(records_buffer) >= BATCH_SIZE:
            inserted = batch_upsert(conn, records_buffer)
            stats["inserted"] += inserted
            records_buffer = []

    # Flush restante
    if records_buffer:
        inserted = batch_upsert(conn, records_buffer)
        stats["inserted"] += inserted

    log.info(
        "  Tomo %d completado: %d fallos procesados, %d insertados",
        tomo,
        stats["processed"],
        stats["inserted"],
    )


def scrape_all_tomos(session: requests.Session, conn, tomo_range: range):
    """Scrapea todos los tomos en el rango dado."""
    stats = {"processed": 0, "inserted": 0, "errors": 0}

    total_tomos = len(tomo_range)
    for idx, tomo in enumerate(tomo_range, 1):
        log.info("--- Progreso: tomo %d/%d (%d%%) ---", idx, total_tomos, (idx * 100) // total_tomos)
        scrape_tomo(session, conn, tomo, stats)

        # Log de progreso cada 10 tomos
        if idx % 10 == 0:
            log.info(
                "*** PROGRESO: %d/%d tomos | %d procesados | %d insertados | %d errores ***",
                idx, total_tomos, stats["processed"], stats["inserted"], stats["errors"],
            )

    return stats


# ---------------------------------------------------------------------------
# Scraper de Novedades (fallos destacados)
# ---------------------------------------------------------------------------


def scrape_novedades(session: requests.Session, conn) -> dict:
    """Scrapea todas las novedades (fallos destacados con cabecilla)."""
    stats = {"processed": 0, "inserted": 0, "errors": 0}

    log.info("=== Scrapeando Novedades (Fallos Destacados) ===")

    try:
        init_novedades_session(session)
    except requests.RequestException as e:
        log.error("Error iniciando sesion de novedades: %s", e)
        return stats

    time.sleep(REQUEST_DELAY)

    records_buffer = []
    indice = 0
    empty_pages = 0

    while empty_pages < 3:  # Stop after 3 consecutive empty pages
        try:
            novedades = fetch_novedades_page(session, indice)
        except requests.RequestException as e:
            log.error("Error en novedades indice %d: %s", indice, e)
            stats["errors"] += 1
            empty_pages += 1
            indice += 1
            time.sleep(REQUEST_DELAY * 3)
            continue

        if not novedades:
            empty_pages += 1
            indice += 1
            time.sleep(REQUEST_DELAY)
            continue

        empty_pages = 0  # reset

        for novedad in novedades:
            record = novedad_to_db_record(novedad)
            if record:
                records_buffer.append(record)
                stats["processed"] += 1

        if len(records_buffer) >= BATCH_SIZE:
            inserted = batch_upsert(conn, records_buffer)
            stats["inserted"] += inserted
            records_buffer = []

        indice += 1

        if indice % 25 == 0:
            log.info(
                "  Novedades: indice %d | %d procesados | %d insertados",
                indice, stats["processed"], stats["inserted"],
            )

        time.sleep(REQUEST_DELAY)

    # Flush
    if records_buffer:
        inserted = batch_upsert(conn, records_buffer)
        stats["inserted"] += inserted

    log.info(
        "Novedades completado: %d procesados, %d insertados, %d errores",
        stats["processed"], stats["inserted"], stats["errors"],
    )
    return stats


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main():
    parser = argparse.ArgumentParser(
        description="Scraper de jurisprudencia CSJN (Secretaria de Jurisprudencia)"
    )
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument(
        "--full",
        action="store_true",
        help="Descarga completa: todos los tomos + novedades",
    )
    group.add_argument(
        "--update",
        action="store_true",
        help="Actualizacion: ultimos 3 tomos + novedades",
    )
    group.add_argument(
        "--tomo",
        type=int,
        help="Scrapear un tomo especifico (ej: --tomo 348)",
    )
    group.add_argument(
        "--novedades",
        action="store_true",
        help="Solo scrapear novedades (fallos destacados)",
    )
    group.add_argument(
        "--range",
        type=str,
        metavar="DESDE-HASTA",
        help="Rango de tomos (ej: --range 300-349)",
    )

    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Solo muestra lo que haria, sin escribir en DB",
    )

    args = parser.parse_args()

    # Conexion DB
    if args.dry_run:
        log.info("*** DRY RUN - No se escribira en la base de datos ***")
        conn = None
    else:
        try:
            conn = get_db_connection()
            log.info("Conexion a PostgreSQL establecida.")
        except Exception as e:
            log.error("Error conectando a PostgreSQL: %s", e)
            sys.exit(1)

    # Session HTTP
    session = create_session()

    start_time = time.time()
    total_stats = {"processed": 0, "inserted": 0, "errors": 0}

    try:
        # Obtener total de tomos
        max_tomo = get_total_tomos(session)
        log.info("Total de tomos disponibles: %d", max_tomo)

        if args.full:
            log.info("=== MODO FULL: Tomos 1 a %d + Novedades ===", max_tomo)
            tomo_range = range(1, max_tomo + 1)
            if not args.dry_run:
                stats = scrape_all_tomos(session, conn, tomo_range)
                for k in total_stats:
                    total_stats[k] += stats.get(k, 0)
                # Tambien novedades
                stats = scrape_novedades(session, conn)
                for k in total_stats:
                    total_stats[k] += stats.get(k, 0)
            else:
                log.info("Dry run: scrapearia tomos %d a %d + novedades", 1, max_tomo)

        elif args.update:
            start_tomo = max(1, max_tomo - 2)
            log.info("=== MODO UPDATE: Tomos %d a %d + Novedades ===", start_tomo, max_tomo)
            tomo_range = range(start_tomo, max_tomo + 1)
            if not args.dry_run:
                stats = scrape_all_tomos(session, conn, tomo_range)
                for k in total_stats:
                    total_stats[k] += stats.get(k, 0)
                stats = scrape_novedades(session, conn)
                for k in total_stats:
                    total_stats[k] += stats.get(k, 0)
            else:
                log.info("Dry run: scrapearia tomos %d a %d + novedades", start_tomo, max_tomo)

        elif args.tomo:
            log.info("=== MODO TOMO: Solo tomo %d ===", args.tomo)
            if not args.dry_run:
                stats = {"processed": 0, "inserted": 0, "errors": 0}
                scrape_tomo(session, conn, args.tomo, stats)
                total_stats = stats
            else:
                log.info("Dry run: scrapearia tomo %d", args.tomo)

        elif args.novedades:
            log.info("=== MODO NOVEDADES ===")
            if not args.dry_run:
                stats = scrape_novedades(session, conn)
                total_stats = stats
            else:
                log.info("Dry run: scrapearia novedades")

        elif args.range:
            match = re.match(r"(\d+)-(\d+)", args.range)
            if not match:
                log.error("Formato de rango invalido. Usar: --range DESDE-HASTA")
                sys.exit(1)
            desde = int(match.group(1))
            hasta = int(match.group(2))
            log.info("=== MODO RANGE: Tomos %d a %d ===", desde, hasta)
            tomo_range = range(desde, hasta + 1)
            if not args.dry_run:
                stats = scrape_all_tomos(session, conn, tomo_range)
                total_stats = stats
            else:
                log.info("Dry run: scrapearia tomos %d a %d", desde, hasta)

    except KeyboardInterrupt:
        log.warning("Interrumpido por el usuario.")
    except Exception as e:
        log.error("Error fatal: %s", e, exc_info=True)
    finally:
        elapsed = time.time() - start_time
        minutes = int(elapsed // 60)
        seconds = int(elapsed % 60)

        log.info("=" * 60)
        log.info("RESUMEN FINAL")
        log.info("  Tiempo: %dm %ds", minutes, seconds)
        log.info("  Procesados: %d", total_stats["processed"])
        log.info("  Insertados/Actualizados: %d", total_stats["inserted"])
        log.info("  Errores: %d", total_stats["errors"])
        log.info("=" * 60)

        if conn:
            conn.close()
            log.info("Conexion a PostgreSQL cerrada.")


if __name__ == "__main__":
    main()
