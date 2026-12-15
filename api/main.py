"""
FastAPI Search API for Argentine Jurisprudence Database.

Provides full-text search over PostgreSQL with Spanish unaccent support,
faceted filtering, pagination, and relevance scoring.
"""

import os
import math
import re
import logging
import time
from datetime import date
from typing import Optional

import asyncpg
import hashlib
from pathlib import Path
from fastapi import FastAPI, Query, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from contextlib import asynccontextmanager

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

DATABASE_URL = os.getenv("DATABASE_URL")
if not DATABASE_URL:
    raise RuntimeError(
        "DATABASE_URL env var is required. Set it in the deployment environment."
    )

POOL_MIN = int(os.getenv("POOL_MIN", "2"))
POOL_MAX = int(os.getenv("POOL_MAX", "10"))

logger = logging.getLogger("jurisprudencia_api")
logging.basicConfig(level=logging.INFO)

# ---------------------------------------------------------------------------
# App lifecycle — connection pool
# ---------------------------------------------------------------------------

pool: Optional[asyncpg.Pool] = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global pool
    logger.info("Creating connection pool...")
    pool = await asyncpg.create_pool(
        DATABASE_URL,
        min_size=POOL_MIN,
        max_size=POOL_MAX,
        command_timeout=60,
    )
    logger.info("Connection pool created.")

    # Re-label provincia-scoped fallos under the correct jurisdiccion so the
    # UI dropdown groups JUBA/SCBA under "Buenos Aires" instead of the generic
    # "Provincial" bucket. Idempotent: only touches rows still mislabeled.
    try:
        async with pool.acquire() as conn:
            n = await conn.execute(
                "UPDATE fallos SET jurisdiccion = 'Buenos Aires' "
                "WHERE fuente IN ('juba','scba') AND jurisdiccion = 'Provincial'"
            )
            if n and n != "UPDATE 0":
                logger.info("Backfill jurisdiccion JUBA/SCBA: %s", n)
                # Refresh planner statistics so count estimates reflect new distribution
                await conn.execute("ANALYZE fallos (jurisdiccion)")
    except Exception as e:
        logger.warning("Could not backfill jurisdiccion: %s", e)

    # Ensure voces_distinct materialized view exists (speeds up /api/voces autocomplete
    # from a full UNNEST scan to an indexed LIKE over ~10k distinct rows).
    try:
        async with pool.acquire() as conn:
            await conn.execute(
                """
                CREATE MATERIALIZED VIEW IF NOT EXISTS voces_distinct AS
                SELECT voz, COUNT(*)::int AS count
                FROM (SELECT UNNEST(voces) AS voz FROM fallos) s
                WHERE voz IS NOT NULL AND length(trim(voz)) > 0
                GROUP BY voz
                WITH DATA
                """
            )
            await conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_voces_distinct_voz ON voces_distinct (LOWER(voz) text_pattern_ops)"
            )
            await conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_voces_distinct_count ON voces_distinct (count DESC)"
            )
        logger.info("voces_distinct materialized view ensured.")
    except Exception as e:
        logger.warning("Could not ensure voces_distinct materialized view: %s", e)

    yield
    logger.info("Closing connection pool...")
    await pool.close()
    logger.info("Pool closed.")


app = FastAPI(
    title="Jurisprudencia Argentina API",
    description="Full-text search API for Argentine case law",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["GET"],
    allow_headers=["*"],
)
app.add_middleware(GZipMiddleware, minimum_size=1000)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

TABLE = "fallos"  # adjust if the actual table name differs

# Simple TTL cache for expensive endpoints
_cache = {}

def cached(key: str, ttl: int = 300):
    """Get cached value if fresh, else None. ttl in seconds."""
    entry = _cache.get(key)
    if entry and (time.time() - entry[1]) < ttl:
        return entry[0]
    return None

def set_cache(key: str, value):
    _cache[key] = (value, time.time())


def _row_to_dict(row: asyncpg.Record) -> dict:
    """Convert an asyncpg Record to a plain dict, handling date serialisation."""
    d = dict(row)
    for k, v in d.items():
        if isinstance(v, date):
            d[k] = v.isoformat()
    return d


async def _estimate_count(conn, where_clause: str, params: list) -> int:
    """
    Fast row-count estimation using EXPLAIN for filtered queries
    and pg_class for unfiltered. Never does a real COUNT(*) which
    would block for seconds on 1.4M rows.
    """
    import re as _re

    if not where_clause.strip():
        # No filters — use pg_class estimate (instant, <1ms)
        row = await conn.fetchrow(
            "SELECT reltuples::bigint AS est FROM pg_class WHERE relname = $1",
            TABLE,
        )
        if row and row["est"] and row["est"] > 0:
            return int(row["est"])

    # Filtered query — use EXPLAIN to get planner estimate (instant, <5ms)
    explain_sql = f"EXPLAIN SELECT 1 FROM {TABLE}"
    if where_clause:
        explain_sql += f" WHERE {where_clause}"
    try:
        rows = await conn.fetch(explain_sql, *params)
        if rows:
            plan_text = str(rows[0][0])
            m = _re.search(r'rows=(\d+)', plan_text)
            if m:
                return int(m.group(1))
    except Exception:
        pass

    return 0


# Upper bound for the exact COUNT(*) used by /api/search. If it is exceeded the
# endpoint falls back to the planner estimate (total_exact = False).
COUNT_TIMEOUT_MS = 2000


async def _exact_count(conn, where_clause: str, params: list) -> Optional[int]:
    """
    Exact COUNT(*) for a filtered query, bounded by a local statement_timeout.

    Returns None when the statement is cancelled by the timeout. The count runs
    inside its own transaction: on cancellation the context manager rolls it
    back, so the connection is idle again (and SET LOCAL is discarded) before
    the caller issues any further query on it.
    """
    try:
        async with conn.transaction():
            await conn.execute(
                f"SET LOCAL statement_timeout = '{int(COUNT_TIMEOUT_MS)}ms'"
            )
            return await conn.fetchval(
                f"SELECT COUNT(*) FROM {TABLE} WHERE {where_clause}", *params
            )
    except asyncpg.exceptions.QueryCanceledError:
        logger.warning(
            "Exact count exceeded %sms, falling back to planner estimate",
            COUNT_TIMEOUT_MS,
        )
        return None


# Search-result snippets (ts_headline). Computed only for the rows of the page,
# over at most HEADLINE_SOURCE_CHARS of each text, and bounded by a timeout:
# if it is exceeded the results are returned without `fragmento`.
HEADLINE_TIMEOUT_MS = 1500
HEADLINE_TIMEOUT_PER_ROW_MS = 40  # a 100-row page gets 4s
HEADLINE_SOURCE_CHARS = 60000
HEADLINE_OPTIONS = (
    "MaxFragments=2, MaxWords=35, MinWords=15, "
    'StartSel=«, StopSel=», FragmentDelimiter=" … "'
)
_WHITESPACE = re.compile(r"\s+")


async def _headlines(conn, query: str, ids: list[int]) -> dict[int, str]:
    """
    Map fallo id -> snippet of its text around the matched terms (marked «»).

    Uses the full text when present, otherwise the sumario. When the match is
    only in other fields (caratula, voces) the snippet is the start of the
    text, without marks. Snippets are optional: returns {} if they exceed the
    timeout or the database rejects them, instead of failing the search.
    """
    if not ids:
        return {}
    timeout_ms = max(HEADLINE_TIMEOUT_MS, HEADLINE_TIMEOUT_PER_ROW_MS * len(ids))
    sql = f"""
        SELECT id, ts_headline(
            'spanish_unaccent',
            LEFT(COALESCE(NULLIF(texto_completo, ''), sumario, ''), {int(HEADLINE_SOURCE_CHARS)}),
            websearch_to_tsquery('spanish_unaccent', $1),
            '{HEADLINE_OPTIONS}'
        ) AS fragmento
        FROM {TABLE} WHERE id = ANY($2::bigint[])
    """
    try:
        async with conn.transaction():
            await conn.execute(
                f"SET LOCAL statement_timeout = '{int(timeout_ms)}ms'"
            )
            rows = await conn.fetch(sql, query, ids)
    except asyncpg.exceptions.QueryCanceledError:
        logger.warning("Snippets exceeded %sms, returning results without them",
                       timeout_ms)
        return {}
    except asyncpg.exceptions.PostgresError as exc:
        logger.warning("Snippets failed (%s), returning results without them",
                       type(exc).__name__)
        return {}
    return {
        r["id"]: _WHITESPACE.sub(" ", r["fragmento"]).strip()
        for r in rows if r["fragmento"] and r["fragmento"].strip()
    }


async def _resolve_total(conn, where_clause: str, params: list) -> tuple[int, bool]:
    """
    Return (total, is_exact). Filtered queries get an exact COUNT(*) (the
    planner estimate is badly off for full-text queries); unfiltered queries
    and counts that hit COUNT_TIMEOUT_MS use the fast estimate.
    """
    if where_clause.strip():
        exact = await _exact_count(conn, where_clause, params)
        if exact is not None:
            return int(exact), True
    return await _estimate_count(conn, where_clause, params), False


def _build_ts_query_safe(raw: str) -> str:
    """
    Convert a user query string into a safe tsquery expression.
    We split on whitespace and join with & (AND) so multi-word queries work.
    Each token is wrapped in single quotes for plainto_tsquery-like safety,
    but we build it manually so we can use websearch_to_tsquery when available.
    """
    # We'll rely on PostgreSQL's websearch_to_tsquery which handles quoting
    # and operators naturally.  It is available since PG 11.
    return raw.strip()


# ---------------------------------------------------------------------------
# GET /api/search
# ---------------------------------------------------------------------------

@app.get("/api/search")
async def search(
    request: Request,
    q: Optional[str] = Query(None, description="Full-text search query"),
    jurisdiccion: Optional[str] = Query(None),
    materia: Optional[str] = Query(None),
    tribunal: Optional[str] = Query(None, description="Partial match with ILIKE"),
    fecha_desde: Optional[date] = Query(None),
    fecha_hasta: Optional[date] = Query(None),
    voces: Optional[str] = Query(None, description="Filter by voz/descriptor"),
    fuente: Optional[str] = Query(None),
    page: int = Query(1, ge=1),
    per_page: int = Query(20, ge=1, le=100),
    sort: str = Query("relevance", pattern="^(relevance|fecha_desc|fecha_asc)$"),
):
    # Cache key from query params (60s TTL for search results)
    cache_key = f"search:{request.url.query}"
    c = cached(cache_key, ttl=60)
    if c:
        return c

    conditions: list[str] = []
    params: list = []
    idx = 1  # $1, $2, ... parameter index

    # --- Full-text search ---------------------------------------------------
    has_fts = False
    if q and q.strip():
        has_fts = True
        conditions.append(
            f"tsv_busqueda @@ websearch_to_tsquery('spanish_unaccent', ${idx})"
        )
        params.append(q.strip())
        idx += 1

    # --- Exact filters ------------------------------------------------------
    if jurisdiccion:
        conditions.append(f"jurisdiccion = ${idx}")
        params.append(jurisdiccion)
        idx += 1

    if materia:
        conditions.append(f"materia = ${idx}")
        params.append(materia)
        idx += 1

    if tribunal:
        conditions.append(f"tribunal ILIKE ${idx}")
        params.append(f"%{tribunal}%")
        idx += 1

    if fecha_desde:
        conditions.append(f"fecha >= ${idx}")
        params.append(fecha_desde)
        idx += 1

    if fecha_hasta:
        conditions.append(f"fecha <= ${idx}")
        params.append(fecha_hasta)
        idx += 1

    if voces:
        # voces column is expected to be text[] — use array contains
        conditions.append(f"voces @> ARRAY[${idx}]::text[]")
        params.append(voces)
        idx += 1

    if fuente:
        conditions.append(f"fuente = ${idx}")
        params.append(fuente)
        idx += 1

    where_clause = " AND ".join(conditions) if conditions else ""

    # --- Sort ---------------------------------------------------------------
    if sort == "relevance" and has_fts:
        # We'll reference the ts_query again for ranking
        fts_param_idx = 1  # q is always the first param when has_fts
        order_by = f"ts_rank_cd(tsv_busqueda, websearch_to_tsquery('spanish_unaccent', ${fts_param_idx})) DESC, fecha DESC"
    elif sort == "fecha_asc":
        order_by = "fecha ASC NULLS LAST"
    else:
        # fecha_desc or relevance without FTS
        order_by = "fecha DESC NULLS LAST"

    # --- Build SELECT columns -----------------------------------------------
    # Snippets (`fragmento`) are added after the page is fetched; see _headlines.
    select_cols = "id, fuente, tribunal, jurisdiccion, materia, fecha, caratula, actor, demandado, magistrados, voces, url_original, LEFT(sumario, 500) AS sumario"

    if has_fts:
        fts_param_idx = 1
        rank_expr = f"ts_rank_cd(tsv_busqueda, websearch_to_tsquery('spanish_unaccent', ${fts_param_idx}))"
        select_cols += f", {rank_expr} AS relevance"
    else:
        select_cols += ", 0::float AS relevance"

    offset = (page - 1) * per_page

    data_sql = f"SELECT {select_cols} FROM {TABLE}"
    if where_clause:
        data_sql += f" WHERE {where_clause}"
    data_sql += f" ORDER BY {order_by} LIMIT ${idx} OFFSET ${idx + 1}"
    params_data = params + [per_page, offset]

    async with pool.acquire() as conn:
        total, total_exact = await _resolve_total(conn, where_clause, params)
        rows = await conn.fetch(data_sql, *params_data)
        snippets = (
            await _headlines(conn, q.strip(), [r["id"] for r in rows])
            if has_fts else {}
        )

        # --- Facets (aggregations) ------------------------------------------
        # Run lightweight facet queries only when result set is filtered
        facet_base = f"FROM {TABLE}"
        if where_clause:
            facet_base += f" WHERE {where_clause}"

        facets_sql = f"""
            SELECT
                'jurisdiccion' AS facet, jurisdiccion AS name, COUNT(*) AS count
            {facet_base} AND jurisdiccion IS NOT NULL
            GROUP BY jurisdiccion
            UNION ALL
            SELECT
                'materia', materia, COUNT(*)
            {facet_base} AND materia IS NOT NULL
            GROUP BY materia
            UNION ALL
            SELECT
                'fuente', fuente, COUNT(*)
            {facet_base} AND fuente IS NOT NULL
            GROUP BY fuente
        """ if where_clause else f"""
            SELECT
                'jurisdiccion' AS facet, jurisdiccion AS name, COUNT(*) AS count
            FROM {TABLE} WHERE jurisdiccion IS NOT NULL
            GROUP BY jurisdiccion
            UNION ALL
            SELECT
                'materia', materia, COUNT(*)
            FROM {TABLE} WHERE materia IS NOT NULL
            GROUP BY materia
            UNION ALL
            SELECT
                'fuente', fuente, COUNT(*)
            FROM {TABLE} WHERE fuente IS NOT NULL
            GROUP BY fuente
        """

        facet_rows = await conn.fetch(
            facets_sql, *params if where_clause else []
        )

    # Organise facets
    filters: dict = {"jurisdicciones": [], "materias": [], "fuentes": []}
    facet_map = {
        "jurisdiccion": "jurisdicciones",
        "materia": "materias",
        "fuente": "fuentes",
    }
    for fr in facet_rows:
        key = facet_map.get(fr["facet"])
        if key:
            filters[key].append({"name": fr["name"], "count": fr["count"]})

    # Sort facets by count desc
    for k in filters:
        filters[k].sort(key=lambda x: x["count"], reverse=True)

    results = [
        {**_row_to_dict(r), "fragmento": snippets.get(r["id"])} for r in rows
    ]

    response = {
        "total": total,
        "total_exact": total_exact,
        "page": page,
        "per_page": per_page,
        "pages": math.ceil(total / per_page) if total else 0,
        "results": results,
        "filters": filters,
    }
    # Don't cache a page whose snippets were dropped (timeout/error): retry them.
    if not (has_fts and rows and not snippets):
        set_cache(cache_key, response)
    return response


# ---------------------------------------------------------------------------
# GET /api/fallo/{id}
# ---------------------------------------------------------------------------

@app.get("/api/fallo/{fallo_id}")
async def get_fallo(fallo_id: int):
    async with pool.acquire() as conn:
        row = await conn.fetchrow(f"SELECT * FROM {TABLE} WHERE id = $1", fallo_id)
    if not row:
        raise HTTPException(status_code=404, detail="Fallo not found")
    result = _row_to_dict(row)

    # If no texto_completo and we have a uuid_saij, try to fetch from SAIJ on-demand
    if (not result.get("texto_completo")) and result.get("uuid_saij"):
        try:
            import httpx
            saij_url = f"https://www.saij.gob.ar/view-document?guid={result['uuid_saij']}"
            async with httpx.AsyncClient(timeout=10, headers={"User-Agent": "Mozilla/5.0"}) as client:
                resp = await client.get(saij_url)
                if resp.status_code == 200:
                    import json as _json
                    raw = resp.json()
                    data_str = raw.get("data", "")
                    if isinstance(data_str, str) and data_str:
                        doc = _json.loads(data_str)
                    elif isinstance(data_str, dict):
                        doc = data_str
                    else:
                        doc = None
                    if doc:
                        content = doc.get("document", {}).get("content", {})
                        texto = content.get("texto")
                        if texto and isinstance(texto, str) and len(texto) > 50:
                            result["texto_completo"] = texto
                            # Save to DB for next time
                            async with pool.acquire() as conn2:
                                await conn2.execute(
                                    f"UPDATE {TABLE} SET texto_completo = $1 WHERE id = $2",
                                    texto, fallo_id
                                )
        except Exception as e:
            logger.debug("SAIJ fetch failed for %s: %s", result.get("uuid_saij"), e)

    return result


# ---------------------------------------------------------------------------
# GET /api/stats
# ---------------------------------------------------------------------------

@app.get("/api/stats")
async def stats():
    c = cached("stats", ttl=300)
    if c:
        return c

    async with pool.acquire() as conn:
        total = await conn.fetchval(f"SELECT COUNT(*) FROM {TABLE}")

        by_fuente = await conn.fetch(
            f"SELECT fuente, COUNT(*) AS count FROM {TABLE} "
            f"WHERE fuente IS NOT NULL GROUP BY fuente ORDER BY count DESC"
        )
        by_jurisdiccion = await conn.fetch(
            f"SELECT jurisdiccion, COUNT(*) AS count FROM {TABLE} "
            f"WHERE jurisdiccion IS NOT NULL GROUP BY jurisdiccion ORDER BY count DESC"
        )
        by_materia = await conn.fetch(
            f"SELECT materia, COUNT(*) AS count FROM {TABLE} "
            f"WHERE materia IS NOT NULL GROUP BY materia ORDER BY count DESC"
        )
        date_range = await conn.fetchrow(
            f"SELECT MIN(fecha) AS min_fecha, MAX(fecha) AS max_fecha FROM {TABLE}"
        )

    result = {
        "total": total,
        "by_fuente": [dict(r) for r in by_fuente],
        "by_jurisdiccion": [dict(r) for r in by_jurisdiccion],
        "by_materia": [dict(r) for r in by_materia],
        "date_range": {
            "min": date_range["min_fecha"].isoformat() if date_range["min_fecha"] else None,
            "max": date_range["max_fecha"].isoformat() if date_range["max_fecha"] else None,
        },
    }
    set_cache("stats", result)
    return result


# ---------------------------------------------------------------------------
# GET /api/voces
# ---------------------------------------------------------------------------

@app.get("/api/voces")
async def voces_autocomplete(
    q: str = Query(..., min_length=2, description="Partial match for autocomplete"),
):
    """
    Autocomplete for voces/descriptores.
    Uses materialized view voces_distinct for instant results.
    Falls back to full UNNEST if materialized view doesn't exist.
    """
    async with pool.acquire() as conn:
        try:
            # Fast path: use pre-computed materialized view
            rows = await conn.fetch(
                """
                SELECT voz, count
                FROM voces_distinct
                WHERE LOWER(voz) LIKE LOWER($1)
                ORDER BY count DESC
                LIMIT 20
                """,
                f"%{q}%",
            )
        except Exception:
            # Fallback: full table scan (slow but works without materialized view)
            rows = await conn.fetch(
                f"""
                SELECT voz, COUNT(*) AS count
                FROM (SELECT UNNEST(voces) AS voz FROM {TABLE}) sub
                WHERE voz ILIKE $1
                GROUP BY voz ORDER BY count DESC LIMIT 20
                """,
                f"%{q}%",
            )
    return [{"voz": r["voz"], "count": r["count"]} for r in rows]


# ---------------------------------------------------------------------------
# GET /api/filters
# ---------------------------------------------------------------------------

@app.get("/api/filters")
async def get_filters():
    """Return all distinct filter values available in the database."""
    c = cached("filters", ttl=600)
    if c:
        return c

    async with pool.acquire() as conn:
        jurisdicciones = await conn.fetch(
            f"SELECT DISTINCT jurisdiccion FROM {TABLE} "
            f"WHERE jurisdiccion IS NOT NULL ORDER BY jurisdiccion"
        )
        materias = await conn.fetch(
            f"SELECT DISTINCT materia FROM {TABLE} "
            f"WHERE materia IS NOT NULL ORDER BY materia"
        )
        tribunales = await conn.fetch(
            f"SELECT DISTINCT tribunal FROM {TABLE} "
            f"WHERE tribunal IS NOT NULL ORDER BY tribunal LIMIT 500"
        )
        fuentes = await conn.fetch(
            f"SELECT DISTINCT fuente FROM {TABLE} "
            f"WHERE fuente IS NOT NULL ORDER BY fuente"
        )

    result = {
        "jurisdicciones": [r["jurisdiccion"] for r in jurisdicciones],
        "materias": [r["materia"] for r in materias],
        "tribunales": [r["tribunal"] for r in tribunales],
        "fuentes": [r["fuente"] for r in fuentes],
    }
    set_cache("filters", result)
    return result


# ---------------------------------------------------------------------------
# Health check
# ---------------------------------------------------------------------------

@app.get("/health")
async def health():
    try:
        async with pool.acquire() as conn:
            await conn.fetchval("SELECT 1")
        return {"status": "ok"}
    except Exception as e:
        raise HTTPException(status_code=503, detail=str(e))


# ---------------------------------------------------------------------------
# Frontend — serve index.html at root
# ---------------------------------------------------------------------------

FRONTEND_DIR = Path(__file__).parent / "frontend"


@app.get("/")
async def serve_frontend():
    index = FRONTEND_DIR / "index.html"
    if index.exists():
        return FileResponse(index, media_type="text/html")
    return {"message": "JurisArgentina API", "docs": "/docs"}
