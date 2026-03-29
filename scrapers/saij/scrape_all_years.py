#!/usr/bin/env python3
"""
SAIJ Full Historical Scraper
=============================
Launches scraper_saij.py with date ranges by year to bypass
the 100K result cap in SAIJ's search API.

Scrapes year by year from 1864 to 2026.

Usage:
  python scrape_all_years.py
  python scrape_all_years.py --start-year 1990
  python scrape_all_years.py --start-year 2000 --end-year 2010
"""

import argparse
import json
import logging
import sys
import time
from datetime import datetime

import psycopg2
import requests

# Import from the main scraper
sys.path.insert(0, ".")
from scraper_saij import (
    DB_CONFIG,
    FACET_BASE,
    get_connection,
    get_session,
    get_total_results,
    scrape_facet,
    create_import_stat,
    update_import_stat,
    REQUEST_DELAY,
    _session_reset,
    log,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)


def get_year_facet(year: int) -> str:
    return f"{FACET_BASE}|Fecha/{year}"


def get_month_facet(year: int, month: int) -> str:
    return f"{FACET_BASE}|Fecha/{year}/{month:02d}"


def scrape_with_retry(facet, conn, fetch_detail=False, max_retries=5):
    """Scrape a facet with retry on failure (handles SAIJ 503s)."""
    for attempt in range(1, max_retries + 1):
        try:
            return scrape_facet(facet, conn, fetch_detail=fetch_detail)
        except Exception as exc:
            if attempt == max_retries:
                log.error("Failed after %d attempts for facet %s: %s", max_retries, facet, exc)
                return 0, 0, 1
            wait = min(30 * (2 ** (attempt - 1)), 300)  # 30s, 60s, 120s, 240s, 300s
            log.warning(
                "Facet %s failed (attempt %d/%d): %s -- waiting %ds before retry",
                facet, attempt, max_retries, exc, wait,
            )
            _session_reset()
            time.sleep(wait)
    return 0, 0, 1


def scan_years_with_retry(start_year, end_year):
    """Scan year totals with retry on SAIJ downtime."""
    year_plan = []
    grand_total = 0

    for year in range(start_year, end_year + 1):
        facet = get_year_facet(year)
        for attempt in range(1, 6):
            try:
                total = get_total_results(facet)
                break
            except Exception as exc:
                if attempt == 5:
                    log.error("Cannot get total for year %d after 5 attempts: %s", year, exc)
                    total = 0
                    break
                wait = 30 * attempt
                log.warning("Year %d scan failed (attempt %d): %s -- waiting %ds", year, attempt, exc, wait)
                _session_reset()
                time.sleep(wait)

        if total > 0:
            year_plan.append((year, total))
            grand_total += total
            log.info("  %d: %s records%s", year, f"{total:,}",
                     " (>100K, will split by month)" if total >= 100000 else "")
        time.sleep(REQUEST_DELAY * 0.5)

    return year_plan, grand_total


def main():
    parser = argparse.ArgumentParser(description="Scrape SAIJ by year ranges")
    parser.add_argument("--start-year", type=int, default=1864,
                        help="First year to scrape (default: 1864)")
    parser.add_argument("--end-year", type=int, default=None,
                        help="Last year to scrape (default: current year)")
    parser.add_argument("--fetch-detail", action="store_true",
                        help="Also fetch full doc detail (slower)")
    args = parser.parse_args()

    end_year = args.end_year or datetime.now().year

    log.info("=" * 60)
    log.info("SAIJ Historical Scraper: years %d to %d", args.start_year, end_year)
    log.info("=" * 60)

    # Connect to DB
    conn = get_connection()

    # Scan all years to get counts
    log.info("Scanning year totals...")
    year_plan, grand_total = scan_years_with_retry(args.start_year, end_year)

    log.info("Grand total: %s records across %d years", f"{grand_total:,}", len(year_plan))

    # Create import stat
    stat_id = create_import_stat(
        conn, "full-by-year",
        f"{args.start_year}/01",
        f"{end_year}/12"
    )

    total_fetched = 0
    total_upserted = 0
    total_errors = 0
    start_time = time.time()

    for year, year_total in year_plan:
        log.info("-" * 40)
        log.info("Year %d: %s records", year, f"{year_total:,}")

        if year_total >= 99000:
            # Year has too many records, split by month
            log.info("  Splitting year %d by month...", year)
            for month in range(1, 13):
                month_facet = get_month_facet(year, month)
                for attempt in range(1, 4):
                    try:
                        month_total = get_total_results(month_facet)
                        break
                    except Exception:
                        _session_reset()
                        time.sleep(30 * attempt)
                        month_total = 0

                if month_total == 0:
                    continue
                log.info("  %d/%02d: %s records", year, month, f"{month_total:,}")

                f, u, e = scrape_with_retry(month_facet, conn, fetch_detail=args.fetch_detail)
                total_fetched += f
                total_upserted += u
                total_errors += e

                elapsed = time.time() - start_time
                rate = total_fetched / elapsed if elapsed > 0 else 0
                log.info("  Progress: %s fetched, %s upserted, %s errors (%.1f rec/s)",
                         f"{total_fetched:,}", f"{total_upserted:,}",
                         f"{total_errors:,}", rate)
        else:
            year_facet = get_year_facet(year)
            f, u, e = scrape_with_retry(year_facet, conn, fetch_detail=args.fetch_detail)
            total_fetched += f
            total_upserted += u
            total_errors += e

            elapsed = time.time() - start_time
            rate = total_fetched / elapsed if elapsed > 0 else 0
            log.info("  Progress: %s fetched, %s upserted, %s errors (%.1f rec/s)",
                     f"{total_fetched:,}", f"{total_upserted:,}",
                     f"{total_errors:,}", rate)

    # Finalize
    update_import_stat(conn, stat_id, total_fetched, total_upserted, total_errors)

    elapsed = time.time() - start_time
    log.info("=" * 60)
    log.info("Historical scrape complete in %.1f minutes", elapsed / 60)
    log.info("  Fetched:  %s", f"{total_fetched:,}")
    log.info("  Upserted: %s", f"{total_upserted:,}")
    log.info("  Errors:   %s", f"{total_errors:,}")
    log.info("=" * 60)

    conn.close()
    return 0 if total_errors == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
