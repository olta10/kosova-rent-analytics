"""Matje reale të performancës (kërkesa 2.7). Rezultatet: docs/evidence/benchmark.json

1. Pyetja përfaqësuese (çmimi mesatar sipas lagjes, në një qytet, 12 muajt e fundit)
   me indeksin ix_listings_neighborhood_date dhe pa të -> plani i ekzekutimit + kohët.
2. Endpoint-i /stats/cities me cache (HIT) dhe pa cache (MISS).
3. Kohëzgjatja e ekzekutimit të fundit të Spark ETL (nga etl_runs).
"""

from __future__ import annotations

import json
import platform
import statistics
import time
from datetime import date, datetime, timedelta
from pathlib import Path

from sqlalchemy import desc, select, text

from rentks.db import get_engine, session_scope
from rentks.models import EtlRun

QUERY = """
    SELECT n.name, COUNT(*) AS cnt, AVG(l.price_eur) AS avg_price
    FROM listings l
    JOIN neighborhoods n ON n.id = l.neighborhood_id
    JOIN cities c ON c.id = n.city_id
    WHERE c.name = :city AND l.published_date >= :since AND l.rooms = :rooms
    GROUP BY n.name
"""
INDEX_NAME = "ix_listings_neighborhood_date"
INDEX_DDL = f"CREATE INDEX {INDEX_NAME} ON listings (neighborhood_id, published_date)"


def _timings(fn, runs: int) -> dict:
    fn()  # ngrohje (cache e DB-së)
    samples = []
    for _ in range(runs):
        t0 = time.perf_counter()
        fn()
        samples.append((time.perf_counter() - t0) * 1000)
    samples.sort()
    return {"runs": runs, "median_ms": round(statistics.median(samples), 3),
            "p95_ms": round(samples[int(0.95 * (runs - 1))], 3), "min_ms": round(samples[0], 3)}


def _plan(conn, params, label: str) -> list[str]:
    # komenti unik shmang ripërdorimin e një plani të ruajtur në cache nga driver-i
    sql = f"/* {label} */ {QUERY}"
    if conn.dialect.name == "sqlite":
        return [str(r[-1]) for r in conn.execute(text("EXPLAIN QUERY PLAN " + sql), params)]
    return [r[0] for r in conn.execute(text("EXPLAIN ANALYZE " + sql), params)]


def bench_index(runs: int) -> dict:
    params = {"city": "Prishtinë", "since": date.today() - timedelta(days=365), "rooms": 2}
    engine = get_engine()
    result = {}
    with engine.begin() as conn:
        result["with_index"] = _timings(lambda: conn.execute(text(QUERY), params).all(), runs)
        result["with_index"]["plan"] = _plan(conn, params, "with_index")
        conn.execute(text(f"DROP INDEX {INDEX_NAME}"))
        try:
            result["without_index"] = _timings(lambda: conn.execute(text(QUERY), params).all(), runs)
            result["without_index"]["plan"] = _plan(conn, params, "without_index")
        finally:
            conn.execute(text(INDEX_DDL))
        result["rows_in_listings"] = conn.execute(text("SELECT COUNT(*) FROM listings")).scalar()
    return result


def bench_cache(runs: int) -> dict:
    from fastapi.testclient import TestClient

    from rentks.api.deps import stats_cache
    from rentks.api.main import app
    from rentks.security import create_access_token

    headers = {"Authorization": f"Bearer {create_access_token('benchmark', 'viewer')}"}
    # përdorues virtual vetëm për matje: krijohet nëse mungon
    from rentks.models import User
    from rentks.security import hash_password
    with session_scope() as s:
        if s.scalar(select(User).where(User.username == "benchmark")) is None:
            s.add(User(username="benchmark", password_hash=hash_password(datetime.now().isoformat()), role="viewer"))

    with TestClient(app) as client:
        def miss():
            stats_cache.clear()
            assert client.get("/stats/cities", headers=headers).headers["X-Cache"] == "MISS"

        def hit():
            assert client.get("/stats/cities", headers=headers).headers["X-Cache"] == "HIT"

        return {"no_cache": _timings(miss, runs), "cache_hit": _timings(hit, runs)}


def main(runs: int = 30) -> dict:
    report = {
        "measured_at": datetime.now().isoformat(timespec="seconds"),
        "database": get_engine().dialect.name,
        "machine": f"{platform.system()} {platform.release()} / Python {platform.python_version()}",
        "index_query": bench_index(runs),
        "api_cache": bench_cache(runs),
    }
    with session_scope() as s:
        run = s.scalar(select(EtlRun).where(EtlRun.kind == "batch-spark", EtlRun.status == "success")
                       .order_by(desc(EtlRun.id)).limit(1))
        if run:
            report["last_spark_etl"] = {"duration_ms": run.duration_ms, "rows_read": run.rows_read,
                                        "rows_per_second": round(run.rows_read / max(run.duration_ms, 1) * 1000)}
    out = Path("docs/evidence") / f"benchmark_{report['database']}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str), encoding="utf-8")

    iq, ac = report["index_query"], report["api_cache"]
    print(f"DB: {report['database']}  | rreshta në listings: {iq['rows_in_listings']}")
    print(f"Pyetja me indeks:    mediana {iq['with_index']['median_ms']} ms  (p95 {iq['with_index']['p95_ms']})")
    print(f"Pyetja pa indeks:    mediana {iq['without_index']['median_ms']} ms  (p95 {iq['without_index']['p95_ms']})")
    print(f"API pa cache (MISS): mediana {ac['no_cache']['median_ms']} ms")
    print(f"API me cache (HIT):  mediana {ac['cache_hit']['median_ms']} ms")
    if "last_spark_etl" in report:
        print(f"Spark ETL i fundit:  {report['last_spark_etl']}")
    print(f"Raporti: {out}")
    return report
