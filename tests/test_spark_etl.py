"""Testet e procesimit me Spark: pastrimi, refuzimi, deduplikimi, agregimi, ETL i plotë.

Kërkojnë Java 17/21. Nëse Spark-u nuk niset, testet anashkalohen (CI i ekzekuton).
"""

from __future__ import annotations

import csv

import pytest
from sqlalchemy import func, select

from rentks.datagen import COLUMNS, generate, write_csv

pyspark = pytest.importorskip("pyspark")


@pytest.fixture(scope="module")
def spark():
    from rentks.config import get_settings
    from rentks.etl.spark_batch import build_spark

    try:
        session = build_spark(get_settings())
        session.range(1).count()
    except Exception as exc:  # p.sh. mungon Java ose versioni nuk mbështetet
        pytest.skip(f"Spark nuk mund të niset: {exc.__class__.__name__}")
    yield session
    session.stop()


def row(**overrides) -> tuple:
    base = {"source": "PortaliA", "external_id": "A1", "city": "Prishtinë", "neighborhood": "Qendër",
            "area_m2": "60", "rooms": "2", "floor": "3", "furnished": "po", "price_eur": "450",
            "published_date": "2025-03-15"}
    base.update(overrides)
    return tuple(base[c] for c in COLUMNS)


RAW = [
    row(),                                                         # i vlefshëm
    row(external_id="A2", price_eur="450 €"),                      # riparohet: "450 €" -> 450
    row(external_id="A3", published_date="15/03/2025"),            # riparohet: format tjetër date
    row(external_id="A4", city="PRISHTINA", neighborhood="ulpianë"),  # normalizohet
    row(external_id="A5", price_eur=""),                           # refuzohet: çmimi mungon
    row(external_id="A6", city="Beograd"),                         # refuzohet: qytet i panjohur
    row(external_id="A7", price_eur="-450"),                       # refuzohet: çmimi jashtë kufijve
    row(external_id="A8", area_m2="4000"),                         # refuzohet: sipërfaqja
    row(external_id="A9", furnished="ndoshta"),                    # refuzohet: mobilimi
    row(external_id="A10", published_date="2031-02-30"),           # refuzohet: data
    row(external_id="A11", area_m2="20", price_eur="1500"),        # refuzohet: 75 €/m²
    row(),                                                         # dublikatë e A1
]


@pytest.fixture(scope="module")
def processed(spark):
    from pyspark.sql import types as T

    from rentks.etl.spark_batch import deduplicate, normalize, split_valid_rejected

    schema = T.StructType([T.StructField(c, T.StringType()) for c in COLUMNS])
    valid, rejected = split_valid_rejected(normalize(spark.createDataFrame(RAW, schema)))
    return valid.collect(), deduplicate(valid).collect(), rejected.collect()


def test_valid_and_repaired_rows(processed):
    valid, deduped, _ = processed
    by_id = {r["external_id"]: r for r in deduped}
    assert set(by_id) == {"A1", "A2", "A3", "A4"}
    assert by_id["A2"]["price_eur"] == 450.0
    assert str(by_id["A3"]["published_date"]) == "2025-03-15"
    assert by_id["A4"]["city"] == "Prishtinë" and by_id["A4"]["neighborhood"] == "Ulpianë"
    assert by_id["A1"]["furnished"] is True


def test_rejection_reasons(processed):
    _, _, rejected = processed
    reasons = sorted(r["reason"] for r in rejected)
    assert len(rejected) == 7
    assert "çmimi mungon ose nuk është numër" in reasons
    assert "qytet i panjohur" in reasons
    assert "çmimi jashtë kufijve" in reasons
    assert "sipërfaqja jashtë kufijve" in reasons
    assert "vlerë e pavlefshme për mobilimin" in reasons
    assert "data e pavlefshme" in reasons
    assert "çmimi për m² jashtë kufijve" in reasons


def test_deduplication(processed):
    valid, deduped, _ = processed
    assert len(valid) == 5 and len(deduped) == 4  # A1 dy herë -> një herë


def test_aggregation(spark):
    from rentks.etl.spark_batch import aggregate_city_month

    df = spark.createDataFrame(
        [("Prizren", "2025-01-10", 300.0, 60.0), ("Prizren", "2025-01-20", 500.0, 100.0),
         ("Prizren", "2025-02-01", 400.0, 80.0)],
        "city string, published_date string, price_eur double, area_m2 double",
    ).selectExpr("city", "to_date(published_date) AS published_date", "price_eur", "area_m2")
    rows = {r["month"]: r for r in aggregate_city_month(df).collect()}
    assert rows["2025-01"]["listings_count"] == 2
    assert rows["2025-01"]["avg_price"] == 400.0
    assert rows["2025-01"]["avg_price_m2"] == 5.0
    assert rows["2025-02"]["listings_count"] == 1


def test_full_etl_run_is_idempotent(spark, tmp_dir):
    from rentks.db import session_scope
    from rentks.etl.spark_batch import run
    from rentks.models import CityMonthStat, EtlRun, Listing

    rows = generate(300, seed=99)
    for r in rows:  # ID unike, që të mos përplasen me të dhënat e conftest
        r["external_id"] = "E" + r["external_id"]
    path = write_csv(rows, tmp_dir / "etl" / "batch.csv")
    with path.open(encoding="utf-8") as fh:
        n_rows = sum(1 for _ in csv.DictReader(fh))

    with session_scope() as s:
        before = s.scalar(select(func.count(Listing.id)))
    first = run(str(path.parent))
    assert first["rows_read"] == n_rows
    assert first["rows_valid"] + first["rows_rejected"] + first["rows_duplicate"] == n_rows
    assert first["rows_inserted"] == first["rows_valid"] > 0

    second = run(str(path.parent))
    assert second["rows_inserted"] == 0  # ri-ekzekutimi nuk krijon dublikata

    with session_scope() as s:
        assert s.scalar(select(func.count(Listing.id))) == before + first["rows_inserted"]
        assert s.scalar(select(func.count(CityMonthStat.id))) > 0
        assert s.scalar(select(func.count(EtlRun.id)).where(EtlRun.kind == "batch-spark")) >= 2
