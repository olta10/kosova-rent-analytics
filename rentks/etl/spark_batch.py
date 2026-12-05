"""Procesimi në grupe (batch) me Apache Spark - modeli ELT.

Rrjedha:
  1. EXTRACT   - lexon të gjitha CSV-të nga data/raw (çdo kolonë si tekst)
  2. TRANSFORM - pastron, normalizon, validon (me arsye refuzimi), deduplikon
  3. LOAD      - shkruan rreshtat e vlefshëm në stg_listings (JDBC në PostgreSQL)
  4. MERGE     - SQL idempotent: stg_listings -> sources/neighborhoods/listings
  5. AGGREGATE - Spark lexon TË GJITHA shpalljet nga DB dhe llogarit statistikat
                 mujore për qytet -> city_month_stats
  6. AUDIT     - ruan të refuzuarat dhe metrikat e ekzekutimit në etl_runs

Ekzekutimi:  python -m rentks.etl.spark_batch [--input data/raw]
"""

from __future__ import annotations

import argparse
import csv
import logging
import os
import sys
from datetime import datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T
from sqlalchemy import delete, select
from sqlalchemy.engine import make_url

from rentks.catalog import (
    AREA_MAX,
    AREA_MIN,
    CITY_ALIASES,
    FALSE_VALUES,
    FLOOR_MAX,
    FLOOR_MIN,
    MIN_PUBLISHED,
    NEIGHBORHOOD_ALIASES,
    PRICE_M2_MAX,
    PRICE_M2_MIN,
    PRICE_MAX,
    PRICE_MIN,
    ROOMS_MAX,
    ROOMS_MIN,
    TRUE_VALUES,
)
from rentks.config import Settings, get_settings
from rentks.datagen import COLUMNS as RAW_COLUMNS
from rentks.db import get_engine, init_db, session_scope
from rentks.loader import merge_staging, record_rejected, record_run
from rentks.models import City, CityMonthStat, RejectedRecord

log = logging.getLogger("rentks.etl")

CLEAN_COLUMNS = [
    "source", "external_id", "city", "neighborhood", "area_m2", "rooms",
    "floor", "furnished", "price_eur", "published_date",
]
ACCENTS_FROM, ACCENTS_TO = "ëËçÇ", "eEcC"


def build_spark(settings: Settings) -> SparkSession:
    # Worker-at Python të Spark-ut duhet të përdorin të njëjtin interpretues (venv)
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    builder = (
        SparkSession.builder.appName("rentks-batch-etl")
        .master(settings.spark_master)
        .config("spark.sql.ansi.enabled", "false")  # vlerat e pavlefshme -> NULL, jo përjashtim
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if settings.spark_jars:
        builder = builder.config("spark.jars", settings.spark_jars)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ---------------------------------------------------------------- EXTRACT
def csv_files(path: str) -> list[Path]:
    p = Path(path)
    files = sorted(p.glob("*.csv")) if p.is_dir() else [p]
    if not files or not all(f.exists() for f in files):
        raise FileNotFoundError(f"Nuk u gjet asnjë CSV në {path}")
    return files


def read_raw(spark: SparkSession, path: str) -> DataFrame:
    schema = T.StructType([T.StructField(c, T.StringType(), True) for c in RAW_COLUMNS])
    files = csv_files(path)
    if os.name == "nt":
        # Në Windows, lexuesi i skedarëve i Hadoop-it kërkon winutils.exe/hadoop.dll.
        # Për zhvillim lokal e lexojmë CSV-në me Python dhe ia japim Spark-ut;
        # të gjitha transformimet mbeten në Spark. Në Docker/Linux përdoret lexuesi nativ.
        rows = []
        for f in files:
            with f.open(encoding="utf-8", newline="") as fh:
                rows += [tuple(r.get(c) for c in RAW_COLUMNS) for r in csv.DictReader(fh)]
        return spark.createDataFrame(rows, schema)
    return spark.read.csv([str(f) for f in files], header=True, schema=schema, encoding="UTF-8",
                          mode="PERMISSIVE")


# -------------------------------------------------------------- TRANSFORM
def _map(mapping: dict[str, str]):
    return F.create_map(*[F.lit(x) for kv in mapping.items() for x in kv])


def _blank_to_null(col: str):
    trimmed = F.trim(F.col(col))
    return F.when(trimmed == "", None).otherwise(trimmed)


def _accent_key(col):
    return F.lower(F.translate(F.regexp_replace(col, r"\s+", " "), ACCENTS_FROM, ACCENTS_TO))


def normalize(raw: DataFrame) -> DataFrame:
    """Konverton tipet dhe normalizon vlerat. Ruajmë kolonat origjinale si raw_*."""
    df = raw.select(*[_blank_to_null(c).alias(f"raw_{c}") for c in RAW_COLUMNS])

    city = _map(CITY_ALIASES)[_accent_key(F.col("raw_city"))]
    nb_clean = F.regexp_replace(F.col("raw_neighborhood"), r"\s+", " ")
    nb_key = F.concat(city, F.lit("|"), _accent_key(nb_clean))
    furnished_raw = F.lower(F.col("raw_furnished"))

    return df.select(
        "*",
        F.col("raw_source").alias("source"),
        F.col("raw_external_id").alias("external_id"),
        city.alias("city"),
        F.coalesce(_map(NEIGHBORHOOD_ALIASES)[nb_key], nb_clean).alias("neighborhood"),
        F.col("raw_area_m2").cast("double").alias("area_m2"),
        F.col("raw_rooms").cast("int").alias("rooms"),
        F.col("raw_floor").cast("int").alias("floor"),
        F.when(furnished_raw.isin(*TRUE_VALUES), True)
        .when(furnished_raw.isin(*FALSE_VALUES), False)
        .alias("furnished"),
        # "450 €" -> 450.0 ; heq çdo karakter jo-numerik përveç pikës dhe minusit
        F.regexp_replace(F.col("raw_price_eur"), r"[^0-9.\-]", "").cast("double").alias("price_eur"),
        F.coalesce(
            F.to_date("raw_published_date", "yyyy-MM-dd"),
            F.to_date("raw_published_date", "dd/MM/yyyy"),
        ).alias("published_date"),
    )


def reject_reason(df: DataFrame):
    """Shprehja që kthen arsyen e parë të refuzimit, ose NULL nëse rreshti është i vlefshëm."""
    c = F.col
    return (
        F.when(c("source").isNull(), "burimi mungon")
        .when(c("external_id").isNull(), "external_id mungon")
        .when(c("raw_city").isNull(), "qyteti mungon")
        .when(c("city").isNull(), "qytet i panjohur")
        .when(c("neighborhood").isNull(), "lagjja mungon")
        .when(c("area_m2").isNull(), "sipërfaqja mungon ose nuk është numër")
        .when(~c("area_m2").between(AREA_MIN, AREA_MAX), "sipërfaqja jashtë kufijve")
        .when(c("rooms").isNull() | ~c("rooms").between(ROOMS_MIN, ROOMS_MAX), "numri i dhomave i pavlefshëm")
        .when(c("floor").isNotNull() & ~c("floor").between(FLOOR_MIN, FLOOR_MAX), "kati jashtë kufijve")
        .when(c("furnished").isNull(), "vlerë e pavlefshme për mobilimin")
        .when(c("price_eur").isNull(), "çmimi mungon ose nuk është numër")
        .when(~c("price_eur").between(PRICE_MIN, PRICE_MAX), "çmimi jashtë kufijve")
        .when(c("published_date").isNull(), "data e pavlefshme")
        .when(
            (c("published_date") < F.lit(MIN_PUBLISHED).cast("date"))
            | (c("published_date") > F.current_date()),
            "data jashtë intervalit",
        )
        .when(
            ~(c("price_eur") / c("area_m2")).between(PRICE_M2_MIN, PRICE_M2_MAX),
            "çmimi për m² jashtë kufijve",
        )
    )


def split_valid_rejected(normalized: DataFrame) -> tuple[DataFrame, DataFrame]:
    flagged = normalized.withColumn("reason", reject_reason(normalized))
    valid = flagged.where(F.col("reason").isNull()).select(*CLEAN_COLUMNS)
    raw_struct = F.struct(*[F.col(f"raw_{c}").alias(c) for c in RAW_COLUMNS])
    rejected = flagged.where(F.col("reason").isNotNull()).select(
        F.to_json(raw_struct).alias("raw_payload"), "reason"
    )
    return valid, rejected


def deduplicate(valid: DataFrame) -> DataFrame:
    """Një shpallje identifikohet nga (source, external_id); mbahet versioni më i ri."""
    w = Window.partitionBy("source", "external_id").orderBy(F.col("published_date").desc())
    return valid.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def aggregate_city_month(listings: DataFrame) -> DataFrame:
    return (
        listings.withColumn("month", F.date_format("published_date", "yyyy-MM"))
        .groupBy("city", "month")
        .agg(
            F.count("*").alias("listings_count"),
            F.round(F.avg("price_eur"), 2).alias("avg_price"),
            F.percentile_approx("price_eur", 0.5).cast("double").alias("median_price"),
            F.round(F.avg(F.col("price_eur") / F.col("area_m2")), 2).alias("avg_price_m2"),
            F.min("price_eur").alias("min_price"),
            F.max("price_eur").alias("max_price"),
        )
        .orderBy("city", "month")
    )


# ------------------------------------------------------------------- LOAD
def _jdbc_options(database_url: str) -> dict[str, str]:
    url = make_url(database_url)
    return {
        "url": f"jdbc:postgresql://{url.host}:{url.port or 5432}/{url.database}",
        "user": url.username or "",
        "password": url.password or "",
        "driver": "org.postgresql.Driver",
    }


def write_staging(df: DataFrame, settings: Settings) -> None:
    if settings.database_url.startswith("postgresql"):
        # Shkrim paralel nga ekzekutorët e Spark-ut drejt PostgreSQL
        (
            df.write.format("jdbc")
            .options(**_jdbc_options(settings.database_url))
            .option("dbtable", "stg_listings")
            .option("truncate", "true")
            .option("batchsize", "5000")
            .mode("overwrite")
            .save()
        )
        return
    # SQLite (mjedisi lokal pa Docker): s'ka driver JDBC, kalojmë përmes driver-it Python
    pdf = df.toPandas()
    with get_engine().begin() as conn:
        conn.exec_driver_sql("DELETE FROM stg_listings")
        pdf.to_sql("stg_listings", conn, if_exists="append", index=False)


LISTINGS_QUERY = """
    SELECT c.name AS city, l.published_date, l.price_eur, l.area_m2
    FROM listings l
    JOIN neighborhoods n ON n.id = l.neighborhood_id
    JOIN cities c ON c.id = n.city_id
"""


def read_listings(spark: SparkSession, settings: Settings) -> DataFrame:
    if settings.database_url.startswith("postgresql"):
        return (
            spark.read.format("jdbc")
            .options(**_jdbc_options(settings.database_url))
            .option("query", LISTINGS_QUERY)
            .load()
        )
    import pandas as pd

    with get_engine().connect() as conn:
        pdf = pd.read_sql(LISTINGS_QUERY, conn, parse_dates=["published_date"])
    if pdf.empty:
        schema = "city string, published_date date, price_eur double, area_m2 double"
        return spark.createDataFrame([], schema)
    pdf["published_date"] = pdf["published_date"].dt.date
    return spark.createDataFrame(pdf)


def save_city_stats(rows: list) -> None:
    with session_scope() as s:
        city_ids = {c.name: c.id for c in s.scalars(select(City))}
        s.execute(delete(CityMonthStat))  # rillogaritje e plotë nga të gjitha të dhënat
        s.add_all(
            CityMonthStat(
                city_id=city_ids[r["city"]],
                month=r["month"],
                listings_count=r["listings_count"],
                avg_price=r["avg_price"],
                median_price=r["median_price"],
                avg_price_m2=r["avg_price_m2"],
                min_price=r["min_price"],
                max_price=r["max_price"],
            )
            for r in rows
            if r["city"] in city_ids
        )


# -------------------------------------------------------------------- RUN
def run(input_path: str | None = None) -> dict[str, int]:
    settings = get_settings()
    init_db()
    started = datetime.now()
    path = input_path or settings.raw_data_dir
    owns_session = SparkSession.getActiveSession() is None  # mos e ndal një sesion të huaj (testet)
    spark = build_spark(settings)
    counts: dict[str, int] = {}
    try:
        raw = read_raw(spark, path).cache()
        counts["rows_read"] = raw.count()

        valid, rejected = split_valid_rejected(normalize(raw))
        valid = valid.cache()
        n_valid = valid.count()
        deduped = deduplicate(valid).cache()
        counts["rows_valid"] = deduped.count()
        counts["rows_duplicate"] = n_valid - counts["rows_valid"]
        rejected_rows = rejected.collect()  # zakonisht pak rreshta -> të sigurt për collect
        counts["rows_rejected"] = len(rejected_rows)

        write_staging(deduped, settings)
        with get_engine().begin() as conn:
            counts["rows_inserted"] = merge_staging(conn)

        stats = aggregate_city_month(read_listings(spark, settings)).collect()
        save_city_stats([r.asDict() for r in stats])

        with session_scope() as s:
            # ri-ekzekutimi i të njëjtit skedar nuk i dyfishon rekordet e refuzuara
            seen = set(s.scalars(select(RejectedRecord.raw_payload).where(RejectedRecord.origin == "batch")))
            for r in rejected_rows:
                if r["raw_payload"] not in seen:
                    seen.add(r["raw_payload"])
                    record_rejected(s, "batch", r["raw_payload"], r["reason"])
            record_run(s, "batch-spark", started, **counts, message=f"input={path}; stats={len(stats)}")
        log.info("ETL përfundoi: %s", counts)
        return counts
    except Exception as exc:
        with session_scope() as s:
            record_run(s, "batch-spark", started, status="failed", message=str(exc)[:2000], **counts)
        raise
    finally:
        if owns_session:
            spark.stop()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description="Spark batch ETL për shpalljet e qirave")
    parser.add_argument("--input", help="skedar ose dosje me CSV (parazgjedhje: data/raw)")
    args = parser.parse_args()
    counts = run(args.input)
    for key, value in counts.items():
        print(f"{key:>15}: {value}")


if __name__ == "__main__":
    main()
