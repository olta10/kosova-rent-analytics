"""Modeli relacional i të dhënave (3NF).

cities 1--N neighborhoods 1--N listings N--1 sources
users            (autentikimi dhe rolet)
stg_listings     (tabelë ndërmjetëse ku Spark shkruan të dhënat e pastruara)
rejected_records (të dhënat e refuzuara dhe arsyeja)
etl_runs         (gjurmimi i çdo ekzekutimi të procesimit)
city_month_stats (rezultatet e agregimit të Spark-ut)
model_runs       (metrikat e modeleve ML)

`price_per_m2` NUK ruhet: është vlerë e derivuar (price_eur / area_m2) dhe
ruajtja e saj do të krijonte redundancë (shkelje e 3NF).
"""

from __future__ import annotations

from datetime import date, datetime

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    Date,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.orm import Mapped, mapped_column, relationship

from rentks.catalog import (
    AREA_MAX,
    AREA_MIN,
    FLOOR_MAX,
    FLOOR_MIN,
    PRICE_MAX,
    PRICE_MIN,
    ROOMS_MAX,
    ROOMS_MIN,
)
from rentks.db import Base


class City(Base):
    __tablename__ = "cities"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    name: Mapped[str] = mapped_column(String(60), unique=True, nullable=False)
    region: Mapped[str] = mapped_column(String(60), nullable=False)
    neighborhoods: Mapped[list[Neighborhood]] = relationship(back_populates="city")


class Neighborhood(Base):
    __tablename__ = "neighborhoods"
    __table_args__ = (UniqueConstraint("city_id", "name", name="uq_neighborhood_city_name"),)
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    city_id: Mapped[int] = mapped_column(ForeignKey("cities.id", ondelete="RESTRICT"), nullable=False)
    name: Mapped[str] = mapped_column(String(60), nullable=False)
    city: Mapped[City] = relationship(back_populates="neighborhoods")


class Source(Base):
    __tablename__ = "sources"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    name: Mapped[str] = mapped_column(String(40), unique=True, nullable=False)


class Listing(Base):
    __tablename__ = "listings"
    __table_args__ = (
        UniqueConstraint("source_id", "external_id", name="uq_listing_source_external"),
        CheckConstraint(f"area_m2 BETWEEN {AREA_MIN} AND {AREA_MAX}", name="ck_area"),
        CheckConstraint(f"rooms BETWEEN {ROOMS_MIN} AND {ROOMS_MAX}", name="ck_rooms"),
        CheckConstraint(f"floor IS NULL OR floor BETWEEN {FLOOR_MIN} AND {FLOOR_MAX}", name="ck_floor"),
        CheckConstraint(f"price_eur BETWEEN {PRICE_MIN} AND {PRICE_MAX}", name="ck_price"),
        # Indekset justifikohen nga pyetjet e API-së dhe dashboard-it:
        # filtrimi sipas lagjes + periudhës, dhe sipas çmimit.
        Index("ix_listings_neighborhood_date", "neighborhood_id", "published_date"),
        Index("ix_listings_published_date", "published_date"),
        Index("ix_listings_price", "price_eur"),
    )
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    source_id: Mapped[int] = mapped_column(ForeignKey("sources.id", ondelete="RESTRICT"), nullable=False)
    external_id: Mapped[str] = mapped_column(String(64), nullable=False)
    neighborhood_id: Mapped[int] = mapped_column(
        ForeignKey("neighborhoods.id", ondelete="RESTRICT"), nullable=False
    )
    area_m2: Mapped[float] = mapped_column(Float, nullable=False)
    rooms: Mapped[int] = mapped_column(Integer, nullable=False)
    floor: Mapped[int | None] = mapped_column(Integer, nullable=True)
    furnished: Mapped[bool] = mapped_column(Boolean, nullable=False)
    price_eur: Mapped[float] = mapped_column(Float, nullable=False)
    published_date: Mapped[date] = mapped_column(Date, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime, server_default=func.now(), onupdate=func.now(), nullable=False
    )

    source: Mapped[Source] = relationship()
    neighborhood: Mapped[Neighborhood] = relationship()


class User(Base):
    __tablename__ = "users"
    __table_args__ = (CheckConstraint("role IN ('admin','analyst','viewer')", name="ck_user_role"),)
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    username: Mapped[str] = mapped_column(String(40), unique=True, nullable=False)
    password_hash: Mapped[str] = mapped_column(String(255), nullable=False)
    role: Mapped[str] = mapped_column(String(10), nullable=False)
    is_active: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), nullable=False)


class StagingListing(Base):
    """Tabelë ndërmjetëse (ELT): Spark e mbush, SQL-i i bashkimit e zbraz në `listings`."""

    __tablename__ = "stg_listings"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    source: Mapped[str] = mapped_column(String(40))
    external_id: Mapped[str] = mapped_column(String(64))
    city: Mapped[str] = mapped_column(String(60))
    neighborhood: Mapped[str] = mapped_column(String(60))
    area_m2: Mapped[float] = mapped_column(Float)
    rooms: Mapped[int] = mapped_column(Integer)
    floor: Mapped[int | None] = mapped_column(Integer, nullable=True)
    furnished: Mapped[bool] = mapped_column(Boolean)
    price_eur: Mapped[float] = mapped_column(Float)
    published_date: Mapped[date] = mapped_column(Date)


class RejectedRecord(Base):
    __tablename__ = "rejected_records"
    __table_args__ = (CheckConstraint("origin IN ('batch','stream','api')", name="ck_rejected_origin"),)
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    origin: Mapped[str] = mapped_column(String(10), nullable=False)
    raw_payload: Mapped[str] = mapped_column(Text, nullable=False)
    reason: Mapped[str] = mapped_column(String(255), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), nullable=False)


class EtlRun(Base):
    __tablename__ = "etl_runs"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    kind: Mapped[str] = mapped_column(String(20), nullable=False)  # batch-spark | stream-kafka
    status: Mapped[str] = mapped_column(String(10), nullable=False)  # success | failed
    started_at: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    finished_at: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    duration_ms: Mapped[int] = mapped_column(Integer, nullable=False)
    rows_read: Mapped[int] = mapped_column(Integer, default=0)
    rows_valid: Mapped[int] = mapped_column(Integer, default=0)
    rows_rejected: Mapped[int] = mapped_column(Integer, default=0)
    rows_duplicate: Mapped[int] = mapped_column(Integer, default=0)
    rows_inserted: Mapped[int] = mapped_column(Integer, default=0)
    message: Mapped[str | None] = mapped_column(Text, nullable=True)


class CityMonthStat(Base):
    __tablename__ = "city_month_stats"
    __table_args__ = (UniqueConstraint("city_id", "month", name="uq_city_month"),)
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    city_id: Mapped[int] = mapped_column(ForeignKey("cities.id", ondelete="CASCADE"), nullable=False)
    month: Mapped[str] = mapped_column(String(7), nullable=False)  # YYYY-MM
    listings_count: Mapped[int] = mapped_column(Integer, nullable=False)
    avg_price: Mapped[float] = mapped_column(Float, nullable=False)
    median_price: Mapped[float] = mapped_column(Float, nullable=False)
    avg_price_m2: Mapped[float] = mapped_column(Float, nullable=False)
    min_price: Mapped[float] = mapped_column(Float, nullable=False)
    max_price: Mapped[float] = mapped_column(Float, nullable=False)
    computed_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), nullable=False)
    city: Mapped[City] = relationship()


class ModelRun(Base):
    __tablename__ = "model_runs"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    model_name: Mapped[str] = mapped_column(String(40), nullable=False)
    metrics_json: Mapped[str] = mapped_column(Text, nullable=False)
    trained_rows: Mapped[int] = mapped_column(Integer, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), nullable=False)
