"""Shtresa e ruajtjes: bashkimi i staging-ut, futja e shpalljeve, gjurmimi."""

from __future__ import annotations

import json
from datetime import datetime

from sqlalchemy import Connection, select, text
from sqlalchemy.orm import Session

from rentks.models import City, EtlRun, Listing, Neighborhood, RejectedRecord, Source
from rentks.validation import ListingIn

# SQL i bashkimit staging -> tabelat e normalizuara.
# Përdor NOT EXISTS (jo ON CONFLICT) që të punojë njësoj në PostgreSQL dhe SQLite.
# Idempotent: ekzekutimi i dytë me të njëjtat të dhëna nuk fut asgjë.
MERGE_SQL = [
    """
    INSERT INTO sources (name)
    SELECT DISTINCT s.source FROM stg_listings s
    WHERE NOT EXISTS (SELECT 1 FROM sources x WHERE x.name = s.source)
    """,
    """
    INSERT INTO neighborhoods (city_id, name)
    SELECT DISTINCT c.id, s.neighborhood
    FROM stg_listings s JOIN cities c ON c.name = s.city
    WHERE NOT EXISTS (
        SELECT 1 FROM neighborhoods n WHERE n.city_id = c.id AND n.name = s.neighborhood
    )
    """,
    """
    INSERT INTO listings (source_id, external_id, neighborhood_id, area_m2, rooms, floor,
                          furnished, price_eur, published_date, created_at, updated_at)
    SELECT src.id, s.external_id, n.id, s.area_m2, s.rooms, s.floor,
           s.furnished, s.price_eur, s.published_date, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
    FROM stg_listings s
    JOIN sources src ON src.name = s.source
    JOIN cities c ON c.name = s.city
    JOIN neighborhoods n ON n.city_id = c.id AND n.name = s.neighborhood
    WHERE NOT EXISTS (
        SELECT 1 FROM listings l WHERE l.source_id = src.id AND l.external_id = s.external_id
    )
    """,
]


def merge_staging(conn: Connection) -> int:
    """Kalon rreshtat nga stg_listings në modelin relacional. Kthen numrin e shpalljeve të reja."""
    inserted = 0
    for stmt in MERGE_SQL:
        inserted = conn.execute(text(stmt)).rowcount
    conn.execute(text("DELETE FROM stg_listings"))
    return max(inserted, 0)


def get_or_create_source(session: Session, name: str) -> Source:
    src = session.scalar(select(Source).where(Source.name == name))
    if src is None:
        src = Source(name=name)
        session.add(src)
        session.flush()
    return src


def get_or_create_neighborhood(session: Session, city_name: str, name: str) -> Neighborhood:
    city = session.scalar(select(City).where(City.name == city_name))
    if city is None:  # qytetet janë të dhëna referuese; validimi e garanton këtë
        raise ValueError(f"qyteti {city_name!r} mungon në tabelën cities")
    nb = session.scalar(
        select(Neighborhood).where(Neighborhood.city_id == city.id, Neighborhood.name == name)
    )
    if nb is None:
        nb = Neighborhood(city_id=city.id, name=name)
        session.add(nb)
        session.flush()
    return nb


def find_listing(session: Session, source: str, external_id: str) -> Listing | None:
    return session.scalar(
        select(Listing)
        .join(Source)
        .where(Source.name == source, Listing.external_id == external_id)
    )


def insert_listing(session: Session, item: ListingIn) -> Listing | None:
    """Fut një shpallje të validuar. Kthen None nëse është dublikatë (source + external_id)."""
    if find_listing(session, item.source, item.external_id) is not None:
        return None
    src = get_or_create_source(session, item.source)
    nb = get_or_create_neighborhood(session, item.city, item.neighborhood)
    listing = Listing(
        source_id=src.id,
        external_id=item.external_id,
        neighborhood_id=nb.id,
        area_m2=item.area_m2,
        rooms=item.rooms,
        floor=item.floor,
        furnished=item.furnished,
        price_eur=item.price_eur,
        published_date=item.published_date,
    )
    session.add(listing)
    session.flush()
    return listing


def record_rejected(session: Session, origin: str, payload: object, reason: str) -> None:
    raw = payload if isinstance(payload, str) else json.dumps(payload, ensure_ascii=False, default=str)
    session.add(RejectedRecord(origin=origin, raw_payload=raw[:4000], reason=reason[:255]))


def record_run(session: Session, kind: str, started: datetime, status: str = "success", **counts) -> EtlRun:
    finished = datetime.now()
    run = EtlRun(
        kind=kind,
        status=status,
        started_at=started,
        finished_at=finished,
        duration_ms=int((finished - started).total_seconds() * 1000),
        **counts,
    )
    session.add(run)
    return run
