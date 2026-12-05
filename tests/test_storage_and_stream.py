"""Shtresa e ruajtjes (kufizimet e integritetit, merge) dhe përpunimi i stream-it (Kafka consumer)."""

from __future__ import annotations

import json
from datetime import date

import pytest
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError

from rentks.db import get_engine, session_scope
from rentks.loader import merge_staging
from rentks.models import Listing, RejectedRecord, StagingListing
from rentks.streaming.consumer import process_message


def test_check_constraint_enforced_by_database():
    """Edhe nëse kodi anashkalon validimin, DB-ja e refuzon vlerën e pavlefshme."""
    with pytest.raises(IntegrityError), session_scope() as s:
        existing = s.scalar(select(Listing).limit(1))
        s.add(Listing(source_id=existing.source_id, external_id="BAD-1", neighborhood_id=existing.neighborhood_id,
                      area_m2=60, rooms=2, furnished=True, price_eur=-5, published_date=date(2025, 1, 1)))


def test_foreign_key_enforced_by_database():
    with pytest.raises(IntegrityError), session_scope() as s:
        s.add(Listing(source_id=999999, external_id="BAD-2", neighborhood_id=999999, area_m2=60, rooms=2,
                      furnished=True, price_eur=400, published_date=date(2025, 1, 1)))


def test_merge_staging_is_idempotent():
    rows = [dict(source="StagingTest", external_id=f"ST-{i}", city="Gjilan", neighborhood="Lagjja e Re",
                 area_m2=55.0, rooms=2, floor=1, furnished=False, price_eur=250.0,
                 published_date=date(2025, 5, 1)) for i in range(3)]
    for _ in range(2):
        with session_scope() as s:
            s.add_all(StagingListing(**r) for r in rows)
        with get_engine().begin() as conn:
            inserted = merge_staging(conn)
    assert inserted == 0  # ekzekutimi i dytë nuk fut asgjë
    with session_scope() as s:
        assert s.scalar(select(func.count(Listing.id)).where(Listing.external_id.like("ST-%"))) == 3
        assert s.scalar(select(func.count(StagingListing.id))) == 0


def message(**overrides) -> bytes:
    body = {"source": "StreamFeed", "external_id": "K-1", "city": "Peja", "neighborhood": "Qendër",
            "area_m2": 70, "rooms": 3, "floor": 2, "furnished": "jo", "price_eur": 320,
            "published_date": "2026-01-10"}
    body.update(overrides)
    return json.dumps(body).encode()


def test_stream_insert_then_duplicate():
    with session_scope() as s:
        assert process_message(s, message()) == ("inserted", None)
    with session_scope() as s:  # Kafka mund ta ri-dërgojë mesazhin (at-least-once)
        assert process_message(s, message()) == ("duplicate", None)


def test_stream_rejects_invalid_and_bad_json():
    with session_scope() as s:
        status, reason = process_message(s, message(external_id="K-2", price_eur=-10))
        assert status == "rejected" and "price_eur" in reason
        status, reason = process_message(s, b"{not json")
        assert status == "rejected" and "JSON" in reason
        status, _ = process_message(s, b"[1, 2, 3]")
        assert status == "rejected"
    with session_scope() as s:
        assert s.scalar(select(func.count(RejectedRecord.id)).where(RejectedRecord.origin == "stream")) >= 3
