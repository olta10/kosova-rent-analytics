"""Validimi i të dhënave: raste të vlefshme, të pavlefshme dhe kufitare."""

from datetime import date, timedelta

import pytest
from pydantic import ValidationError

from rentks.catalog import normalize_city, parse_bool
from rentks.validation import ListingIn, first_error


def test_valid_record_is_normalized(valid_payload):
    item = ListingIn.model_validate(valid_payload)
    assert item.city == "Prishtinë"  # "Prishtina" -> emri kanonik
    assert item.neighborhood == "Ulpianë"  # "ulpianë" -> emri kanonik
    assert item.furnished is True  # "po" -> True


@pytest.mark.parametrize("raw,expected", [
    ("Prishtina", "Prishtinë"), ("PRISHTINE", "Prishtinë"), ("  peja ", "Pejë"),
    ("Mitrovica", "Mitrovicë"), ("Beograd", None), ("", None), (None, None),
])
def test_city_normalization(raw, expected):
    assert normalize_city(raw) == expected


@pytest.mark.parametrize("raw,expected", [("po", True), ("YES", True), ("0", False), ("jo", False), ("ndoshta", None)])
def test_parse_bool(raw, expected):
    assert parse_bool(raw) is expected


@pytest.mark.parametrize("field,value,ok", [
    ("area_m2", 15, True), ("area_m2", 14.9, False), ("area_m2", 500, True), ("area_m2", 500.1, False),
    ("rooms", 1, True), ("rooms", 0, False), ("rooms", 10, True), ("rooms", 11, False),
    ("floor", -1, True), ("floor", -2, False), ("floor", None, True),
    ("price_eur", 50, False),  # 50 € / 60 m² = 0.83 €/m² < 1 -> refuzohet nga rregulli €/m²
    ("price_eur", 60, True), ("price_eur", 49, False), ("price_eur", -400, False),
])
def test_boundaries(valid_payload, field, value, ok):
    payload = {**valid_payload, "price_eur": 600, field: value}  # 600 € mban €/m² brenda kufijve
    if ok:
        ListingIn.model_validate(payload)
    else:
        with pytest.raises(ValidationError):
            ListingIn.model_validate(payload)


def test_price_per_m2_rule(valid_payload):
    with pytest.raises(ValidationError, match="m²"):
        ListingIn.model_validate({**valid_payload, "area_m2": 20, "price_eur": 1500})  # 75 €/m²


def test_future_date_rejected(valid_payload):
    with pytest.raises(ValidationError):
        ListingIn.model_validate({**valid_payload, "published_date": (date.today() + timedelta(days=1)).isoformat()})


def test_unknown_city_and_bad_bool(valid_payload):
    with pytest.raises(ValidationError) as exc:
        ListingIn.model_validate({**valid_payload, "city": "Beograd"})
    assert "qytet i panjohur" in first_error(exc.value)
    with pytest.raises(ValidationError):
        ListingIn.model_validate({**valid_payload, "furnished": "ndoshta"})


def test_extra_fields_and_injection_like_ids_rejected(valid_payload):
    with pytest.raises(ValidationError):
        ListingIn.model_validate({**valid_payload, "owner_phone": "044000000"})  # fusha të panjohura
    with pytest.raises(ValidationError):
        ListingIn.model_validate({**valid_payload, "external_id": "1'; DROP TABLE listings;--"})


def test_missing_required_field(valid_payload):
    payload = dict(valid_payload)
    del payload["price_eur"]
    with pytest.raises(ValidationError):
        ListingIn.model_validate(payload)
