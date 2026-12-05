"""Testet e API-së: autentikimi, autorizimi sipas roleve, CRUD, validimi, gabimet, cache, ML."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from rentks.api.deps import login_limiter, stats_cache
from rentks.api.main import app
from tests.conftest import PASSWORDS


@pytest.fixture(scope="module")
def client():
    with TestClient(app) as c:
        yield c


# ------------------------------------------------------------ autentikimi
def test_health_is_public(client):
    r = client.get("/health")
    assert r.status_code == 200 and r.json()["status"] == "ok"


def test_login_success_and_me(client):
    r = client.post("/auth/login", data={"username": "analyst", "password": PASSWORDS["analyst"]})
    assert r.status_code == 200 and r.json()["role"] == "analyst"
    me = client.get("/auth/me", headers={"Authorization": f"Bearer {r.json()['access_token']}"})
    assert me.json()["username"] == "analyst"
    assert "password_hash" not in me.json()  # të dhënat sensitive nuk ekspozohen


def test_login_wrong_password(client):
    r = client.post("/auth/login", data={"username": "viewer", "password": "gabim-gabim"})
    assert r.status_code == 401
    unknown = client.post("/auth/login", data={"username": "nuk-ekziston", "password": "gabim-gabim"})
    assert unknown.json() == r.json()  # i njëjti mesazh: nuk zbulohet nëse përdoruesi ekziston


def test_login_lockout_after_failures(client):
    login_limiter.reset("admin")
    for _ in range(5):
        client.post("/auth/login", data={"username": "admin", "password": "gabim-gabim"})
    r = client.post("/auth/login", data={"username": "admin", "password": PASSWORDS["admin"]})
    assert r.status_code == 429
    login_limiter.reset("admin")


def test_requires_token_and_rejects_forged_token(client):
    assert client.get("/listings").status_code == 401
    forged = {"Authorization": "Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJhZG1pbiJ9.falsifikuar"}
    assert client.get("/listings", headers=forged).status_code == 401


# --------------------------------------------------------- autorizimi
def test_role_permissions(client, token, valid_payload):
    assert client.post("/listings", json=valid_payload, headers=token("viewer")).status_code == 403
    assert client.get("/users", headers=token("analyst")).status_code == 403
    assert client.get("/rejected", headers=token("analyst")).status_code == 403
    assert client.get("/stats/quality", headers=token("viewer")).status_code == 403
    assert client.get("/users", headers=token("admin")).status_code == 200


# ------------------------------------------------------------------ CRUD
def test_crud_lifecycle(client, token, valid_payload):
    payload = {**valid_payload, "external_id": "CRUD-1"}
    # CREATE
    r = client.post("/listings", json=payload, headers=token("analyst"))
    assert r.status_code == 201, r.text
    created = r.json()
    assert created["city"] == "Prishtinë" and created["price_per_m2"] == round(400 / 60, 2)
    lid = created["id"]
    # CREATE dublikatë -> 409
    assert client.post("/listings", json=payload, headers=token("analyst")).status_code == 409
    # READ
    assert client.get(f"/listings/{lid}", headers=token("viewer")).json()["external_id"] == "CRUD-1"
    # UPDATE
    r = client.patch(f"/listings/{lid}", json={"price_eur": 450, "rooms": 3}, headers=token("analyst"))
    assert r.status_code == 200 and r.json()["price_eur"] == 450 and r.json()["rooms"] == 3
    # UPDATE i pavlefshëm (rivalidim i rekordit të plotë: 2000 €/60 m² > 60 €/m²)
    assert client.patch(f"/listings/{lid}", json={"price_eur": 5000}, headers=token("analyst")).status_code == 422
    # DELETE: analisti nuk lejohet, admini po
    assert client.delete(f"/listings/{lid}", headers=token("analyst")).status_code == 403
    assert client.delete(f"/listings/{lid}", headers=token("admin")).status_code == 204
    assert client.get(f"/listings/{lid}", headers=token("viewer")).status_code == 404


def test_create_invalid_returns_422_without_echoing_input(client, token, valid_payload):
    r = client.post("/listings", json={**valid_payload, "external_id": "BAD", "area_m2": 5}, headers=token("admin"))
    assert r.status_code == 422
    body = r.json()
    assert body["error"] == "Të dhëna të pavlefshme"
    assert any(d["field"].endswith("area_m2") for d in body["detail"])
    assert "input" not in str(body["detail"][0])


def test_unknown_listing_404(client, token):
    assert client.get("/listings/99999999", headers=token("viewer")).status_code == 404


# ------------------------------------------------------- filtrat & siguria
def test_filters(client, token):
    r = client.get("/listings", params={"city": "prishtina", "min_price": 300, "max_price": 600, "rooms": 2,
                                        "limit": 100}, headers=token("viewer"))
    assert r.status_code == 200
    items = r.json()["items"]
    assert items and all(i["city"] == "Prishtinë" and 300 <= i["price_eur"] <= 600 and i["rooms"] == 2
                         for i in items)


def test_filter_validation(client, token):
    bad_range = {"min_price": 500, "max_price": 100}
    assert client.get("/listings", params=bad_range, headers=token("viewer")).status_code == 422
    assert client.get("/listings", params={"limit": 10_000}, headers=token("viewer")).status_code == 422
    assert client.get("/listings", params={"sort": "id; DROP TABLE x"}, headers=token("viewer")).status_code == 422


def test_sql_injection_attempt_is_harmless(client, token):
    before = client.get("/stats/summary", headers=token("viewer")).json()["listings"]
    r = client.get("/listings", params={"neighborhood": "x' OR '1'='1"}, headers=token("viewer"))
    assert r.status_code == 200 and r.json()["total"] == 0  # trajtohet si tekst, jo si SQL
    stats_cache.clear()
    assert client.get("/stats/summary", headers=token("viewer")).json()["listings"] == before


# ----------------------------------------------------------- statistikat
def test_stats_cache_hit_and_invalidation(client, token, valid_payload):
    stats_cache.clear()
    first = client.get("/stats/cities", headers=token("viewer"))
    second = client.get("/stats/cities", headers=token("viewer"))
    assert first.headers["X-Cache"] == "MISS" and second.headers["X-Cache"] == "HIT"
    assert first.json() == second.json()
    client.post("/listings", json={**valid_payload, "external_id": "CACHE-1"}, headers=token("analyst"))
    assert client.get("/stats/cities", headers=token("viewer")).headers["X-Cache"] == "MISS"


def test_stats_cities_consistent_with_listings(client, token):
    stats_cache.clear()
    cities = client.get("/stats/cities", headers=token("viewer")).json()
    total = client.get("/listings", params={"limit": 1}, headers=token("viewer")).json()["total"]
    assert sum(c["listings"] for c in cities) == total


def test_neighborhood_stats_unknown_city(client, token):
    assert client.get("/stats/neighborhoods", params={"city": "Atlantis"}, headers=token("viewer")).status_code == 422


# -------------------------------------------------------------------- ML
def test_predict_flow(client, token):
    r = client.post("/ml/train", headers=token("admin"))
    assert r.status_code == 200, r.text
    assert r.json()["regression"]["r2"] > 0.5
    body = {"city": "Prishtina", "neighborhood": "Qendër", "area_m2": 70, "rooms": 2, "floor": 3,
            "furnished": True, "asking_price_eur": 300}
    p = client.post("/predict", json=body, headers=token("viewer"))
    assert p.status_code == 200
    out = p.json()
    assert 100 < out["predicted_price_eur"] < 2000
    assert out["price_class"] in ("e lirë", "mesatare", "e shtrenjtë")
    assert "assessment" in out
    assert client.post("/predict", json={**body, "area_m2": 2}, headers=token("viewer")).status_code == 422
    assert client.post("/ml/train", headers=token("analyst")).status_code == 403
    assert "rf_regressor" in client.get("/ml/metrics", headers=token("viewer")).json()


def test_admin_creates_user(client, token):
    body = {"username": "analist2", "password": "Shume-i-Forte-1", "role": "analyst"}
    assert client.post("/users", json=body, headers=token("admin")).status_code == 201
    assert client.post("/users", json=body, headers=token("admin")).status_code == 409
    weak = {**body, "username": "x2", "password": "123"}
    assert client.post("/users", json=weak, headers=token("admin")).status_code == 422
