"""Mjedisi i testimit: DB SQLite e përkohshme, sekrete testuese, të dhëna sintetike."""

from __future__ import annotations

import os
import tempfile
from pathlib import Path

_TMP = Path(tempfile.mkdtemp(prefix="rentks_test_"))
# Duhet të vendosen PARA importimit të rentks (konfigurimi lexohet një herë)
os.environ["DATABASE_URL"] = f"sqlite:///{(_TMP / 'test.db').as_posix()}"
os.environ["JWT_SECRET"] = "test-secret-vetem-per-testim-0123456789abcdef"
os.environ["MODEL_DIR"] = str(_TMP / "models")
os.environ["RAW_DATA_DIR"] = str(_TMP / "raw")
os.environ["STATS_CACHE_TTL_SECONDS"] = "60"

import pytest  # noqa: E402
from pydantic import ValidationError  # noqa: E402

from rentks.datagen import generate, to_message  # noqa: E402
from rentks.db import init_db, session_scope  # noqa: E402
from rentks.loader import insert_listing  # noqa: E402
from rentks.models import User  # noqa: E402
from rentks.security import create_access_token, hash_password  # noqa: E402
from rentks.validation import ListingIn  # noqa: E402

PASSWORDS = {"admin": "Admin-Pass-123", "analyst": "Analyst-Pass-123", "viewer": "Viewer-Pass-123"}


@pytest.fixture(scope="session", autouse=True)
def database():
    init_db()
    with session_scope() as s:
        for role, pw in PASSWORDS.items():
            s.add(User(username=role, password_hash=hash_password(pw), role=role))
        inserted = 0
        for row in generate(800, seed=7):
            try:
                item = ListingIn.model_validate(to_message(row))
            except ValidationError:
                continue
            if insert_listing(s, item):
                inserted += 1
    return inserted


@pytest.fixture(scope="session")
def tmp_dir() -> Path:
    return _TMP


@pytest.fixture
def token():
    return lambda role: {"Authorization": f"Bearer {create_access_token(role, role)}"}


@pytest.fixture
def valid_payload() -> dict:
    return {
        "source": "Test", "external_id": "T-1", "city": "Prishtina", "neighborhood": "ulpianë",
        "area_m2": 60, "rooms": 2, "floor": 3, "furnished": "po", "price_eur": 400,
        "published_date": "2025-06-01",
    }
