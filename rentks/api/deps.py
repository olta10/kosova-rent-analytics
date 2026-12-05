"""Varësitë e përbashkëta të API-së: sesioni i DB-së, autentikimi, rolet, cache."""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Iterator
from typing import Any

import jwt
from fastapi import Depends, HTTPException, status
from fastapi.security import OAuth2PasswordBearer
from sqlalchemy import select
from sqlalchemy.orm import Session

from rentks.db import get_sessionmaker
from rentks.models import User
from rentks.security import decode_token

oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/auth/login")


def get_db() -> Iterator[Session]:
    session = get_sessionmaker()()
    try:
        yield session
    finally:
        session.close()


def get_current_user(token: str = Depends(oauth2_scheme), db: Session = Depends(get_db)) -> User:
    unauthorized = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Token i pavlefshëm ose i skaduar",
        headers={"WWW-Authenticate": "Bearer"},
    )
    try:
        payload = decode_token(token)
    except jwt.PyJWTError:
        raise unauthorized from None
    user = db.scalar(select(User).where(User.username == payload.get("sub")))
    if user is None or not user.is_active:
        raise unauthorized
    return user


def require_role(*roles: str) -> Callable[[User], User]:
    """Autorizimi sipas roleve: lejon vetëm rolet e dhëna."""

    def checker(user: User = Depends(get_current_user)) -> User:
        if user.role not in roles:
            raise HTTPException(status.HTTP_403_FORBIDDEN, detail=f"Kërkohet roli: {' ose '.join(roles)}")
        return user

    return checker


ANY_USER = require_role("admin", "analyst", "viewer")
WRITER = require_role("admin", "analyst")
ADMIN = require_role("admin")


class TTLCache:
    """Cache e thjeshtë në memorie me afat skadimi, për pyetjet e rënda statistikore."""

    def __init__(self) -> None:
        self._data: dict[str, tuple[float, Any]] = {}
        self._lock = threading.Lock()
        self.hits = 0
        self.misses = 0

    def get(self, key: str) -> Any | None:
        with self._lock:
            item = self._data.get(key)
            if item and item[0] > time.monotonic():
                self.hits += 1
                return item[1]
            self.misses += 1
            return None

    def set(self, key: str, value: Any, ttl: int) -> None:
        with self._lock:
            self._data[key] = (time.monotonic() + ttl, value)

    def clear(self) -> None:
        with self._lock:
            self._data.clear()


stats_cache = TTLCache()


class LoginLimiter:
    """Bllokon përkohësisht një përdorues pas disa përpjekjeve të dështuara (anti brute-force)."""

    def __init__(self) -> None:
        self._failures: dict[str, list[float]] = {}
        self._lock = threading.Lock()

    def is_locked(self, username: str, max_failures: int, window: int) -> bool:
        now = time.monotonic()
        with self._lock:
            recent = [t for t in self._failures.get(username, []) if now - t < window]
            self._failures[username] = recent
            return len(recent) >= max_failures

    def fail(self, username: str) -> None:
        with self._lock:
            self._failures.setdefault(username, []).append(time.monotonic())

    def reset(self, username: str) -> None:
        with self._lock:
            self._failures.pop(username, None)


login_limiter = LoginLimiter()
