"""Skemat e hyrjes/daljes së API-së (JSON)."""

from __future__ import annotations

from datetime import date

from pydantic import BaseModel, ConfigDict, Field

from rentks.catalog import AREA_MAX, AREA_MIN, FLOOR_MAX, FLOOR_MIN, PRICE_MAX, PRICE_MIN, ROOMS_MAX, ROOMS_MIN


class Token(BaseModel):
    access_token: str
    token_type: str = "bearer"
    role: str


class UserOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: int
    username: str
    role: str
    is_active: bool


class UserCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    username: str = Field(min_length=3, max_length=40, pattern=r"^[a-zA-Z0-9_.-]+$")
    password: str = Field(min_length=10, max_length=128)
    role: str = Field(pattern=r"^(admin|analyst|viewer)$")


class ListingOut(BaseModel):
    id: int
    source: str
    external_id: str
    city: str
    neighborhood: str
    area_m2: float
    rooms: int
    floor: int | None
    furnished: bool
    price_eur: float
    price_per_m2: float
    published_date: date


class ListingPage(BaseModel):
    total: int
    limit: int
    offset: int
    items: list[ListingOut]


class ListingUpdate(BaseModel):
    """Ndryshim i pjesshëm; rekordi i plotë rivalidohet pas bashkimit të ndryshimeve."""

    model_config = ConfigDict(extra="forbid")
    city: str | None = None
    neighborhood: str | None = None
    area_m2: float | None = None
    rooms: int | None = None
    floor: int | None = None
    furnished: bool | None = None
    price_eur: float | None = None
    published_date: date | None = None


class PredictIn(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    city: str
    neighborhood: str = Field(min_length=2, max_length=60)
    area_m2: float = Field(ge=AREA_MIN, le=AREA_MAX)
    rooms: int = Field(ge=ROOMS_MIN, le=ROOMS_MAX)
    floor: int | None = Field(default=None, ge=FLOOR_MIN, le=FLOOR_MAX)
    furnished: bool
    asking_price_eur: float | None = Field(default=None, ge=PRICE_MIN, le=PRICE_MAX)


class ErrorOut(BaseModel):
    error: str
    detail: object | None = None
