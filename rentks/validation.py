"""Validimi i një shpalljeje (përdoret nga API-ja dhe nga Kafka consumer-i).

Spark-u zbaton të njëjtat rregulla (nga `catalog.py`) në formë kolonash.
"""

from __future__ import annotations

from datetime import date

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

from rentks.catalog import (
    AREA_MAX,
    AREA_MIN,
    FLOOR_MAX,
    FLOOR_MIN,
    MIN_PUBLISHED,
    PRICE_M2_MAX,
    PRICE_M2_MIN,
    PRICE_MAX,
    PRICE_MIN,
    ROOMS_MAX,
    ROOMS_MIN,
    normalize_city,
    normalize_neighborhood,
    parse_bool,
)


class ListingIn(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")

    source: str = Field(min_length=2, max_length=40, pattern=r"^[A-Za-z0-9_.\- ]+$")
    external_id: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9_\-]+$")
    city: str = Field(min_length=2, max_length=60)
    neighborhood: str = Field(min_length=2, max_length=60)
    area_m2: float = Field(ge=AREA_MIN, le=AREA_MAX)
    rooms: int = Field(ge=ROOMS_MIN, le=ROOMS_MAX)
    floor: int | None = Field(default=None, ge=FLOOR_MIN, le=FLOOR_MAX)
    furnished: bool
    price_eur: float = Field(ge=PRICE_MIN, le=PRICE_MAX)
    published_date: date

    @field_validator("city")
    @classmethod
    def _city(cls, v: str) -> str:
        canonical = normalize_city(v)
        if canonical is None:
            raise ValueError(f"qytet i panjohur: {v!r}")
        return canonical

    @field_validator("furnished", mode="before")
    @classmethod
    def _furnished(cls, v: object) -> bool:
        parsed = parse_bool(v)
        if parsed is None:
            raise ValueError("vlerë e pavlefshme për 'furnished' (lejohen po/jo, true/false)")
        return parsed

    @field_validator("published_date")
    @classmethod
    def _date(cls, v: date) -> date:
        if v < date.fromisoformat(MIN_PUBLISHED) or v > date.today():
            raise ValueError(f"data duhet të jetë ndërmjet {MIN_PUBLISHED} dhe sot")
        return v

    @model_validator(mode="after")
    def _cross_fields(self) -> ListingIn:
        self.neighborhood = normalize_neighborhood(self.city, self.neighborhood) or self.neighborhood
        ppm2 = self.price_eur / self.area_m2
        if not PRICE_M2_MIN <= ppm2 <= PRICE_M2_MAX:
            raise ValueError(
                f"çmimi për m² ({ppm2:.2f} €) është jashtë kufijve {PRICE_M2_MIN}-{PRICE_M2_MAX} €"
            )
        return self


def first_error(exc: ValidationError) -> str:
    """Mesazh i shkurtër dhe i kuptueshëm nga një ValidationError."""
    err = exc.errors()[0]
    field = ".".join(str(p) for p in err.get("loc", ())) or "rekord"
    return f"{field}: {err.get('msg', 'i pavlefshëm')}"[:255]
