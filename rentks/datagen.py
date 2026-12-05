"""Gjeneratori i të dhënave SINTETIKE për shpalljet e qirave.

Të dhënat nuk janë statistika reale të tregut. Gjeneratori modelon:
- çmim bazë për m² sipas qytetit dhe koeficient sipas lagjes,
- efekt të mobilimit (+12%), trend kohor (~0.6% në muaj), zhurmë log-normale,
- ~6% rreshta "të ndotur" (fusha bosh, vlera jashtë kufijve, formate të ndryshme,
  emra qytetesh pa diakritikë) dhe ~3% dublikata - për të testuar pastrimin.
Me të njëjtin `seed` rezultati është gjithmonë i njëjtë (riprodhueshmëri).
"""

from __future__ import annotations

import csv
import math
import random
from datetime import date, timedelta
from pathlib import Path

from rentks.catalog import NEIGHBORHOODS

COLUMNS = [
    "source", "external_id", "city", "neighborhood", "area_m2", "rooms",
    "floor", "furnished", "price_eur", "published_date",
]

CITY_WEIGHTS = {
    "Prishtinë": 0.45, "Prizren": 0.13, "Pejë": 0.09, "Gjakovë": 0.08,
    "Ferizaj": 0.09, "Gjilan": 0.09, "Mitrovicë": 0.07,
}
BASE_PRICE_M2 = {
    "Prishtinë": 7.2, "Prizren": 4.9, "Pejë": 4.4, "Gjakovë": 4.1,
    "Ferizaj": 4.2, "Gjilan": 4.0, "Mitrovicë": 3.6,
}
NEIGHBORHOOD_FACTOR = {
    ("Prishtinë", "Qendër"): 1.25, ("Prishtinë", "Sunny Hill"): 1.15,
    ("Prishtinë", "Arbëri"): 1.20, ("Prishtinë", "Ulpianë"): 1.10,
    ("Prishtinë", "Dardani"): 1.05, ("Prishtinë", "Lakrishtë"): 1.08,
    ("Prishtinë", "Kalabria"): 1.0, ("Prishtinë", "Bregu i Diellit"): 0.95,
    ("Prishtinë", "Mati 1"): 0.92, ("Prishtinë", "Veternik"): 0.85,
    ("Prishtinë", "Tophane"): 0.88, ("Prizren", "Qendër"): 1.25,
    ("Prizren", "Ortakoll"): 0.95, ("Pejë", "Qendër"): 1.2, ("Gjakovë", "Qendër"): 1.2,
}
SOURCES = ["PortaliA", "PortaliB", "AgjenciaDemo"]
CITY_VARIANTS = {
    "Prishtinë": ["Prishtina", "PRISHTINE", "prishtinë", "Pristina"],
    "Prizren": ["Prizreni", "PRIZREN"],
    "Pejë": ["Peja", "peje"],
    "Gjakovë": ["Gjakova"],
    "Ferizaj": ["FERIZAJ", "Ferizaji"],
    "Gjilan": ["Gjilani"],
    "Mitrovicë": ["Mitrovica"],
}
START = date(2024, 1, 1)


def _months_between(d: date) -> int:
    return (d.year - START.year) * 12 + d.month - START.month


def make_listing(rng: random.Random, idx: int, start: date, end: date) -> dict[str, str]:
    city = rng.choices(list(CITY_WEIGHTS), weights=list(CITY_WEIGHTS.values()))[0]
    nb = rng.choice(NEIGHBORHOODS[city])
    rooms = rng.choices([1, 2, 3, 4, 5], weights=[0.22, 0.38, 0.27, 0.10, 0.03])[0]
    area = max(18.0, rng.gauss(22 + rooms * 26, 9))
    furnished = rng.random() < 0.62
    floor = rng.randint(0, 12) if rng.random() > 0.08 else None
    published = start + timedelta(days=rng.randint(0, (end - start).days))

    ppm2 = BASE_PRICE_M2[city] * NEIGHBORHOOD_FACTOR.get((city, nb), 1.0)
    ppm2 *= 1.12 if furnished else 1.0
    ppm2 *= 1 + 0.006 * _months_between(published)
    ppm2 *= 1.04 if floor is not None and 2 <= floor <= 6 else 1.0
    ppm2 *= math.exp(rng.gauss(0, 0.10))
    price = round(area * ppm2 / 5) * 5  # çmimet në shpallje rrumbullakohen me 5 €

    return {
        "source": rng.choice(SOURCES),
        "external_id": f"L{idx:07d}",
        "city": city,
        "neighborhood": nb,
        "area_m2": f"{area:.1f}",
        "rooms": str(rooms),
        "floor": "" if floor is None else str(floor),
        "furnished": rng.choice(["po", "true", "yes"]) if furnished else rng.choice(["jo", "false", "no"]),
        "price_eur": str(price),
        "published_date": published.isoformat(),
    }


def dirty(rng: random.Random, row: dict[str, str]) -> dict[str, str]:
    """Fut një problem tipik të të dhënave reale në rresht."""
    row = dict(row)
    kind = rng.randrange(9)
    if kind == 0:
        row[rng.choice(["price_eur", "area_m2", "city", "neighborhood"])] = ""
    elif kind == 1:
        row["price_eur"] = str(-int(float(row["price_eur"] or 100)))
    elif kind == 2:
        row["area_m2"] = "4000"
    elif kind == 3:
        row["price_eur"] = f"{row['price_eur']} €"  # formatim tekstual - riparohet
    elif kind == 4:
        d = date.fromisoformat(row["published_date"])
        row["published_date"] = d.strftime("%d/%m/%Y")  # format tjetër - riparohet
    elif kind == 5:
        row["city"] = "Beograd"  # qytet jashtë fushëveprimit - refuzohet
    elif kind == 6:
        row["furnished"] = "ndoshta"
    elif kind == 7:
        row["price_eur"] = "15"  # çmim i pamundur (<50 €)
    else:
        row["published_date"] = "2031-02-30"
    return row


def generate(rows: int, seed: int = 42, start: date = START, end: date | None = None) -> list[dict[str, str]]:
    rng = random.Random(seed)
    end = end or date.today()
    out: list[dict[str, str]] = []
    for i in range(1, rows + 1):
        row = make_listing(rng, i, start, end)
        if rng.random() < 0.15:  # variant shkrimi i qytetit (riparohet nga normalizimi)
            row["city"] = rng.choice(CITY_VARIANTS[row["city"]])
        if rng.random() < 0.05:
            row["neighborhood"] = row["neighborhood"].lower()
        if rng.random() < 0.06:
            row = dirty(rng, row)
        out.append(row)
        if rng.random() < 0.03:  # e njëjta shpallje e publikuar dy herë
            out.append(dict(row))
    return out


def write_csv(rows: list[dict[str, str]], path: str | Path) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    return path


def to_message(row: dict[str, str]) -> dict[str, object]:
    """Rresht CSV -> mesazh JSON për Kafka (tipet e konvertuara aty ku është e mundur)."""

    def num(v: str, cast):
        try:
            return cast(v)
        except (TypeError, ValueError):
            return v or None

    return {
        "source": row["source"],
        "external_id": row["external_id"],
        "city": row["city"],
        "neighborhood": row["neighborhood"],
        "area_m2": num(row["area_m2"], float),
        "rooms": num(row["rooms"], int),
        "floor": num(row["floor"], int),
        "furnished": row["furnished"],
        "price_eur": num(row["price_eur"], float),
        "published_date": row["published_date"],
    }
