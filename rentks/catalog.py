"""Katalogu i të dhënave referuese: qytetet, lagjet dhe variantet e shkrimit.

Ky modul është Python i pastër (pa varësi), që të përdoret njësoj nga
Spark-u, API-ja, Kafka consumer-i dhe gjeneratori i të dhënave.
"""

from __future__ import annotations

import unicodedata

# Qytetet kanonike -> rajoni
CITIES: dict[str, str] = {
    "Prishtinë": "Prishtinë",
    "Prizren": "Prizren",
    "Pejë": "Pejë",
    "Gjakovë": "Gjakovë",
    "Ferizaj": "Ferizaj",
    "Gjilan": "Gjilan",
    "Mitrovicë": "Mitrovicë",
}

# Variantet e shkrimit që shfaqen në burime (pa diakritikë, me shkronja të vogla)
CITY_ALIASES: dict[str, str] = {
    "prishtine": "Prishtinë",
    "prishtina": "Prishtinë",
    "pristina": "Prishtinë",
    "prizren": "Prizren",
    "prizreni": "Prizren",
    "peje": "Pejë",
    "peja": "Pejë",
    "pec": "Pejë",
    "gjakove": "Gjakovë",
    "gjakova": "Gjakovë",
    "ferizaj": "Ferizaj",
    "ferizaji": "Ferizaj",
    "gjilan": "Gjilan",
    "gjilani": "Gjilan",
    "mitrovice": "Mitrovicë",
    "mitrovica": "Mitrovicë",
}

# Lagjet e njohura për çdo qytet (lagje të reja pranohen, por këto normalizohen)
NEIGHBORHOODS: dict[str, list[str]] = {
    "Prishtinë": [
        "Qendër", "Dardani", "Ulpianë", "Arbëri", "Bregu i Diellit", "Kalabria",
        "Sunny Hill", "Lakrishtë", "Mati 1", "Veternik", "Tophane",
    ],
    "Prizren": ["Qendër", "Bazhdarhane", "Ortakoll", "Arbana", "Lakuriq"],
    "Pejë": ["Qendër", "Karagaq", "Kapeshnica", "Dardania"],
    "Gjakovë": ["Qendër", "Çabrat", "Blloku i Ri"],
    "Ferizaj": ["Qendër", "Dardania", "Bibaj"],
    "Gjilan": ["Qendër", "Dardania", "Arbëria"],
    "Mitrovicë": ["Qendër", "Ilirida", "Tavnik"],
}

# Kufijtë e vlefshmërisë (rregullat e biznesit) - përdoren kudo
AREA_MIN, AREA_MAX = 15.0, 500.0
ROOMS_MIN, ROOMS_MAX = 1, 10
FLOOR_MIN, FLOOR_MAX = -1, 40
PRICE_MIN, PRICE_MAX = 50.0, 10_000.0
PRICE_M2_MIN, PRICE_M2_MAX = 1.0, 60.0
MIN_PUBLISHED = "2020-01-01"

TRUE_VALUES = {"po", "yes", "true", "1", "y"}
FALSE_VALUES = {"jo", "no", "false", "0", "n"}


def strip_accents(text: str) -> str:
    """'Prishtinë' -> 'Prishtine', 'Çabrat' -> 'Cabrat'."""
    normalized = unicodedata.normalize("NFKD", text)
    return "".join(ch for ch in normalized if not unicodedata.combining(ch))


def city_key(raw: str) -> str:
    return strip_accents(" ".join(raw.split())).lower()


def normalize_city(raw: str | None) -> str | None:
    """Kthen emrin kanonik të qytetit ose None nëse qyteti nuk njihet."""
    if raw is None:
        return None
    return CITY_ALIASES.get(city_key(raw))


def neighborhood_key(city: str, raw: str) -> str:
    return f"{city}|{strip_accents(' '.join(raw.split())).lower()}"


# Harta "qytet|lagje pa diakritikë" -> emri kanonik i lagjes
NEIGHBORHOOD_ALIASES: dict[str, str] = {
    neighborhood_key(city, name): name
    for city, names in NEIGHBORHOODS.items()
    for name in names
}


def normalize_neighborhood(city: str, raw: str | None) -> str | None:
    if raw is None:
        return None
    cleaned = " ".join(raw.split())
    if not cleaned:
        return None
    return NEIGHBORHOOD_ALIASES.get(neighborhood_key(city, cleaned), cleaned)


def parse_bool(raw: object) -> bool | None:
    if isinstance(raw, bool):
        return raw
    if raw is None:
        return None
    value = str(raw).strip().lower()
    if value in TRUE_VALUES:
        return True
    if value in FALSE_VALUES:
        return False
    return None
