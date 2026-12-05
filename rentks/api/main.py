"""REST API (FastAPI). Dokumentimi interaktiv: http://localhost:8000/docs

Rolet:
  viewer  - lexim i shpalljeve, statistikave, parashikimi
  analyst - + krijim/ndryshim shpalljesh, cilësia e të dhënave
  admin   - + fshirje, menaxhim përdoruesish, ritrajnim i modelit, të refuzuarat
"""

from __future__ import annotations

import json
import logging
import time
from contextlib import asynccontextmanager
from datetime import date
from typing import Literal

from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.security import OAuth2PasswordRequestForm
from pydantic import ValidationError
from sqlalchemy import Select, desc, func, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session
from starlette.exceptions import HTTPException as StarletteHTTPException

from rentks import __version__
from rentks.api.deps import ADMIN, ANY_USER, WRITER, get_db, login_limiter, stats_cache
from rentks.api.schemas import (
    ErrorOut,
    ListingOut,
    ListingPage,
    ListingUpdate,
    PredictIn,
    Token,
    UserCreate,
    UserOut,
)
from rentks.catalog import CITIES, normalize_city, normalize_neighborhood
from rentks.config import get_settings
from rentks.db import init_db
from rentks.loader import get_or_create_neighborhood, insert_listing
from rentks.ml import models as ml
from rentks.models import City, CityMonthStat, EtlRun, Listing, ModelRun, Neighborhood, RejectedRecord, Source, User
from rentks.security import create_access_token, hash_password, verify_password
from rentks.validation import ListingIn, first_error

log = logging.getLogger("rentks.api")


@asynccontextmanager
async def lifespan(_: FastAPI):
    init_db()
    yield


app = FastAPI(
    title="Kosova Rent Analytics API",
    version=__version__,
    description="API për shpalljet e qirave, statistikat dhe parashikimin e çmimit.",
    lifespan=lifespan,
    responses={401: {"model": ErrorOut}, 403: {"model": ErrorOut}, 422: {"model": ErrorOut}},
)


# ------------------------------------------------------- gabimet & matja
@app.middleware("http")
async def timing_header(request: Request, call_next):
    start = time.perf_counter()
    response = await call_next(request)
    response.headers["X-Process-Time-ms"] = f"{(time.perf_counter() - start) * 1000:.2f}"
    return response


@app.exception_handler(StarletteHTTPException)  # mbulon edhe gabimet e brendshme të FastAPI/Starlette
async def http_error(_: Request, exc: StarletteHTTPException):
    return JSONResponse({"error": exc.detail}, status_code=exc.status_code, headers=exc.headers)


@app.exception_handler(RequestValidationError)
async def validation_error(_: Request, exc: RequestValidationError):
    # Nuk e kthejmë vlerën hyrëse ('input'), që të mos ekspozohen p.sh. fjalëkalime
    detail = [{"field": ".".join(str(p) for p in e["loc"]), "message": e["msg"]} for e in exc.errors()]
    return JSONResponse({"error": "Të dhëna të pavlefshme", "detail": detail}, status_code=422)


@app.exception_handler(IntegrityError)
async def integrity_error(_: Request, exc: IntegrityError):
    log.warning("Shkelje e integritetit: %s", exc.orig)
    return JSONResponse({"error": "Konflikt me të dhënat ekzistuese (kufizim integriteti)"}, status_code=409)


@app.exception_handler(Exception)
async def unhandled_error(_: Request, exc: Exception):
    log.exception("Gabim i papritur")  # detajet vetëm në log, jo te klienti
    return JSONResponse({"error": "Gabim i brendshëm i serverit"}, status_code=500)


# ---------------------------------------------------------------- sistemi
@app.get("/health", tags=["sistemi"])
def health(db: Session = Depends(get_db)):
    db.execute(text("SELECT 1"))
    return {"status": "ok", "version": __version__, "model_loaded": ml.load_bundle() is not None}


# ------------------------------------------------------------ autentikimi
@app.post("/auth/login", response_model=Token, tags=["autentikimi"])
def login(form: OAuth2PasswordRequestForm = Depends(), db: Session = Depends(get_db)):
    settings = get_settings()
    if login_limiter.is_locked(form.username, settings.login_max_failures, settings.login_lock_seconds):
        raise HTTPException(status.HTTP_429_TOO_MANY_REQUESTS, "Shumë përpjekje të dështuara. Provo më vonë.")
    user = db.scalar(select(User).where(User.username == form.username))
    if user is None or not user.is_active or not verify_password(form.password, user.password_hash):
        login_limiter.fail(form.username)
        # mesazh i njëjtë për përdorues të panjohur dhe fjalëkalim të gabuar
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "Emri i përdoruesit ose fjalëkalimi është i gabuar")
    login_limiter.reset(form.username)
    return Token(access_token=create_access_token(user.username, user.role), role=user.role)


@app.get("/auth/me", response_model=UserOut, tags=["autentikimi"])
def me(user: User = Depends(ANY_USER)):
    return user


@app.get("/users", response_model=list[UserOut], tags=["përdoruesit"])
def list_users(_: User = Depends(ADMIN), db: Session = Depends(get_db)):
    return db.scalars(select(User).order_by(User.id)).all()


@app.post("/users", response_model=UserOut, status_code=201, tags=["përdoruesit"])
def create_user(body: UserCreate, _: User = Depends(ADMIN), db: Session = Depends(get_db)):
    if db.scalar(select(User).where(User.username == body.username)):
        raise HTTPException(409, "Përdoruesi ekziston")
    user = User(username=body.username, password_hash=hash_password(body.password), role=body.role)
    db.add(user)
    db.commit()
    return user


# ------------------------------------------------------------- shpalljet
def listing_select() -> Select:
    return (
        select(
            Listing.id, Source.name.label("source"), Listing.external_id,
            City.name.label("city"), Neighborhood.name.label("neighborhood"),
            Listing.area_m2, Listing.rooms, Listing.floor, Listing.furnished,
            Listing.price_eur, Listing.published_date,
        )
        .join(Source, Source.id == Listing.source_id)
        .join(Neighborhood, Neighborhood.id == Listing.neighborhood_id)
        .join(City, City.id == Neighborhood.city_id)
    )


def to_out(row) -> ListingOut:
    data = row._asdict()
    return ListingOut(**data, price_per_m2=round(data["price_eur"] / data["area_m2"], 2))


def _city_param(city: str | None) -> str | None:
    if city is None:
        return None
    canonical = normalize_city(city)
    if canonical is None:
        raise HTTPException(422, f"Qytet i panjohur: {city}")
    return canonical


SortKey = Literal["published_date", "-published_date", "price_eur", "-price_eur", "area_m2", "-area_m2"]
SORTS = {
    "published_date": Listing.published_date, "-published_date": desc(Listing.published_date),
    "price_eur": Listing.price_eur, "-price_eur": desc(Listing.price_eur),
    "area_m2": Listing.area_m2, "-area_m2": desc(Listing.area_m2),
}


@app.get("/listings", response_model=ListingPage, tags=["shpalljet"])
def list_listings(
    city: str | None = None,
    neighborhood: str | None = Query(None, max_length=60),
    min_price: float | None = Query(None, ge=0),
    max_price: float | None = Query(None, ge=0),
    rooms: int | None = Query(None, ge=1, le=10),
    furnished: bool | None = None,
    date_from: date | None = None,
    date_to: date | None = None,
    sort: SortKey = "-published_date",
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
    _: User = Depends(ANY_USER),
    db: Session = Depends(get_db),
):
    if min_price is not None and max_price is not None and min_price > max_price:
        raise HTTPException(422, "min_price nuk mund të jetë më i madh se max_price")
    # Të gjitha filtrat janë parametra të lidhur (bind) -> pa SQL injection
    conditions = []
    if (c := _city_param(city)) is not None:
        conditions.append(City.name == c)
        if neighborhood:
            conditions.append(Neighborhood.name == normalize_neighborhood(c, neighborhood))
    elif neighborhood:
        conditions.append(Neighborhood.name == neighborhood.strip())
    if min_price is not None:
        conditions.append(Listing.price_eur >= min_price)
    if max_price is not None:
        conditions.append(Listing.price_eur <= max_price)
    if rooms is not None:
        conditions.append(Listing.rooms == rooms)
    if furnished is not None:
        conditions.append(Listing.furnished == furnished)
    if date_from:
        conditions.append(Listing.published_date >= date_from)
    if date_to:
        conditions.append(Listing.published_date <= date_to)

    base = listing_select().where(*conditions)
    total = db.scalar(select(func.count()).select_from(base.subquery()))
    rows = db.execute(base.order_by(SORTS[sort], Listing.id).limit(limit).offset(offset)).all()
    return ListingPage(total=total or 0, limit=limit, offset=offset, items=[to_out(r) for r in rows])


@app.get("/listings/{listing_id}", response_model=ListingOut, tags=["shpalljet"])
def get_listing(listing_id: int, _: User = Depends(ANY_USER), db: Session = Depends(get_db)):
    row = db.execute(listing_select().where(Listing.id == listing_id)).first()
    if row is None:
        raise HTTPException(404, "Shpallja nuk u gjet")
    return to_out(row)


@app.post("/listings", response_model=ListingOut, status_code=201, tags=["shpalljet"])
def create_listing(body: ListingIn, _: User = Depends(WRITER), db: Session = Depends(get_db)):
    listing = insert_listing(db, body)
    if listing is None:
        raise HTTPException(409, "Shpallja me këtë burim dhe external_id ekziston")
    db.commit()
    stats_cache.clear()
    return to_out(db.execute(listing_select().where(Listing.id == listing.id)).one())


@app.patch("/listings/{listing_id}", response_model=ListingOut, tags=["shpalljet"])
def update_listing(listing_id: int, body: ListingUpdate, _: User = Depends(WRITER), db: Session = Depends(get_db)):
    row = db.execute(listing_select().where(Listing.id == listing_id)).first()
    if row is None:
        raise HTTPException(404, "Shpallja nuk u gjet")
    merged = {**row._asdict(), **body.model_dump(exclude_unset=True)}
    merged.pop("id")
    try:
        valid = ListingIn.model_validate(merged)  # i gjithë rekordi rivalidohet
    except ValidationError as exc:
        raise HTTPException(422, first_error(exc)) from None
    listing = db.get(Listing, listing_id)
    listing.neighborhood_id = get_or_create_neighborhood(db, valid.city, valid.neighborhood).id
    for field in ("area_m2", "rooms", "floor", "furnished", "price_eur", "published_date"):
        setattr(listing, field, getattr(valid, field))
    db.commit()
    stats_cache.clear()
    return to_out(db.execute(listing_select().where(Listing.id == listing_id)).one())


@app.delete("/listings/{listing_id}", status_code=204, tags=["shpalljet"])
def delete_listing(listing_id: int, _: User = Depends(ADMIN), db: Session = Depends(get_db)):
    listing = db.get(Listing, listing_id)
    if listing is None:
        raise HTTPException(404, "Shpallja nuk u gjet")
    db.delete(listing)
    db.commit()
    stats_cache.clear()
    return Response(status_code=204)


@app.get("/cities", tags=["shpalljet"])
def cities(_: User = Depends(ANY_USER), db: Session = Depends(get_db)):
    rows = db.execute(
        select(City.name, Neighborhood.name).join(Neighborhood, isouter=True).order_by(City.name, Neighborhood.name)
    ).all()
    out: dict[str, list[str]] = {name: [] for name in CITIES}
    for city, nb in rows:
        if nb:
            out.setdefault(city, []).append(nb)
    return out


# ------------------------------------------------------------ statistikat
def cached(key: str, response: Response, compute):
    value = stats_cache.get(key)
    response.headers["X-Cache"] = "HIT" if value is not None else "MISS"
    if value is None:
        value = compute()
        stats_cache.set(key, value, get_settings().stats_cache_ttl_seconds)
    return value


def _period(stmt, date_from: date | None, date_to: date | None):
    if date_from:
        stmt = stmt.where(Listing.published_date >= date_from)
    if date_to:
        stmt = stmt.where(Listing.published_date <= date_to)
    return stmt


@app.get("/stats/summary", tags=["statistikat"])
def stats_summary(response: Response, _: User = Depends(ANY_USER), db: Session = Depends(get_db)):
    def compute():
        r = db.execute(select(
            func.count(Listing.id), func.avg(Listing.price_eur),
            func.avg(Listing.price_eur / Listing.area_m2), func.avg(Listing.area_m2),
            func.min(Listing.published_date), func.max(Listing.published_date),
        )).one()
        return {
            "listings": r[0], "avg_price_eur": round(r[1] or 0, 2), "avg_price_m2": round(r[2] or 0, 2),
            "avg_area_m2": round(r[3] or 0, 1),
            "first_date": str(r[4]) if r[4] else None, "last_date": str(r[5]) if r[5] else None,
            "rejected_records": db.scalar(select(func.count(RejectedRecord.id))),
        }

    return cached("summary", response, compute)


@app.get("/stats/cities", tags=["statistikat"])
def stats_cities(
    response: Response, date_from: date | None = None, date_to: date | None = None,
    _: User = Depends(ANY_USER), db: Session = Depends(get_db),
):
    def compute():
        stmt = (
            select(City.name, func.count(Listing.id), func.avg(Listing.price_eur),
                   func.avg(Listing.price_eur / Listing.area_m2), func.min(Listing.price_eur),
                   func.max(Listing.price_eur))
            .join(Neighborhood, Neighborhood.id == Listing.neighborhood_id)
            .join(City, City.id == Neighborhood.city_id)
            .group_by(City.name)
            .order_by(desc(func.avg(Listing.price_eur / Listing.area_m2)))
        )
        rows = db.execute(_period(stmt, date_from, date_to)).all()
        return [{"city": r[0], "listings": r[1], "avg_price_eur": round(r[2], 2), "avg_price_m2": round(r[3], 2),
                 "min_price_eur": r[4], "max_price_eur": r[5]} for r in rows]

    return cached(f"cities:{date_from}:{date_to}", response, compute)


@app.get("/stats/neighborhoods", tags=["statistikat"])
def stats_neighborhoods(
    response: Response, city: str, rooms: int | None = Query(None, ge=1, le=10),
    _: User = Depends(ANY_USER), db: Session = Depends(get_db),
):
    canonical = _city_param(city)

    def compute():
        stmt = (
            select(Neighborhood.name, func.count(Listing.id), func.avg(Listing.price_eur),
                   func.avg(Listing.price_eur / Listing.area_m2), func.avg(Listing.area_m2))
            .join(Neighborhood, Neighborhood.id == Listing.neighborhood_id)
            .join(City, City.id == Neighborhood.city_id)
            .where(City.name == canonical)
            .group_by(Neighborhood.name)
            .order_by(desc(func.avg(Listing.price_eur / Listing.area_m2)))
        )
        if rooms:
            stmt = stmt.where(Listing.rooms == rooms)
        return [{"neighborhood": r[0], "listings": r[1], "avg_price_eur": round(r[2], 2),
                 "avg_price_m2": round(r[3], 2), "avg_area_m2": round(r[4], 1)} for r in db.execute(stmt)]

    return cached(f"nb:{canonical}:{rooms}", response, compute)


@app.get("/stats/monthly", tags=["statistikat"])
def stats_monthly(city: str | None = None, _: User = Depends(ANY_USER), db: Session = Depends(get_db)):
    """Rezultatet e agregimit të Spark-ut (city_month_stats)."""
    stmt = select(City.name, CityMonthStat).join(City, City.id == CityMonthStat.city_id)
    if city:
        stmt = stmt.where(City.name == _city_param(city))
    rows = db.execute(stmt.order_by(City.name, CityMonthStat.month)).all()
    return [{"city": name, "month": s.month, "listings": s.listings_count, "avg_price_eur": s.avg_price,
             "median_price_eur": s.median_price, "avg_price_m2": s.avg_price_m2} for name, s in rows]


@app.get("/stats/quality", tags=["cilësia e të dhënave"])
def stats_quality(_: User = Depends(WRITER), db: Session = Depends(get_db)):
    runs = db.scalars(select(EtlRun).order_by(desc(EtlRun.id)).limit(20)).all()
    reasons = db.execute(
        select(RejectedRecord.origin, RejectedRecord.reason, func.count())
        .group_by(RejectedRecord.origin, RejectedRecord.reason)
        .order_by(desc(func.count()))
    ).all()
    return {
        "runs": [{c: getattr(r, c) for c in ("id", "kind", "status", "started_at", "duration_ms", "rows_read",
                                              "rows_valid", "rows_rejected", "rows_duplicate", "rows_inserted")}
                 for r in runs],
        "rejected_by_reason": [{"origin": o, "reason": r, "count": n} for o, r, n in reasons],
    }


@app.get("/rejected", tags=["cilësia e të dhënave"])
def rejected(limit: int = Query(50, ge=1, le=500), _: User = Depends(ADMIN), db: Session = Depends(get_db)):
    rows = db.scalars(select(RejectedRecord).order_by(desc(RejectedRecord.id)).limit(limit)).all()
    return [{"id": r.id, "origin": r.origin, "reason": r.reason, "raw_payload": r.raw_payload,
             "created_at": r.created_at} for r in rows]


# ------------------------------------------------------------------- ML
@app.post("/predict", tags=["machine learning"])
def predict(body: PredictIn, _: User = Depends(ANY_USER), db: Session = Depends(get_db)):
    bundle = ml.load_bundle()
    if bundle is None:
        raise HTTPException(503, "Modeli nuk është trajnuar ende (ekzekuto: python -m rentks.cli train)")
    city = _city_param(body.city)
    item = {**body.model_dump(), "city": city, "neighborhood": normalize_neighborhood(city, body.neighborhood)}
    return {"input": item, **ml.predict(bundle, item)}


@app.get("/ml/metrics", tags=["machine learning"])
def ml_metrics(_: User = Depends(ANY_USER), db: Session = Depends(get_db)):
    out = {}
    for name in ("rf_regressor", "rf_classifier", "kmeans_segments"):
        run = db.scalar(select(ModelRun).where(ModelRun.model_name == name).order_by(desc(ModelRun.id)).limit(1))
        if run:
            out[name] = {"metrics": json.loads(run.metrics_json), "trained_rows": run.trained_rows,
                         "created_at": run.created_at}
    bundle = ml.load_bundle()
    out["segments"] = bundle["segments"] if bundle else []
    return out


@app.post("/ml/train", tags=["machine learning"])
def ml_train(_: User = Depends(ADMIN)):
    try:
        return ml.train()
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from None
