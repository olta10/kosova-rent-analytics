"""Modelet e Machine Learning dhe Data Mining.

1. Regresion (RandomForestRegressor): parashikon qiranë mujore në €.
   Krahasohet me një model bazë naiv (mesatarja €/m² e qytetit × sipërfaqja),
   që të shihet nëse ML sjell vlerë reale.
2. Klasifikim (RandomForestClassifier): e vendos banesën në kategorinë e çmimit
   "e lirë" / "mesatare" / "e shtrenjtë" (kufijtë = tercilet e çmimit në trajnim).
3. Data mining (KMeans): grupon lagjet në segmente tregu sipas €/m²,
   sipërfaqes mesatare dhe pjesës së banesave të mobiluara.

Ekzekutimi:  python -m rentks.ml.models
"""

from __future__ import annotations

import json
import logging
from datetime import datetime
from functools import lru_cache
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
from sklearn.cluster import KMeans
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import RandomForestClassifier, RandomForestRegressor
from sklearn.impute import SimpleImputer
from sklearn.metrics import (
    accuracy_score,
    confusion_matrix,
    f1_score,
    mean_absolute_error,
    mean_absolute_percentage_error,
    mean_squared_error,
    r2_score,
    silhouette_score,
)
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

from rentks.config import get_settings
from rentks.db import get_engine, session_scope
from rentks.models import ModelRun

log = logging.getLogger("rentks.ml")

CAT_FEATURES = ["city", "neighborhood"]
NUM_FEATURES = ["area_m2", "rooms", "floor", "furnished", "months_since_start"]
CLASS_LABELS = ["e lirë", "mesatare", "e shtrenjtë"]
SEGMENT_NAMES = ["Ekonomik", "Mesatar", "I lartë", "Premium"]
TIME_ORIGIN = (2024, 1)
MIN_ROWS = 200
BUNDLE_NAME = "price_models.joblib"

DATASET_QUERY = """
    SELECT c.name AS city, n.name AS neighborhood, l.area_m2, l.rooms, l.floor,
           l.furnished, l.price_eur, l.published_date
    FROM listings l
    JOIN neighborhoods n ON n.id = l.neighborhood_id
    JOIN cities c ON c.id = n.city_id
"""


def bundle_path() -> Path:
    return Path(get_settings().model_dir) / BUNDLE_NAME


def load_dataset() -> pd.DataFrame:
    with get_engine().connect() as conn:
        df = pd.read_sql(DATASET_QUERY, conn, parse_dates=["published_date"])
    return add_features(df)


def add_features(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    dates = pd.to_datetime(df["published_date"])
    df["months_since_start"] = (dates.dt.year - TIME_ORIGIN[0]) * 12 + dates.dt.month - TIME_ORIGIN[1]
    df["furnished"] = df["furnished"].astype(int)
    df["floor"] = pd.to_numeric(df["floor"], errors="coerce")
    return df


def _preprocessor() -> ColumnTransformer:
    return ColumnTransformer([
        ("cat", OneHotEncoder(handle_unknown="ignore"), CAT_FEATURES),
        ("num", SimpleImputer(strategy="median"), NUM_FEATURES),
    ])


def price_class(price: float, thresholds: tuple[float, float]) -> str:
    low, high = thresholds
    return CLASS_LABELS[0] if price <= low else CLASS_LABELS[2] if price > high else CLASS_LABELS[1]


def neighborhood_segments(df: pd.DataFrame, k: int = 4) -> tuple[list[dict], float]:
    agg = (
        df.assign(ppm2=df["price_eur"] / df["area_m2"])
        .groupby(["city", "neighborhood"])
        .agg(listings=("price_eur", "size"), avg_ppm2=("ppm2", "mean"),
             avg_area=("area_m2", "mean"), furnished_share=("furnished", "mean"))
        .reset_index()
    )
    agg = agg[agg["listings"] >= 10].reset_index(drop=True)
    k = min(k, len(agg))
    if k < 2:
        return [], float("nan")
    features = StandardScaler().fit_transform(agg[["avg_ppm2", "avg_area", "furnished_share"]])
    km = KMeans(n_clusters=k, n_init=10, random_state=42).fit(features)
    agg["cluster"] = km.labels_
    # emërtimi i klasterëve sipas €/m² mesatar (nga më i liri te më i shtrenjti)
    order = agg.groupby("cluster")["avg_ppm2"].mean().sort_values().index.tolist()
    names = SEGMENT_NAMES if k == len(SEGMENT_NAMES) else [f"Segmenti {i + 1}" for i in range(k)]
    agg["segment"] = agg["cluster"].map({c: names[i] for i, c in enumerate(order)})
    score = float(silhouette_score(features, km.labels_)) if k < len(agg) else float("nan")
    cols = ["city", "neighborhood", "listings", "avg_ppm2", "avg_area", "furnished_share", "segment"]
    return agg[cols].round(3).to_dict(orient="records"), score


def train(df: pd.DataFrame | None = None, save: bool = True) -> dict:
    df = load_dataset() if df is None else add_features(df)
    if len(df) < MIN_ROWS:
        raise ValueError(f"Duhen të paktën {MIN_ROWS} shpallje për trajnim (janë {len(df)}).")

    X, y = df[CAT_FEATURES + NUM_FEATURES], df["price_eur"]
    X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)

    # --- 1. Regresioni
    regressor = Pipeline([
        ("prep", _preprocessor()),
        ("model", RandomForestRegressor(n_estimators=200, min_samples_leaf=2, n_jobs=-1, random_state=42)),
    ]).fit(X_train, y_train)
    pred = regressor.predict(X_test)

    city_ppm2 = (y_train / X_train["area_m2"]).groupby(X_train["city"]).mean()
    baseline = X_test["city"].map(city_ppm2).fillna(city_ppm2.mean()) * X_test["area_m2"]
    names = regressor.named_steps["prep"].get_feature_names_out()
    importances = regressor.named_steps["model"].feature_importances_
    top = sorted(zip(names, importances, strict=True), key=lambda t: -t[1])[:8]
    reg_metrics = {
        "mae_eur": round(mean_absolute_error(y_test, pred), 2),
        "rmse_eur": round(float(np.sqrt(mean_squared_error(y_test, pred))), 2),
        "mape_pct": round(100 * mean_absolute_percentage_error(y_test, pred), 2),
        "r2": round(r2_score(y_test, pred), 4),
        "baseline_mae_eur": round(mean_absolute_error(y_test, baseline), 2),
        "test_rows": len(y_test),
        "top_features": [{"feature": n, "importance": round(float(v), 4)} for n, v in top],
    }

    # --- 2. Klasifikimi
    thresholds = tuple(float(q) for q in y_train.quantile([1 / 3, 2 / 3]))
    yc_train = y_train.map(lambda p: price_class(p, thresholds))
    yc_test = y_test.map(lambda p: price_class(p, thresholds))
    classifier = Pipeline([
        ("prep", _preprocessor()),
        ("model", RandomForestClassifier(n_estimators=200, min_samples_leaf=2, n_jobs=-1, random_state=42)),
    ]).fit(X_train, yc_train)
    cpred = classifier.predict(X_test)
    clf_metrics = {
        "accuracy": round(accuracy_score(yc_test, cpred), 4),
        "f1_macro": round(f1_score(yc_test, cpred, average="macro"), 4),
        "labels": CLASS_LABELS,
        "confusion_matrix": confusion_matrix(yc_test, cpred, labels=CLASS_LABELS).tolist(),
        "thresholds_eur": [round(t, 2) for t in thresholds],
    }

    # --- 3. Data mining: segmentet e lagjeve
    segments, silhouette = neighborhood_segments(df)
    seg_metrics = {"clusters": len({s["segment"] for s in segments}), "neighborhoods": len(segments),
                   "silhouette": round(silhouette, 4) if silhouette == silhouette else None}

    bundle = {
        "regressor": regressor, "classifier": classifier, "thresholds": thresholds,
        "segments": segments, "trained_at": datetime.now().isoformat(timespec="seconds"),
        "rows": len(df),
    }
    result = {"regression": reg_metrics, "classification": clf_metrics, "clustering": seg_metrics,
              "rows": len(df), "trained_at": bundle["trained_at"]}
    if save:
        path = bundle_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        joblib.dump(bundle, path)
        load_bundle.cache_clear()
        with session_scope() as s:
            for name, metrics in (("rf_regressor", reg_metrics), ("rf_classifier", clf_metrics),
                                  ("kmeans_segments", seg_metrics)):
                s.add(ModelRun(model_name=name, metrics_json=json.dumps(metrics, ensure_ascii=False),
                               trained_rows=len(df)))
    return result


@lru_cache(maxsize=1)
def load_bundle() -> dict | None:
    path = bundle_path()
    return joblib.load(path) if path.exists() else None


def predict(bundle: dict, item: dict) -> dict:
    row = add_features(pd.DataFrame([{**item, "published_date": item.get("published_date") or datetime.now()}]))
    X = row[CAT_FEATURES + NUM_FEATURES]
    price = float(bundle["regressor"].predict(X)[0])
    proba = bundle["classifier"].predict_proba(X)[0]
    classes = bundle["classifier"].classes_
    segment = next((s["segment"] for s in bundle["segments"]
                    if s["city"] == item["city"] and s["neighborhood"] == item["neighborhood"]), None)
    out = {
        "predicted_price_eur": round(price, 2),
        "predicted_price_m2": round(price / item["area_m2"], 2),
        "price_class": str(classes[int(np.argmax(proba))]),
        "class_probabilities": {str(c): round(float(p), 3) for c, p in zip(classes, proba, strict=True)},
        "neighborhood_segment": segment,
        "model_trained_at": bundle["trained_at"],
    }
    asking = item.get("asking_price_eur")
    if asking:
        diff = 100 * (asking - price) / price
        out["asking_vs_predicted_pct"] = round(diff, 1)
        if diff < -10:
            out["assessment"] = "nën vlerën e tregut"
        elif diff > 10:
            out["assessment"] = "mbi vlerën e tregut"
        else:
            out["assessment"] = "në linjë me tregun"
    return out


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    print(json.dumps(train(), ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
