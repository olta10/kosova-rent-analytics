"""Testet e modeleve ML: saktësia minimale, krahasimi me modelin bazë, riprodhueshmëria."""

from __future__ import annotations

import pandas as pd
import pytest
from pydantic import ValidationError

from rentks.datagen import generate, to_message
from rentks.ml.models import CLASS_LABELS, predict, price_class, train
from rentks.validation import ListingIn


@pytest.fixture(scope="module")
def dataset() -> pd.DataFrame:
    rows = []
    for raw in generate(3000, seed=11):
        try:
            rows.append(ListingIn.model_validate(to_message(raw)).model_dump())
        except ValidationError:
            pass
    return pd.DataFrame(rows).drop_duplicates(["source", "external_id"])


def test_regression_beats_baseline(dataset):
    result = train(dataset, save=False)
    reg = result["regression"]
    assert reg["r2"] > 0.8
    assert reg["mae_eur"] < reg["baseline_mae_eur"]  # ML duhet të jetë më i mirë se modeli naiv


def test_classification_and_clustering(dataset):
    result = train(dataset, save=False)
    clf = result["classification"]
    assert clf["accuracy"] > 0.6  # dukshëm mbi rastësinë (0.33)
    assert sum(map(sum, clf["confusion_matrix"])) == result["regression"]["test_rows"]
    assert result["clustering"]["clusters"] == 4


def test_training_is_reproducible(dataset):
    a = train(dataset, save=False)["regression"]["mae_eur"]
    b = train(dataset, save=False)["regression"]["mae_eur"]
    assert a == b


def test_too_few_rows(dataset):
    with pytest.raises(ValueError, match="të paktën"):
        train(dataset.head(50), save=False)


@pytest.mark.parametrize("price,label", [(100, "e lirë"), (420, "e lirë"), (500, "mesatare"), (900, "e shtrenjtë")])
def test_price_class_boundaries(price, label):
    assert price_class(price, (420.0, 645.0)) == label
    assert label in CLASS_LABELS


def test_predict_bigger_flat_costs_more(dataset):
    from rentks.ml import models as ml

    train(dataset, save=True)
    bundle = ml.load_bundle()
    base = {"city": "Prishtinë", "neighborhood": "Qendër", "rooms": 2, "floor": 3, "furnished": True}
    small = predict(bundle, {**base, "area_m2": 45})["predicted_price_eur"]
    big = predict(bundle, {**base, "area_m2": 110, "rooms": 4})["predicted_price_eur"]
    assert big > small
