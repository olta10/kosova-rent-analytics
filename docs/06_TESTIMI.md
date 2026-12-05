# 6. Testimi dhe verifikimi i rezultateve (PDF 2.8)

## 6.1 Si ekzekutohen

```powershell
.\.venv\Scripts\python.exe -m pytest -v
```

Rezultati i fundit: **69 teste, të gjitha kaluan** (`docs/evidence/test_results.txt`).
Testet e Spark-ut kërkojnë Java 17/21. Nëse Spark-u nuk niset, anashkalohen dhe shfaqen si SKIPPED.
CI (GitHub Actions) i ekzekuton të gjitha në çdo push, plus integrimin me PostgreSQL real.

| Skedari | Çka teston | Nr. |
|---|---|---|
| `test_validation.py` | rregullat e validimit, normalizimi, rastet kufitare | 33 |
| `test_spark_etl.py` | pastrimi/riparimi, arsyet e refuzimit, deduplikimi, agregimi, ETL i plotë + idempotenca | 5 |
| `test_storage_and_stream.py` | CHECK/FK në DB, MERGE idempotent, Kafka consumer (insert, dublikatë, JSON i prishur) | 5 |
| `test_api.py` | login, JWT, rolet, CRUD, 404/409/422/429, filtra, SQL injection, cache, ML përmes API | 17 |
| `test_ml.py` | R² > 0.8, ML > modeli bazë, klasifikimi, riprodhueshmëria, kufijtë e klasave | 9 |

## 6.2 Rastet kryesore të testimit

| # | Hyrja | Rezultati i pritur | Rezultati i marrë | Testi |
|---|---|---|---|---|
| T1 | CSV me 20 602 rreshta (me gabime të futura) | të pavlefshmit refuzohen me arsye, dublikatat hiqen | 19 051 të vlefshëm, 981 të refuzuar, 570 dublikata | `etl_run_1.txt` |
| T2 | I njëjti CSV, ri-ekzekutim | 0 rreshta të rinj | `rows_inserted: 0` | `etl_run_2_idempotent.txt` |
| T3 | `price_eur = "450 €"` | riparohet në 450.0 | 450.0 | `test_valid_and_repaired_rows` |
| T4 | `published_date = "15/03/2025"` | riparohet në 2025-03-15 | 2025-03-15 | `test_valid_and_repaired_rows` |
| T5 | `city = "PRISHTINA"`, `neighborhood = "ulpianë"` | Prishtinë / Ulpianë | Prishtinë / Ulpianë | `test_valid_and_repaired_rows` |
| T6 | 7 rreshta të pavlefshëm të ndryshëm | 7 refuzime me 7 arsye të sakta | 7/7 | `test_rejection_reasons` |
| T7 | `area_m2` = 15 / 14.9 / 500 / 500.1 | pranohet / refuzohet / pranohet / refuzohet | si pritej | `test_boundaries` |
| T8 | 20 m², 1500 € (75 €/m²) | refuzohet (rregulli €/m²) | 422 / refuzuar | `test_price_per_m2_rule` |
| T9 | data e ardhshme | refuzohet | refuzuar | `test_future_date_rejected` |
| T10 | INSERT direkt në DB me çmim −5 | DB e refuzon (CHECK) | IntegrityError | `test_check_constraint_enforced_by_database` |
| T11 | Mesazh Kafka valid, dërguar dy herë | inserted, pastaj duplicate | inserted → duplicate | `test_stream_insert_then_duplicate` |
| T12 | Mesazh Kafka `{not json` | rejected + regjistrim | rejected "JSON i pavlefshëm" | `test_stream_rejects_invalid_and_bad_json` |
| T13 | POST → GET → PATCH → DELETE | 201 → 200 → 200 → 204 → 404 | si pritej | `test_crud_lifecycle` |
| T14 | PATCH `price_eur=5000` (83 €/m²) | 422 | 422 | `test_crud_lifecycle` |
| T15 | viewer bën POST; analyst bën DELETE | 403; 403 | 403; 403 | `test_role_permissions`, `test_crud_lifecycle` |
| T16 | pa token / token i falsifikuar | 401 / 401 | 401 / 401 | `test_requires_token_and_rejects_forged_token` |
| T17 | 5 fjalëkalime të gabuara, pastaj i sakti | 429 | 429 | `test_login_lockout_after_failures` |
| T18 | `neighborhood = x' OR '1'='1` | 0 rezultate, DB e paprekur | total 0, numri i shpalljeve i pandryshuar | `test_sql_injection_attempt_is_harmless` |
| T19 | `min_price=500&max_price=100`; `limit=10000` | 422; 422 | 422; 422 | `test_filter_validation` |
| T20 | `/stats/cities` dy herë, pastaj POST | MISS → HIT → MISS | si pritej | `test_stats_cache_hit_and_invalidation` |
| T21 | Shuma e shpalljeve sipas qytetit | = totali i `/listings` | i barabartë | `test_stats_cities_consistent_with_listings` |
| T22 | Trajnim ML mbi 3000 shpallje | R² > 0.8, MAE < MAE i modelit bazë | R² ≈ 0.9 | `test_regression_beats_baseline` |
| T23 | Banesë 110 m² kundrejt 45 m² | çmimi i parashikuar më i lartë | po | `test_predict_bigger_flat_costs_more` |

## 6.3 Testimi i dashboard-it

Dashboard-i u testua me `streamlit.testing.v1.AppTest` kundër API-së live:

| Rasti | Rezultati |
|---|---|
| Hyrja si admin | 6 tab-e, 0 exception, KPI: 19 051 shpallje |
| Hyrja si viewer | 4 tab-e (pa CRUD dhe cilësi të dhënash) |
| Formulari i parashikimit | "808 €, e shtrenjtë", pa gabime |
| Ndryshimi i filtrit të qytetit → Prizren | tabela me 5 lagje |

Testimi manual për mbrojtjen: listë kontrolli te `07_MBROJTJA.md`.

## 6.4 Gabimet e identifikuara gjatë zhvillimit dhe trajtimi i tyre

| # | Gabimi | Shkaku | Zgjidhja |
|---|---|---|---|
| G1 | Spark nuk nisej: `getSubject is not supported` | Java 24 nuk mbështetet nga Hadoop/Spark 4.0 | përdoret Java 17/21 (Docker: 17; lokalisht Temurin 21) |
| G2 | `UnsatisfiedLinkError NativeIO$Windows.access0` | Hadoop në Windows kërkon `winutils.exe`/`hadoop.dll` | në Windows CSV lexohet me Python dhe i jepet Spark-ut; në Linux/Docker përdoret lexuesi nativ |
| G3 | `Python worker failed to connect back` | Spark-u nuk e gjente Python-in e venv-it | `PYSPARK_PYTHON = sys.executable` |
| G4 | Ri-ekzekutimi i ETL-së dyfishonte `rejected_records` | regjistrimi pa kontroll ekzistence | kontrollohet `raw_payload` ekzistues (idempotencë) |
| G5 | Plani `EXPLAIN` pa indeks dilte i njëjtë me atë me indeks | driver-i SQLite ripërdorte deklaratën e përgatitur | koment unik në SQL për çdo variant |
| G6 | Gabimi i parsimit të JSON kthente `{"detail":…}` dhe jo formatin standard | handler-i ishte regjistruar për klasën e FastAPI, jo të Starlette | handler për `starlette.exceptions.HTTPException` |
| G7 | Testi kufitar `area_m2=500` dështonte | 400 € / 500 m² = 0.8 €/m² < 1 (rregulli €/m²), pra gabim në test, jo në kod | testi përdor çmim konsistent |
