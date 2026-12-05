# 8. Plani i mbrojtjes (PDF 5)

## 8.1 Skenari i demonstrimit (~12 minuta)

| Hapi | Çfarë tregon | Komanda / veprimi |
|---|---|---|
| 1 | Sistemi është ngritur | `docker compose ps`: postgres, kafka, api, consumer, dashboard janë `healthy/running`; init, etl dhe train janë `exited (0)` |
| 2 | Burimi i të dhënave | hap `data/raw/listings.csv` dhe trego rreshtat me "450 €", "Prishtina", "15/03/2025" |
| 3 | Spark ETL | `docker compose run --rm etl` → numrat read/valid/rejected/duplicate/inserted |
| 4 | Idempotenca | ekzekutoje përsëri → `rows_inserted: 0` |
| 5 | Databaza | `docker compose exec postgres psql -U rentks -d rentks`, pastaj pyetjet 1, 4, 5 nga `docs/sql/pyetje_demo.sql` |
| 6 | Stream processing | `docker compose run --rm producer --count 50 --rate 5`; në dashboard → Cilësia shfaqet rreshti `stream-kafka` dhe rritet numri i shpalljeve |
| 7 | API dhe siguria | http://localhost:8000/docs: GET pa token → 401; login si viewer → POST → 403; login si analyst → POST 201 |
| 8 | Dashboard | http://localhost:8501: KPI, grafiku mujor, lagjet, filtrat, eksporti CSV |
| 9 | ML | tab-i Parashikimi: 75 m² në Arbëri, 650 € → vlerësimi; metrikat dhe matrica e konfuzionit |
| 10 | Testet | `pytest -v` → 69 passed |
| 11 | Performanca | `python -m rentks.cli benchmark` → me/pa indeks, me/pa cache |
| 12 | CI/CD dhe K8s | GitHub → Actions (jeshile); `kubectl -n rentks get pods` |

## 8.2 Ndryshime që profesori mund të kërkojë live, dhe ku bëhen

| Kërkesa | Ku ndryshon | Çfarë duhet të ndryshosh |
|---|---|---|
| "Shto fushën `has_parking`" | `models.py` (kolonë), `validation.py` (`has_parking: bool = False`), `stg_listings`, `MERGE_SQL`, `spark_batch.py` (`normalize`), `api/schemas.py` (`ListingOut`, `ListingUpdate`), `listing_select()` | fshi DB-në lokale ose shto kolonën me `ALTER TABLE`, pastaj ri-ekzekuto ETL-në |
| "Ndrysho kufirin e çmimit në 20 000 €" | `catalog.py → PRICE_MAX` | një vend i vetëm; vlen për Spark, API, consumer dhe CHECK (në DB të re) |
| "Shto filtrin sipas katit" | `api/main.py → list_listings` (parametri `floor_min`) + `dashboard/app.py` | 3–4 rreshta |
| "Shto qytetin Vushtrri" | `catalog.py → CITIES, CITY_ALIASES, NEIGHBORHOODS` | ri-ekzekuto `init-db` |
| "Ekzekuto një pyetje të re" | `psql` ose `docs/sql/pyetje_demo.sql` | p.sh. mesatarja sipas numrit të dhomave |
| "Ndrysho validimin e datës" | `catalog.py → MIN_PUBLISHED` | – |

**Këshillë:** provoji këto ndryshime vetë të paktën një herë para mbrojtjes.

## 8.3 Vendimi teknik për t'u arsyetuar (shembull)

**Pse ELT me tabelë staging dhe MERGE idempotent, dhe jo insert direkt nga Spark në `listings`?**

1. Spark-u nuk e mbështet `UPSERT` me JDBC. Një `append` direkt dështon te çelësi UNIQUE sapo shfaqet një dublikatë.
2. Staging-u lejon shkrim paralel e të shpejtë, ndërsa bashkimin e bën DB-ja me një SQL të vetëm transaksional.
3. `NOT EXISTS` e bën procesin idempotent: nëse ETL-ja dështon në mes ose ri-ekzekutohet, rezultati është i saktë.
   Prova: `etl_run_2_idempotent.txt` dhe `test_full_etl_run_is_idempotent`.

Vendime të tjera që mund të pyeten: pse Kafka (2.4 te `02_ARKITEKTURA.md`), pse `price_per_m2` nuk ruhet (3NF),
pse commit i offset-it pas DB-së (at-least-once + UNIQUE = effectively-once).

## 8.4 Struktura e prezantimit (10–12 slide)

1. Titulli, grupi, lënda
2. Problemi dhe objektivat (01_SPECIFIKIMI 1.1–1.2)
3. Aktorët, rolet, kërkesat kryesore (KF1–KF11)
4. Arkitektura: diagrami i shtresave (02_ARKITEKTURA 2.1)
5. Rrjedha e të dhënave: batch + stream
6. Modeli i të dhënave: ERD, normalizimi, kufizimet
7. Procesimi me Spark: rregullat e pastrimit, numrat 20 602 → 19 051
8. Siguria: tabela e rreziqeve
9. Performanca: indeksi (SQLite ~19×, PostgreSQL 1 115 kundrejt 2 488 rreshta të lexuar), cache (SQL eliminohet)
10. ML: R² 0.93, MAE 52 € kundrejt 77 €, saktësia 86%, segmentet
11. Testimi: 69 teste, gabimet G1–G7 dhe trajtimi
12. Kufizimet dhe hapat e ardhshëm (të dhëna reale, TLS, Redis, klaster Spark)

## 8.5 Lista e kontrollit para mbrojtjes

- [ ] `docker compose up --build` punon në kompjuterin që do të përdoret në mbrojtje
- [ ] benchmark-u u ri-ekzekutua dhe numrat në prezantim janë të tutë
- [ ] CI në GitHub është jeshile
- [ ] secili anëtar i grupit di të shpjegojë të paktën: ETL-në, API-në/sigurinë, ML-në
- [ ] u provuan ndryshimet live nga 8.2
