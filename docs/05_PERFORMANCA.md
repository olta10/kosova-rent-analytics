# 5. Performanca, shkallëzueshmëria dhe besueshmëria (PDF 2.7)

Të gjitha numrat më poshtë janë **matje reale** të marra me `python -m rentks.cli benchmark --runs 50`.
Dalja e plotë gjendet te `docs/evidence/benchmark_sqlite.json` dhe `docs/evidence/benchmark_output.txt`.
Mjedisi: Windows 11, Python 3.13, SQLite, 19 051 shpallje, 05.12.2026.
Në kompjuterin tënd numrat do të ndryshojnë. **Ri-ekzekutoje benchmark-un para mbrojtjes** dhe përdor numrat e tu.
CI-ja e ekzekuton të njëjtin benchmark mbi PostgreSQL (artefakti `benchmark-postgres`).

## 5.1 Optimizimi 1: indeksi i përbërë

Pyetja përfaqësuese (statistikat e lagjeve në dashboard): çmimi mesatar sipas lagjes në Prishtinë,
12 muajt e fundit, banesa me 2 dhoma.

| Varianti | Mediana | p95 | Plani i ekzekutimit |
|---|---|---|---|
| Me `ix_listings_neighborhood_date` | **0.82 ms** | 1.59 ms | `SEARCH l USING INDEX ix_listings_neighborhood_date (neighborhood_id=? AND published_date>?)` |
| Pa të | 14.89 ms | 15.71 ms | `SEARCH l USING INDEX ix_listings_published_date (published_date>?)` |

Indeksi i përbërë e bën pyetjen **~18× më të shpejtë**. Pa të, DB-ja duhet të lexojë të gjitha shpalljet
e vitit të fundit dhe t'i filtrojë sipas lagjes. Me të, shkon drejt e te lagjet e qytetit.

## 5.2 Optimizimi 2: cache për statistikat

`GET /stats/cities` agregon të gjitha shpalljet në çdo thirrje. Rezultati ruhet në cache për 60 sekonda,
dhe cache-i pastrohet automatikisht pas çdo krijimi, ndryshimi ose fshirjeje. Header-i `X-Cache: HIT/MISS` e bën
efektin të dukshëm edhe në Swagger.

| Varianti | Mediana (në proces, përfshirë HTTP + JWT) |
|---|---|
| Pa cache (MISS) | 12.84 ms |
| Me cache (HIT) | **2.66 ms** (~4.8× më shpejt) |

## 5.3 Optimizimi 3: ngarkimi në grup (ELT)

Spark-u nuk fut rresht pas rreshti. Shkruan në `stg_listings` me JDBC (`batchsize=5000`, paralelisht nga
partition-et), pastaj një `INSERT … SELECT … WHERE NOT EXISTS` i vetëm bën bashkimin brenda DB-së.

## 5.4 Matja e procesimit

| Operacioni | Rreshta | Kohëzgjatja | Burimi |
|---|---|---|---|
| Spark batch ETL (ekzekutimi i parë) | 20 602 → 19 051 të futura | 36.7 s | `etl_runs` |
| Spark batch ETL (ri-ekzekutim, 0 të reja) | 20 602 | 36.8 s | `etl_runs` |
| Trajnimi ML (RF regresion + klasifikim + KMeans) | 19 051 | ~12 s | `time python -m rentks.cli train` |

## 5.5 Pengesat e identifikuara

1. **Kostoja fikse e Spark-ut.** Për 20k rreshta, pjesa më e madhe e 36 sekondave është nisja e JVM-së,
   planifikimi dhe (lokalisht në Windows) kalimi i të dhënave nga Python te JVM. pandas do ta bënte këtë në
   më pak se 2 s. Spark-u justifikohet kur vëllimi rritet (miliona rreshta, shumë skedarë),
   sepse i njëjti kod shkallëzohet në klaster.
2. **SQLite lokalisht.** Ka një shkrues të vetëm. Prandaj në Docker/K8s përdoret PostgreSQL.
3. **Agregimet në kohë reale** në `/stats/*` skanojnë tabelën. Zgjidhjet: cache (e implementuar) dhe tabela të
   para-agreguara nga Spark (`city_month_stats`, e implementuar).
4. **Consumer-i fut një mesazh për transaksion.** Kjo është e thjeshtë dhe e sigurt, por kufizon throughput-in.
   Përmirësimi: commit në grupe prej 100.

## 5.6 Kufijtë dhe shkallëzimi

| Komponenti | Si shkallëzohet | Kufiri aktual |
|---|---|---|
| API | horizontalisht (HPA 2–5 replika, pa gjendje falë JWT) | cache/limiter për çdo proces |
| Kafka consumer | 1 consumer për partition (3 partition) | 3 consumer paralelë |
| Spark | `SPARK_MASTER` → klaster Spark / K8s | `local[*]` në një nyje |
| PostgreSQL | vertikalisht; replika leximi | 1 instancë (pikë e vetme dështimi) |
| ML | trajnim offline (Job); inferencë në API | modeli në memorie për çdo proces |

## 5.7 Besueshmëria

- ETL **idempotent**: ri-ekzekutimi jep `rows_inserted: 0` (`docs/evidence/etl_run_2_idempotent.txt`).
- Dështimet e ETL-së regjistrohen me `status=failed` dhe mesazh në `etl_runs`.
- Consumer: commit i offset-it pas commit-it në DB, pra pas rinisjes nuk humbet asnjë mesazh.
- Compose/K8s: `healthcheck`, `readinessProbe`, `livenessProbe`, `restart: unless-stopped`.
