# 5. Performanca, shkallëzueshmëria dhe besueshmëria (PDF 2.7)

Të gjitha numrat më poshtë janë **matje reale** të marra me `python -m rentks.cli benchmark`, më 05.12.2026, në dy mjedise:

| Mjedisi | DB | Shpallje | Raporti |
|---|---|---|---|
| Windows 11, Python 3.13 (lokal), 50 matje | SQLite | 19 051 | `docs/evidence/benchmark_sqlite.json` |
| Docker Desktop, Python 3.12 (kontejneri `api`), 30 matje | PostgreSQL 16 | 19 085 | `docs/evidence/benchmark_postgresql.json` |

Në kompjuterin tënd numrat do të ndryshojnë. **Ri-ekzekutoje benchmark-un para mbrojtjes** dhe përdor numrat e tu:
`docker compose exec api python -m rentks.cli benchmark`. CI-ja e ekzekuton të njëjtin benchmark mbi PostgreSQL
(artefakti `benchmark-postgres`).

## 5.1 Optimizimi 1: indeksi i përbërë

Pyetja përfaqësuese (statistikat e lagjeve në dashboard): çmimi mesatar sipas lagjes në Prishtinë,
12 muajt e fundit, banesa me 2 dhoma.

| DB | Me `ix_listings_neighborhood_date` | Pa të | Përmirësimi |
|---|---|---|---|
| SQLite | **0.83 ms** (p95 1.09) | 15.54 ms (p95 18.09) | ~19× |
| PostgreSQL | **1.27 ms** (p95 1.78) | 1.53 ms (p95 1.99) | ~1.2× |

Planet e ekzekutimit (`EXPLAIN QUERY PLAN` / `EXPLAIN ANALYZE`):

- **SQLite me indeks:** `SEARCH l USING INDEX ix_listings_neighborhood_date (neighborhood_id=? AND published_date>?)`.
  **Pa të:** `SEARCH l USING INDEX ix_listings_published_date (published_date>?)`, pra lexon të gjitha shpalljet e vitit
  dhe filtron lagjen më pas.
- **PostgreSQL me indeks:** `Nested Loop` → `Index Scan using ix_listings_neighborhood_date`, që lexon **1 115** rreshta.
  **Pa të:** `Bitmap Index Scan on ix_listings_published_date` → `Hash Join`, që lexon **2 488** rreshta.

Interpretimi: në të dyja DB-të, indeksi i përbërë e përgjysmon numrin e rreshtave të lexuar.
SQLite përfiton shumë, sepse ka vetëm *nested loop*. PostgreSQL e kompenson mungesën e indeksit me *hash join*,
prandaj me 19 mijë rreshta fitimi është i vogël. Numri i rreshtave pa indeks rritet në mënyrë lineare me të dhënat,
kurse me indeks rritet vetëm sa shpalljet e lagjeve të kërkuara. Kështu, fitimi bëhet më i madh sa më shumë të rritet tabela.

## 5.2 Optimizimi 2: cache për statistikat

`GET /stats/cities` agregon të gjitha shpalljet në çdo thirrje. Rezultati ruhet në cache për 60 sekonda,
dhe cache-i pastrohet automatikisht pas çdo krijimi, ndryshimi ose fshirjeje. Header-i `X-Cache: HIT/MISS` e bën
efektin të dukshëm edhe në Swagger.

Matja bëhet mbi handler-in e endpoint-it (pyetja SQL + cache), pa shtresën HTTP:

| DB | Pa cache (MISS) | Me cache (HIT) |
|---|---|---|
| SQLite | 8.93 ms | **0.003 ms** |
| PostgreSQL | 6.65 ms | **0.003 ms** |

Me cache, pyetja SQL eliminohet plotësisht. Koha që mbetet për klientin është vetëm ajo e HTTP-së dhe e verifikimit të JWT-së.

## 5.3 Optimizimi 3: ngarkimi në grup (ELT)

Spark-u nuk fut rresht pas rreshti. Shkruan në `stg_listings` me JDBC (`batchsize=5000`, paralelisht nga
partition-et), pastaj një `INSERT … SELECT … WHERE NOT EXISTS` i vetëm bën bashkimin brenda DB-së.

## 5.4 Matja e procesimit

| Operacioni | Rreshta | Kohëzgjatja | Burimi |
|---|---|---|---|
| Spark batch ETL lokal (Windows, SQLite) | 20 602 → 19 051 të futura | 36.7 s | `etl_runs` |
| Spark batch ETL në Docker (JDBC → PostgreSQL) | 20 602 → 19 051 të futura | 14.5 s | `etl_runs` |
| Spark batch ETL lokal, ri-ekzekutim (0 të reja) | 20 602 | 36.8 s | `etl_runs` |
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
