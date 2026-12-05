# Kosova Rent Analytics

**Sistem për procesimin dhe analizën e tregut të qirave të banesave në Kosovë**

Lënda: *Sistemet e procesimit të të dhënave Dizajnuese* · Prof. Dr. Sc. Liridon Hoti · Afati: 08.01.2027

> ⚠️ Të dhënat janë **sintetike** (të gjeneruara me `seed`), jo statistika reale të tregut.

Sistemi merr shpallje qiraje nga dy lloje burimesh: **CSV në batch** (me Apache Spark) dhe **shpallje në kohë reale** (me Apache Kafka).
I validon, i pastron dhe i deduplikon, pastaj i ruan në **PostgreSQL**. Prej tyre nxjerr statistika, parashikim çmimi me
**Machine Learning** dhe segmente tregu me **data mining**. Gjithçka ekspozohet përmes një **REST API** të sigurt (JWT + role)
dhe një **dashboard-i** interaktiv.

```
CSV ──► Spark ETL ──► stg_listings ──MERGE──► PostgreSQL ◄── Kafka consumer ◄── Kafka ◄── Producer
                                                  │
                                    ML (RF + KMeans) ──► FastAPI (JWT, role) ──► Streamlit
```

## Teknologjitë dhe versionet

| Shtresa | Teknologjia |
|---|---|
| Gjuha | Python 3.11–3.13 (Docker: 3.12) |
| Procesimi batch | Apache Spark 4.0 (PySpark), Java 17/21 |
| Stream | Apache Kafka 3.8 (KRaft), confluent-kafka |
| Databaza | PostgreSQL 16 (Docker/K8s), SQLite (lokal/teste), SQLAlchemy 2 |
| API | FastAPI, Pydantic 2, PyJWT |
| ML | scikit-learn (RandomForest, KMeans), pandas |
| UI | Streamlit, Plotly |
| DevOps | Docker, Docker Compose, Kubernetes, GitHub Actions |
| Testimi | pytest (69 teste), ruff |

Versionet e saktë janë te `requirements.txt`.

## Struktura

```
rentks/
  catalog.py          rregullat e biznesit + qytetet/lagjet (një burim i vetëm i së vërtetës)
  config.py           konfigurimi nga .env (pa sekrete në kod)
  db.py, models.py    lidhja me DB dhe modeli relacional (3NF, PK/FK/UNIQUE/CHECK, indekse)
  validation.py       validimi i një shpalljeje (API + Kafka)
  loader.py           MERGE staging→tabela, insert idempotent, auditim
  datagen.py          gjeneratori i të dhënave sintetike (me gabime të qëllimshme)
  etl/spark_batch.py  Spark ELT: extract → clean → validate → dedup → load → merge → aggregate
  streaming/          Kafka producer dhe consumer (dead-letter topic)
  ml/models.py        regresion, klasifikim, KMeans
  api/                FastAPI: auth, role, CRUD, statistika, ML
  dashboard/app.py    Streamlit
  benchmark.py        matjet e performancës
  cli.py              të gjitha komandat
tests/                69 teste automatike
docs/                 dokumentimi teknik (01–08), SQL demo, evidenca
k8s/                  manifestet e Kubernetes
compose.yaml, Dockerfile, .github/workflows/ci.yml
```

## Dokumentimi (sipas pikave të PDF-së)

| PDF | Dokumenti |
|---|---|
| 2.1 Analiza dhe kërkesat | [docs/01_SPECIFIKIMI.md](docs/01_SPECIFIKIMI.md) |
| 2.2 Arkitektura | [docs/02_ARKITEKTURA.md](docs/02_ARKITEKTURA.md) |
| 2.3 Modeli i të dhënave | [docs/03_MODELI_I_TE_DHENAVE.md](docs/03_MODELI_I_TE_DHENAVE.md), [docs/sql/pyetje_demo.sql](docs/sql/pyetje_demo.sql) |
| 2.4 Procesimi | [docs/02_ARKITEKTURA.md](docs/02_ARKITEKTURA.md) §2.2, `rentks/etl/`, `rentks/streaming/` |
| 2.5 API | http://localhost:8000/docs (Swagger) |
| 2.6 Siguria | [docs/04_SIGURIA.md](docs/04_SIGURIA.md) |
| 2.7 Performanca | [docs/05_PERFORMANCA.md](docs/05_PERFORMANCA.md) |
| 2.8 Testimi | [docs/06_TESTIMI.md](docs/06_TESTIMI.md) |
| 2.9 Analitika dhe ML | [docs/07_ANALITIKA_ML.md](docs/07_ANALITIKA_ML.md) |
| 2.10 Vendosja | ky README, `compose.yaml`, `k8s/`, `.github/workflows/ci.yml` |
| 5 Mbrojtja | [docs/08_MBROJTJA.md](docs/08_MBROJTJA.md) |

---

## A. Nisja lokale në Windows (pa Docker)

Kërkohet: **Python 3.11–3.13**, **Java 17 ose 21**. Java 24 NUK funksionon me Spark-un. Shkarko Temurin 21 nga
https://adoptium.net, ose shih seksionin "Probleme të shpeshta".

```powershell
py -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt

.\.venv\Scripts\python.exe -m rentks.cli setup-env          # krijon .env (shfaq fjalëkalimin e adminit)
.\.venv\Scripts\python.exe -m rentks.cli generate-data      # data/raw/listings.csv (20 000 rreshta)
.\.venv\Scripts\python.exe -m rentks.cli init-db            # tabelat + admin
.\.venv\Scripts\python.exe -m rentks.cli etl                # Spark ETL
.\.venv\Scripts\python.exe -m rentks.cli train              # modelet ML
```

Pastaj, në dy terminale të ndara:

```powershell
.\.venv\Scripts\python.exe -m uvicorn rentks.api.main:app --port 8000
.\.venv\Scripts\python.exe -m streamlit run rentks/dashboard/app.py
```

- API + Swagger: http://localhost:8000/docs
- Dashboard: http://localhost:8501. Hyr me `admin` dhe fjalëkalimin nga `.env` (`ADMIN_PASSWORD`).

Krijo përdorues të tjerë për të provuar rolet:

```powershell
.\.venv\Scripts\python.exe -m rentks.cli create-user analisti --role analyst
.\.venv\Scripts\python.exe -m rentks.cli create-user vizitori --role viewer
```

Testet dhe performanca:

```powershell
.\.venv\Scripts\python.exe -m pytest -v
.\.venv\Scripts\python.exe -m rentks.cli benchmark
```

## B. Mjedisi i plotë me Docker Compose (PostgreSQL + Kafka + Spark)

Kërkohet: **Docker Desktop**.

```powershell
.\.venv\Scripts\python.exe -m rentks.cli setup-env     # vetëm nëse s'ke .env
docker compose up --build -d
docker compose ps
```

Radha e nisjes ndiqet automatikisht: `postgres` → `init` (tabelat + CSV) → `etl` (Spark) → `train` (ML) → `api` → `dashboard`.
Paralelisht nisen `kafka` → `consumer`.

```powershell
docker compose logs etl                                       # rezultati i Spark ETL
docker compose run --rm producer --count 200 --rate 10        # dërgo shpallje në Kafka
docker compose logs -f consumer                               # shih stream processing
docker compose exec postgres psql -U rentks -d rentks         # SQL direkt
docker compose down                                           # ndal (shto -v për të fshirë të dhënat)
```

## C. Kubernetes (Docker Desktop → Settings → Kubernetes → Enable)

```powershell
docker compose build                                          # krijon imazhin rentks:latest
kubectl apply -f k8s/00-namespace-config.yaml
powershell -ExecutionPolicy Bypass -File k8s\create-secret.ps1   # Secret nga .env
kubectl apply -f k8s/10-postgres-kafka.yaml
kubectl -n rentks wait --for=condition=ready pod -l app=postgres --timeout=180s
kubectl apply -f k8s/20-pipeline-job.yaml
kubectl -n rentks wait --for=condition=complete job/pipeline --timeout=600s
kubectl apply -f k8s/30-services.yaml
kubectl -n rentks get pods,svc,hpa
```

- API: http://localhost:30800/docs · Dashboard: http://localhost:30851
- Producer demo: `kubectl -n rentks create job --from=cronjob/producer producer-demo`
- HPA kërkon `metrics-server`. Pa të, HPA tregon `<unknown>`, por API mbetet me 2 replika.

## D. CI/CD

`.github/workflows/ci.yml` ekzekutohet në çdo push dhe PR:

1. **lint-and-test**: ruff + 69 teste (me Java 17 për Spark)
2. **integration-postgres**: PostgreSQL real → init → generate → Spark ETL (JDBC) → ML → benchmark (artefakt)
3. **docker**: build i imazhit, smoke test, validim i `compose.yaml` dhe i manifesteve K8s (kubeconform)

## Probleme të shpeshta

| Problemi | Zgjidhja |
|---|---|
| `getSubject is not supported` | Java 24 nuk funksionon me Spark. Instalo Java 21 dhe vendos `JAVA_HOME` (shih më poshtë) |
| `Python worker failed to connect back` | ekzekuto me Python-in e `.venv`; Windows Firewall mund të kërkojë leje për python.exe |
| `JWT_SECRET … Field required` | mungon `.env`: `python -m rentks.cli setup-env` |
| Dashboard: "API-ja nuk përgjigjet" | nis uvicorn-in para dashboard-it |
| `/predict` kthen 503 | `python -m rentks.cli train` |

Përdorimi i Java 21 vetëm për sesionin aktual në PowerShell, pa ndryshuar sistemin:

```powershell
$env:JAVA_HOME = "C:\Users\<ti>\.jdks\jdk-21.0.13.1+2"
$env:PATH = "$env:JAVA_HOME\bin;$env:PATH"
```

## Kufizimet

- Të dhënat janë sintetike; metrikat ML ilustrojnë metodën, jo tregun real (`docs/07_ANALITIKA_ML.md` §7.6).
- HTTP pa TLS; cache dhe kufizuesi i login-it janë në memorie për çdo proces (`docs/04_SIGURIA.md`).
- Spark-u ekzekutohet në `local[*]`; për 20k rreshta kostoja fikse e Spark-ut dominon (`docs/05_PERFORMANCA.md` §5.5).
- PostgreSQL në një instancë (pa replika).

## Burimet e jashtme

Bibliotekat open-source të listuara te `requirements.txt` (licenca Apache 2.0 / BSD / MIT).
Imazhet Docker zyrtare: `python`, `postgres`, `apache/kafka`. Driver-i JDBC i PostgreSQL (BSD-2).
Nuk u përdor asnjë grup të dhënash i jashtëm.
