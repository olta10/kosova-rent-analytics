# 2. Arkitektura e sistemit (PDF 2.2)

## 2.1 Arkitektura logjike: shtresat

```mermaid
flowchart LR
    subgraph Burimet["Burimet e të dhënave"]
        CSV[(CSV në data/raw)]
        PROD[Kafka Producer<br/>shpallje në kohë reale]
    end
    subgraph Procesimi["Shtresa e procesimit"]
        SPARK[Apache Spark<br/>batch ETL]
        KAFKA{{Kafka<br/>listings.raw}}
        CONS[Kafka Consumer<br/>stream processing]
        DLQ{{Kafka<br/>listings.rejected}}
        ML[ML: Random Forest<br/>+ KMeans]
    end
    subgraph Ruajtja["Shtresa e të dhënave"]
        PG[(PostgreSQL<br/>model 3NF)]
        MODEL[(models/*.joblib)]
    end
    subgraph Prezantimi["Shtresa e prezantimit"]
        API[FastAPI<br/>JWT + role]
        UI[Streamlit dashboard]
    end
    CSV --> SPARK -->|JDBC: stg_listings + MERGE| PG
    PG -->|JDBC: lexim për agregim| SPARK
    PROD --> KAFKA --> CONS -->|validim + insert idempotent| PG
    CONS -->|të pavlefshmit| DLQ
    PG --> ML --> MODEL
    PG --> API
    MODEL --> API
    API -->|JSON/HTTP| UI
```

| Shtresa | Komponenti | Përgjegjësia | Kodi |
|---|---|---|---|
| Marrja (ingestion) | Spark reader, Kafka consumer | lexon CSV / mesazhe JSON | `etl/spark_batch.py`, `streaming/consumer.py` |
| Validimi | rregullat e përbashkëta | kufijtë, formatet, qytetet e njohura, €/m² | `catalog.py`, `validation.py`, `reject_reason()` |
| Përpunimi | Spark, consumer, ML | normalizim, deduplikim, agregim, trajnim | `spark_batch.py`, `ml/models.py` |
| Ruajtja | PostgreSQL / SQLite | model relacional, staging, auditim | `models.py`, `loader.py` |
| Logjika e biznesit / API | FastAPI | CRUD, filtra, statistika, parashikim, siguri | `api/` |
| Prezantimi | Streamlit | grafikë, tabela, formularë | `dashboard/app.py` |

Rregullat e validimit janë në një vend të vetëm (`catalog.py`) dhe përdoren nga Spark-u, consumer-i dhe API-ja.
Kështu, një rekord i pranuar në një rrugë pranohet edhe në rrugët e tjera.

## 2.2 Rrjedha e të dhënave

### Batch (ELT me Spark)

```mermaid
sequenceDiagram
    participant F as CSV (data/raw)
    participant S as Spark
    participant DB as PostgreSQL
    F->>S: 1. Extract: lexim, çdo kolonë si tekst
    S->>S: 2. Transform: trim, normalizim qyteti/lagjeje,<br/>"450 €"→450, 2 formate datash, po/jo→bool
    S->>S: 3. Validim me arsye refuzimi (14 rregulla)
    S->>S: 4. Deduplikim (source, external_id) me Window
    S->>DB: 5. Load: shkrim paralel JDBC → stg_listings
    DB->>DB: 6. MERGE SQL idempotent → sources, neighborhoods, listings
    DB->>S: 7. Lexim i TË GJITHA shpalljeve (JDBC)
    S->>DB: 8. Agregim mujor → city_month_stats
    S->>DB: 9. Auditim → rejected_records, etl_runs
```

Pse ELT me staging dhe jo insert rresht pas rreshti:
- Spark-u shkruan paralelisht në një tabelë pa kufizime (`stg_listings`), gjë që është shpejt.
- Bashkimi me tabelat e normalizuara bëhet nga DB-ja me një SQL të vetëm, brenda një transaksioni.
- `NOT EXISTS` e bën bashkimin **idempotent**: i njëjti skedar mund të ri-ekzekutohet pa krijuar dublikata.

### Stream (Kafka)

1. Producer-i publikon JSON në `listings.raw`, me çelës `external_id` (renditje e garantuar brenda partition-it).
2. Consumer-i lexon në grupe deri në 100 mesazhe dhe e validon çdo mesazh me `ListingIn`.
3. Rekordi valid futet me `insert_listing`. Nëse ekziston, quhet `duplicate`.
4. Rekordi i pavlefshëm shkon në `rejected_records` dhe në topic-un dead-letter `listings.rejected`, me arsyen në header.
5. **Offset-i konfirmohet vetëm pas commit-it në DB**, pra garancia është at-least-once. Dublikatat nga ri-dërgimi
   i ndalon çelësi UNIQUE, prandaj rezultati final është *effectively-once*.
6. Çdo 60 sekonda, consumer-i shkruan një rresht në `etl_runs` (`kind = stream-kafka`).

## 2.3 Arkitektura fizike (vendosja)

| Mjedisi | Si niset | Komponentët |
|---|---|---|
| Zhvillim lokal (Windows) | `.venv` + `python -m rentks.cli …` | SQLite, Spark local[*], API, dashboard (pa Kafka) |
| Docker Compose | `docker compose up --build` | postgres, kafka, init → etl → train (njëherëshe), api, consumer, dashboard, producer (profili demo) |
| Kubernetes | `kubectl apply -f k8s/` | StatefulSet postgres, Deployment kafka/api/consumer/dashboard, Job pipeline, HPA për API, CronJob producer |
| CI (GitHub Actions) | push/PR | lint + teste (me Spark), integrim me PostgreSQL real, build Docker, validim i compose dhe K8s |

Një imazh i vetëm Docker (`rentks:latest`) përmban Python 3.12, Java 17, PySpark dhe driver-in JDBC të PostgreSQL.
Çdo shërbim e niset me komandë të ndryshme. Kjo e thjeshton build-in dhe garanton që të gjitha komponentët përdorin të njëjtat versione.

## 2.4 Arsyetimi i zgjedhjes së teknologjive

| Teknologjia | Pse u zgjodh | Alternativa e konsideruar |
|---|---|---|
| **Apache Spark (PySpark 4.0)** | Transformime deklarative të shpërndara. I njëjti kod shkon nga `local[*]` në klaster pa ndryshime. Lexim/shkrim paralel JDBC; funksione `Window` për deduplikim; `percentile_approx` për medianën | pandas: më i shpejtë për 20k rreshta, por nuk shkallëzohet përtej memories së një makine |
| **Apache Kafka (KRaft)** | Shpalljet e reja vijnë vazhdimisht. Kafka i ndan prodhuesit nga konsumatorët, i ruan mesazhet nëse consumer-i bie dhe lejon shkallëzim me partition | thirrje direkte HTTP te API: humbet mesazhe kur API është poshtë |
| **PostgreSQL 16** | DBMS relacional me FK/CHECK/UNIQUE, `EXPLAIN ANALYZE`, indekse të përbëra, transaksione | MySQL (i ngjashëm). SQLite përdoret vetëm lokalisht dhe në teste |
| **SQLAlchemy 2** | I njëjti kod për PostgreSQL dhe SQLite; pyetje të parametrizuara në mënyrë automatike | SQL i papërpunuar: rrezik SQL injection |
| **FastAPI + Pydantic** | Validim automatik i hyrjeve, OpenAPI/Swagger, JWT, performancë e mirë | Flask: validimi duhet shkruar me dorë |
| **scikit-learn** | Random Forest punon mirë me të dhëna tabelare dhe tipare kategorike, pa shumë akordim; jep rëndësinë e tipareve | regresion linear: R² më i ulët, sepse marrëdhëniet nuk janë lineare |
| **Streamlit + Plotly** | Dashboard interaktiv në Python, pa frontend të veçantë | React: kërkon shumë më shumë kohë |
| **Docker / Compose / Kubernetes** | Mjedis i standardizuar; i njëjti imazh nga laptopi deri te klasteri; probe, HPA, Jobs | instalim manual: "te unë punon" |
| **GitHub Actions** | CI falas, me shërbim PostgreSQL dhe Java | – |

**Monolit i modularizuar dhe jo mikroshërbime:** kodi është një paketë Python e ndarë qartë sipas shtresave.
Në vendosje, çdo shtresë ekzekutohet si proces/kontejner më vete (API, consumer, ETL, dashboard), që shkallëzohet në mënyrë të pavarur.
Mikroshërbime të plota, me DB të veçantë për secilin, nuk justifikohen për këtë fushëveprim (PDF, pika 7).

## 2.5 Shkallëzueshmëria dhe kufizimet

- **API:** pa gjendje sepse përdor JWT, prandaj shtohen replika pas Service-it (HPA 2–5). Cache-i dhe kufizuesi i hyrjeve janë në memorie
  për çdo proces. Me shumë replika duhet Redis, që të jenë të përbashkët.
- **Stream:** topic-u ka 3 partition, pra deri në 3 consumer paralelë në të njëjtin grup.
- **Batch:** Spark-u shkallëzohet duke ndryshuar `SPARK_MASTER` (p.sh. në `spark://…` ose `k8s://…`).
- **DB:** pikë e vetme dështimi (1 instancë). Për prodhim: replika leximi + backup.
- **ML:** modeli ngarkohet nga disku dhe ruhet në cache për çdo proces. Pas `/ml/train`, replikat e tjera duhen rinisur.
- **Të dhënat:** janë sintetike, prandaj rezultatet ilustrojnë metodën dhe jo tregun real.
