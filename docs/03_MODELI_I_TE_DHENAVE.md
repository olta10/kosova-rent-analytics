# 3. Modelimi dhe menaxhimi i të dhënave (PDF 2.3)

## 3.1 Burimet e të dhënave

| Burimi | Formati | Vëllimi (demo) | Përgatitja |
|---|---|---|---|
| `data/raw/listings.csv` | CSV UTF-8, 10 kolona | 20 602 rreshta, ~1.4 MB | Gjeneruar me `python -m rentks.cli generate-data --rows 20000 --seed 42` |
| Kafka `listings.raw` | JSON, 1 mesazh = 1 shpallje | sipas kërkesës (`--count`, `--rate`) | `python -m rentks.streaming.producer` |
| API `POST /listings` | JSON | manual | dashboard ose Swagger |

**Të dhënat janë SINTETIKE** (PDF 2.3 lejon "të dhëna sintetike"). Nuk përmbajnë të dhëna personale
(emra, telefona). Gjeneratori (`rentks/datagen.py`) modelon çmim bazë për m² sipas qytetit, koeficient lagjeje,
mobilim (+12%), trend kohor (~0.6% në muaj) dhe zhurmë log-normale. Përveç kësaj, fut qëllimisht:

- ~6% rreshta me probleme: fusha bosh, çmime negative, sipërfaqe 4000 m², "450 €", data 15/03/2025,
  qytet "Beograd", mobilim "ndoshta", data e pamundur 2031-02-30;
- ~15% emra qytetesh pa diakritikë ose me shkronja të mëdha;
- ~3% dublikata.

Me të njëjtin `seed`, rezultati është identik, pra i riprodhueshëm.

Struktura e CSV-së: `source, external_id, city, neighborhood, area_m2, rooms, floor, furnished, price_eur, published_date`

## 3.2 Diagrami ER

```mermaid
erDiagram
    cities ||--o{ neighborhoods : "ka"
    neighborhoods ||--o{ listings : "përmban"
    sources ||--o{ listings : "publikon"
    cities ||--o{ city_month_stats : "agregohet në"

    cities { int id PK
             string name UK
             string region }
    neighborhoods { int id PK
                    int city_id FK
                    string name "UK(city_id,name)" }
    sources { int id PK
              string name UK }
    listings { int id PK
               int source_id FK
               string external_id "UK(source_id,external_id)"
               int neighborhood_id FK
               float area_m2 "CHECK 15-500"
               int rooms "CHECK 1-10"
               int floor "CHECK -1..40, NULL"
               bool furnished
               float price_eur "CHECK 50-10000"
               date published_date
               datetime created_at
               datetime updated_at }
    city_month_stats { int id PK
                       int city_id FK
                       string month "UK(city_id,month)"
                       int listings_count
                       float avg_price
                       float median_price
                       float avg_price_m2 }
    users { int id PK
            string username UK
            string password_hash
            string role "CHECK admin|analyst|viewer"
            bool is_active }
    rejected_records { int id PK
                       string origin "CHECK batch|stream|api"
                       text raw_payload
                       string reason }
    etl_runs { int id PK
               string kind
               string status
               int duration_ms
               int rows_read
               int rows_inserted }
    model_runs { int id PK
                 string model_name
                 text metrics_json }
    stg_listings { int id PK
                   string source
                   string city
                   string neighborhood }
```

## 3.3 Normalizimi

- **1NF:** çdo kolonë ka vlerë atomike; nuk ka lista brenda kolonave.
- **2NF:** çelësat primarë janë surrogate (`id`), prandaj nuk ka varësi të pjesshme.
- **3NF:** qyteti nuk ruhet në `listings`, sepse varet nga lagjja (`listings → neighborhoods → cities`).
  Emri i burimit ruhet një herë, në `sources`.
- **Vlera të derivuara nuk ruhen:** `price_per_m2 = price_eur / area_m2` llogaritet gjatë pyetjes.
  Ruajtja e saj do të rrezikonte mospërputhje pas një `UPDATE` të çmimit.
- **Përjashtime të qëllimshme:**
  - `stg_listings` është e denormalizuar, sepse është vetëm zonë kalimtare për ngarkim të shpejtë.
  - `city_month_stats` është tabelë rezultatesh e agregimit. Rillogaritet plotësisht në çdo ETL.

## 3.4 Kufizimet e integritetit

| Kufizimi | Ku | Çfarë mbron |
|---|---|---|
| PK në çdo tabelë | të gjitha | identitet unik |
| FK me `ON DELETE RESTRICT` | `listings → sources/neighborhoods`, `neighborhoods → cities` | nuk mund të fshihet qyteti/lagjja që ka shpallje |
| UNIQUE `(source_id, external_id)` | `listings` | deduplikim në nivel DB (edhe nga Kafka) |
| UNIQUE `(city_id, name)` | `neighborhoods` | lagje e dyfishtë në të njëjtin qytet |
| CHECK kufijtë | `listings` | vlera të pamundura edhe nëse kodi anashkalohet |
| CHECK rolet / origjina | `users`, `rejected_records` | vlera nga lista e lejuar |

Validimi bëhet në **tre nivele**: Pydantic në API/stream, rregullat e Spark-ut në batch dhe kufizimet e DB-së.
Testet `test_check_constraint_enforced_by_database` dhe `test_foreign_key_enforced_by_database` provojnë nivelin e fundit.

## 3.5 Indekset

| Indeksi | Pyetja që e justifikon |
|---|---|
| `ix_listings_neighborhood_date (neighborhood_id, published_date)` | statistikat e lagjeve në një periudhë; filtri qytet+datë në `/listings` |
| `ix_listings_published_date` | filtri `date_from/date_to`, renditja e parazgjedhur `-published_date` |
| `ix_listings_price` | filtri `min_price/max_price` dhe renditja sipas çmimit |
| UNIQUE indekset | kontrolli i dublikatave në MERGE dhe insert |

Matjet janë në `05_PERFORMANCA.md`.

## 3.6 Operacionet CRUD

| Operacioni | API | Dashboard | Testi |
|---|---|---|---|
| Create | `POST /listings` | tab-i "Menaxhimi" → Krijo | `test_crud_lifecycle` |
| Read | `GET /listings`, `GET /listings/{id}` | tab-i "Shpalljet" | `test_filters` |
| Update | `PATCH /listings/{id}` (rekordi i plotë rivalidohet) | Përditëso çmimin | `test_crud_lifecycle` |
| Delete | `DELETE /listings/{id}` (vetëm admin) | Fshi | `test_crud_lifecycle` |

Pyetje SQL demonstruese për mbrojtjen: `docs/sql/pyetje_demo.sql`.
