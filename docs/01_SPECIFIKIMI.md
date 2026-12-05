# 1. Analiza e problemit dhe specifikimi i kërkesave (PDF 2.1)

## 1.1 Problemi dhe konteksti

Në Kosovë, informacioni për qiratë e banesave është i shpërndarë në portale, agjenci dhe rrjete sociale.
Shpalljet janë të pastandardizuara: emrat e qyteteve shkruhen ndryshe ("Prishtina", "PRISHTINE",
"Prishtinë"), çmimet vijnë si tekst ("450 €"), datat në formate të ndryshme, dhe e njëjta shpallje
publikohet më shumë se një herë. Kjo e bën të vështirë t'u përgjigjesh pyetjeve si:

- Sa kushton mesatarisht qiraja për m² në një qytet ose lagje?
- Si ka ndryshuar çmimi muaj pas muaji?
- A është çmimi i kërkuar për një banesë konkrete i arsyeshëm?

## 1.2 Objektivat e sistemit

1. Të marrë të dhëna nga dy lloje burimesh: skedarë CSV në grupe (batch) dhe shpallje në kohë reale (stream).
2. T'i validojë, pastrojë, normalizojë dhe deduplikojë ato, duke ruajtur arsyen e çdo refuzimi.
3. T'i ruajë në një model relacional të normalizuar me kufizime integriteti.
4. T'i shndërrojë në informacion: statistika, trende mujore, segmente tregu dhe parashikim çmimi.
5. T'i ekspozojë përmes një API-je të sigurt dhe një dashboard-i interaktiv.

## 1.3 Përdoruesit, aktorët dhe rolet

| Aktori | Lloji | Çfarë bën | Roli në sistem |
|---|---|---|---|
| Qytetari / studenti | njeri | shikon statistika, kërkon shpallje, vlerëson një çmim | `viewer` |
| Analisti i tregut | njeri | shton/ndryshon shpallje, ndjek cilësinë e të dhënave | `analyst` |
| Administratori | njeri | fshin të dhëna, menaxhon përdoruesit, ritrajnon modelin | `admin` |
| Burimi CSV (portal/agjenci) | sistem | dorëzon eksporte periodike | – |
| Burimi në kohë reale | sistem | publikon shpallje të reja në Kafka | – |

Matrica e privilegjeve (e zbatuar në `rentks/api/deps.py` dhe e testuar në `tests/test_api.py::test_role_permissions`):

| Operacioni | viewer | analyst | admin |
|---|:-:|:-:|:-:|
| Lexim shpalljesh, statistika, parashikim | ✔ | ✔ | ✔ |
| Krijim / ndryshim shpalljesh | ✘ | ✔ | ✔ |
| Cilësia e të dhënave (`/stats/quality`) | ✘ | ✔ | ✔ |
| Fshirje shpalljesh | ✘ | ✘ | ✔ |
| Përdoruesit, rekordet e refuzuara, ritrajnimi ML | ✘ | ✘ | ✔ |

## 1.4 Kërkesat funksionale

Çdo kërkesë ka një kriter të testueshëm dhe lidhet me implementimin dhe testin përkatës.

| ID | Kërkesa | Kriteri i pranimit | Implementimi | Testi |
|---|---|---|---|---|
| KF1 | Marrja e të dhënave në batch nga CSV | Të gjitha CSV-të në `data/raw` lexohen; numërohen rreshtat e lexuar | `etl/spark_batch.py::read_raw` | `test_full_etl_run_is_idempotent` |
| KF2 | Validimi dhe pastrimi | Rreshtat e pavlefshëm refuzohen me arsye; formatet e riparueshme ("450 €", "15/03/2025", "Prishtina") korrigjohen | `normalize`, `reject_reason`, `validation.py` | `test_valid_and_repaired_rows`, `test_rejection_reasons`, `test_validation.py` |
| KF3 | Deduplikimi | Një shpallje (burim + ID) ruhet një herë; ri-ekzekutimi nuk krijon dublikata | `deduplicate`, `MERGE_SQL`, UNIQUE | `test_deduplication`, `test_merge_staging_is_idempotent` |
| KF4 | Përpunimi i vazhdueshëm nga Kafka | Mesazhi valid futet; dublikati injorohet; i pavlefshmi shkon te `rejected_records` + topic DLQ | `streaming/consumer.py` | `test_stream_insert_then_duplicate`, `test_stream_rejects_invalid_and_bad_json` |
| KF5 | Agregimi dhe treguesit | Statistika mujore për qytet (numri, mesatarja, mediana, €/m²) ruhen në `city_month_stats` | `aggregate_city_month` | `test_aggregation` |
| KF6 | CRUD mbi shpalljet përmes API-së | POST 201, GET 200, PATCH 200, DELETE 204; dublikatë 409; e pavlefshme 422 | `api/main.py` | `test_crud_lifecycle` |
| KF7 | Kërkim me filtra | Filtrim sipas qytetit, lagjes, çmimit, dhomave, mobilimit, datës; renditje dhe faqosje | `GET /listings` | `test_filters`, `test_filter_validation` |
| KF8 | Parashikimi i çmimit (ML) | Kthen çmimin e parashikuar, kategorinë, segmentin dhe vlerësimin e çmimit të kërkuar | `ml/models.py`, `POST /predict` | `test_predict_flow`, `test_ml.py` |
| KF9 | Segmentimi i lagjeve (data mining) | Lagjet ndahen në 4 segmente me KMeans | `neighborhood_segments` | `test_classification_and_clustering` |
| KF10 | Autentikimi dhe autorizimi sipas roleve | Pa token 401, rol i pamjaftueshëm 403 | `security.py`, `api/deps.py` | `test_requires_token…`, `test_role_permissions` |
| KF11 | Vizualizimi | Dashboard me KPI, grafikë, filtra, eksport CSV, CRUD, cilësi të dhënash | `dashboard/app.py` | testim manual + AppTest (shih 06_TESTIMI.md) |

## 1.5 Kërkesat jofunksionale

| ID | Kategoria | Kërkesa (e matshme) | Si verifikohet |
|---|---|---|---|
| KJF1 | Siguria | Fjalëkalimet ruhen vetëm si hash PBKDF2-SHA256 (600k iteracione); asnjë sekret në kod; të gjitha pyetjet SQL të parametrizuara | `04_SIGURIA.md`, `test_sql_injection_attempt_is_harmless` |
| KJF2 | Siguria | Pas 5 dështimeve të hyrjes, përdoruesi bllokohet 5 minuta (429) | `test_login_lockout_after_failures` |
| KJF3 | Performanca | Pyetja përfaqësuese e lagjeve < 5 ms me indeks mbi ~19 000 shpallje; statistikat nga cache < 5 ms | `rentks/benchmark.py`, `05_PERFORMANCA.md` |
| KJF4 | Besueshmëria | ETL idempotent; consumer at-least-once me offset commit pas ruajtjes; dështimet regjistrohen në `etl_runs` | `test_full_etl_run_is_idempotent`, `etl_run_2_idempotent.txt` |
| KJF5 | Integriteti | CHECK, FK, UNIQUE në nivel DB, të pavarura nga kodi | `test_check_constraint_enforced_by_database`, `test_foreign_key_enforced_by_database` |
| KJF6 | Mirëmbajtshmëria | Kod modular sipas shtresave; lint (ruff) pa gabime; > 60 teste automatike në CI | `.github/workflows/ci.yml` |
| KJF7 | Riprodhueshmëria | Të dhënat sintetike me `seed`; mjedis i standardizuar me Docker; versione të fiksuara | `datagen.py`, `Dockerfile`, `requirements.txt` |
| KJF8 | Shkallëzueshmëria | API pa gjendje (JWT), shkallëzohet horizontalisht (HPA 2–5 replika); Kafka me 3 partition | `k8s/30-services.yaml` |
