# 7. Analitika, Machine Learning dhe Data Mining (PDF 2.9)

Metrikat janë nga trajnimi real (`docs/evidence/ml_metrics.json`), mbi 19 051 shpallje,
me 80% për trajnim dhe 20% (3 811) për testim, `random_state=42`.

## 7.1 Treguesit dhe raportet

| Raporti | Ku | Burimi i të dhënave |
|---|---|---|
| KPI: numri i shpalljeve, qiraja mesatare, €/m², rekorde të refuzuara | Dashboard → Përmbledhje | `/stats/summary` |
| €/m² sipas qytetit | Dashboard → Përmbledhje | `/stats/cities` (SQL live + cache) |
| Qiraja mediane mujore sipas qytetit | Dashboard → Përmbledhje | `/stats/monthly` (agregim Spark) |
| €/m² sipas lagjes, me filtër qyteti/dhomash | Dashboard → Lagjet | `/stats/neighborhoods` |
| Kërkim me 8 filtra + eksport CSV | Dashboard → Shpalljet | `/listings` |
| Cilësia e të dhënave: ekzekutimet dhe arsyet e refuzimit | Dashboard → Cilësia | `/stats/quality` |

## 7.2 Parashikimi i qirasë (regresion)

**Modeli:** `RandomForestRegressor` (200 pemë). **Tiparet:** qyteti, lagjja (one-hot), sipërfaqja, dhomat, kati,
mobilimi, muajt nga janari 2024 (trendi).

| Metrika | Random Forest | Modeli bazë (mesatarja €/m² e qytetit × m²) |
|---|---|---|
| MAE | **51.96 €** | 77.32 € |
| RMSE | 72.36 € | – |
| MAPE | 9.15% | – |
| R² | **0.934** | – |

Interpretimi: gabimi mesatar është ~52 €, pra ~9% e qirasë. Random Forest e ul gabimin me **33%** krahasuar me
modelin naiv, sepse kap efektin e lagjes, të mobilimit dhe të trendit kohor.
Tiparet më të rëndësishme janë sipërfaqja (53%), qyteti Prishtinë (33%) dhe trendi kohor (3%).

## 7.3 Klasifikimi i çmimit

Klasat janë "e lirë" ≤ 420 €, "mesatare" 420–645 € dhe "e shtrenjtë" > 645 €. Kufijtë janë tercilet e çmimit në setin e trajnimit, prandaj klasat kanë madhësi të barabartë.

| Metrika | Vlera |
|---|---|
| Saktësia (accuracy) | **86.4%** (rastësia: 33%) |
| F1 macro | 0.864 |

Matrica e konfuzionit (rreshtat = e vërteta, kolonat = parashikimi):

|  | e lirë | mesatare | e shtrenjtë |
|---|---|---|---|
| **e lirë** | 1156 | 126 | 0 |
| **mesatare** | 125 | 1010 | 133 |
| **e shtrenjtë** | 0 | 136 | 1125 |

Gabimet ndodhin vetëm ndërmjet klasave fqinje. Asnjë banesë "e lirë" nuk klasifikohet si "e shtrenjtë", dhe anasjelltas.

## 7.4 Data mining: segmentet e lagjeve (KMeans)

32 lagje me të paktën 10 shpallje grupohen në 4 klastera, sipas €/m² mesatar, sipërfaqes mesatare dhe pjesës së
banesave të mobiluara (të standardizuara). Klasterat emërtohen sipas €/m²: Ekonomik → Mesatar → I lartë → Premium.
Silhouette = 0.33, që tregon strukturë të moderuar. Segmenti përdoret te parashikimi ("lagjja është në segmentin I lartë").

## 7.5 Vlerësimi i një çmimi të kërkuar

`POST /predict` me `asking_price_eur` krahason çmimin e kërkuar me parashikimin:
nën −10% del "nën vlerën e tregut", mbi +10% del "mbi vlerën e tregut", përndryshe "në linjë me tregun".

## 7.6 Kufizimet e analizës

- **Të dhënat janë sintetike.** Gjeneratori ka marrëdhënie të thjeshta dhe të njohura (p.sh. +12% për mobilim),
  prandaj R² është i lartë. Me të dhëna reale pritet R² më i ulët, sepse ka faktorë që nuk i kemi:
  gjendja e banesës, ngrohja, parkingu, pamja.
- Klasat e çmimit janë globale, jo sipas qytetit. Një banesë "mesatare" në Prishtinë mund të jetë "e shtrenjtë" në Gjilan.
- Modeli nuk ekstrapolon mirë jashtë intervalit kohor të trajnimit (Random Forest nuk e zgjat trendin).
- Lagjet e reja, që nuk janë parë në trajnim, injorohen nga one-hot (`handle_unknown="ignore"`). Parashikimi mbështetet te qyteti.
