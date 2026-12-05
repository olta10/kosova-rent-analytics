# 4. Siguria dhe integriteti i të dhënave (PDF 2.6)

| Rreziku | Masa e implementuar | Ku | Prova |
|---|---|---|---|
| SQL injection | Të gjitha pyetjet ndërtohen me SQLAlchemy ose `text()` me parametra të lidhur (`:city`). Renditja pranon vetëm vlera nga një listë e mbyllur (`Literal`) | `api/main.py`, `loader.py`, `benchmark.py` | `test_sql_injection_attempt_is_harmless`, `test_filter_validation` |
| Të dhëna hyrëse të pavlefshme | Validim në server me Pydantic: tipe, kufij, regex për ID, `extra="forbid"`, rregull €/m². PATCH rivalidon rekordin e plotë | `validation.py`, `api/schemas.py` | `test_validation.py`, `test_create_invalid_returns_422…` |
| Sekrete në kod | Asnjë fjalëkalim/çelës në kod. `JWT_SECRET` është i detyrueshëm (min. 32 karaktere), përndryshe aplikacioni nuk niset. `.env` gjenerohet me `secrets` dhe është në `.gitignore`. Në K8s përdoret `Secret` i krijuar nga `.env` | `config.py`, `cli.py setup-env`, `k8s/create-secret.ps1` | `.gitignore`, `.env.example` |
| Vjedhja e fjalëkalimeve nga DB | PBKDF2-SHA256, 600 000 iteracione, salt 16 bajt për përdorues, krahasim në kohë konstante (`hmac.compare_digest`) | `security.py` | – |
| Qasje pa autentikim | JWT (HS256, skadon pas 60 min). Çdo endpoint, përveç `/health` dhe `/auth/login`, kërkon token. Përdoruesi kontrollohet në DB në çdo kërkesë (`is_active`) | `api/deps.py` | `test_requires_token_and_rejects_forged_token` |
| Privilegje të tepërta | Tre role (viewer/analyst/admin). Çdo endpoint deklaron rolet e lejuara (parimi i privilegjit minimal) | `require_role()` | `test_role_permissions`, `test_crud_lifecycle` |
| Brute force në login | 5 dështime brenda 5 minutave bllokojnë përdoruesin (HTTP 429) | `LoginLimiter` | `test_login_lockout_after_failures` |
| Zbulimi i përdoruesve | I njëjti mesazh për "përdorues i panjohur" dhe "fjalëkalim i gabuar" | `/auth/login` | `test_login_wrong_password` |
| Ekspozim i të dhënave sensitive në gabime | Gabimet e papritura kthejnë vetëm "Gabim i brendshëm i serverit"; detajet shkojnë vetëm në log. Gabimet e validimit nuk e kthejnë vlerën hyrëse. `password_hash` nuk del kurrë në JSON | `exception_handler`-at në `api/main.py`, `UserOut` | `test_create_invalid_returns_422_without_echoing_input`, `test_login_success_and_me` |
| Shkelje integriteti | CHECK/FK/UNIQUE në DB → 409 me mesazh të qartë | `models.py`, `integrity_error` | `test_check_constraint_enforced_by_database` |
| Kontejner i komprometuar | Imazhi ekzekutohet si përdorues jo-root (`uid 1000`). Portat në Compose hapen vetëm në `127.0.0.1` | `Dockerfile`, `compose.yaml` | – |
| Të dhëna personale | Sistemi nuk mbledh emra/telefona të pronarëve; `extra="forbid"` refuzon fusha të tilla | `validation.py` | `test_extra_fields_and_injection_like_ids_rejected` |

## Kufizime të njohura (për t'u përmendur në mbrojtje)

- API-ja shërbehet me HTTP. Në prodhim duhet TLS (HTTPS), p.sh. me Ingress dhe cert-manager.
- Kufizuesi i login-it dhe cache-i janë në memorie për çdo proces. Me shumë replika duhet Redis.
- Tokeni JWT nuk mund të revokohet para skadimit (60 min). Zgjidhja: refresh token + listë revokimi.
- Kafka në demo nuk ka autentikim (SASL/TLS), sepse është brenda rrjetit privat të Docker/K8s.
