# Mini Data Platform (Dockerized)
 
![CI/CD](https://github.com/Kamandathe3rd/mini-data-platform/actions/workflows/main.yml/badge.svg)
 
An end-to-end data platform for a **Rwandan online store**, run entirely with
**Docker Compose**: synthetic sales files land in **MinIO**, an **Airflow** DAG
detects, cleans and loads them into **PostgreSQL**, and **Metabase** shows the
KPIs, trends and data quality. **GitHub Actions** lints, builds, deploys the
whole stack to a throw-away test environment and proves data flows end to end
on every push.
 
```
 data_generator ──CSV──▶ MinIO ──detect──▶ Airflow DAG ──clean rows──▶ PostgreSQL ──▶ Metabase
 (Faker, ~8% dirty)    raw-sales/        detect → clean → load       sales_dw         dashboard
                       incoming/ → processed/                        + load log       (read-only user)
                                    ▲
       GitHub Actions: lint · unit tests · build ─▶ deploy stack ─▶ data-flow test ─▶ tear down
```
 
---
 
## Contents
1. [Components and versions](#components-and-versions)
2. [Quick start](#quick-start)
3. [Using the platform](#using-the-platform)
4. [How it works](#how-it-works)
5. [Testing and CI/CD](#testing-and-cicd)
6. [Design decisions](#design-decisions)
7. [Findings](#findings)
8. [Troubleshooting](#troubleshooting)
9. [Repository structure](#repository-structure)
10. [Deliverables](#deliverables)
 
---
 
## Components and versions
 
| Component | Technology | Version (pinned) | Purpose |
|---|---|---|---|
| Database | PostgreSQL | `postgres:17.12` | Clean data (`sales_dw`), plus Airflow's and Metabase's own databases |
| Processing | Apache Airflow | `apache/airflow:3.4.0-python3.12` + providers in `config/airflow/requirements.txt` | Orchestrates the pipeline (LocalExecutor) |
| Storage | MinIO | `cgr.dev/chainguard/minio@sha256:…` (digest-pinned) | S3-compatible storage for raw CSVs |
| Dashboards | Metabase | `metabase/metabase:v0.64.11.x@sha256:…` (64 LTS) | KPIs, trends, data quality |
| Local tools | Python 3.12 | `requirements.txt` (all `==` pinned) | Generator, tests, linting |
| CI/CD | GitHub Actions | `ubuntu-24.04`, `checkout@v6`, `setup-python@v6`, `hadolint-action@v3.3.0` | Lint, build, deploy, test |
 
> **Why Chainguard MinIO?** The official `minio/minio` images were withdrawn
> from Docker Hub in October 2025. The Chainguard build is maintained and free,
> but only offers a `latest` tag, so it is pinned by **digest** for reproducible
> builds.
 
---
 
## Quick start
 
### Prerequisites
- **Docker Desktop** (Docker Compose v2), about 8 GB of RAM free for Docker
- **Python 3.12** (for the generator and tests)
- **Git**
 
### 1. Clone and configure
```powershell
git clone https://github.com/Kamandathe3rd/mini-data-platform.git
cd mini-data-platform
Copy-Item .env.example .env
```
Replace every `change_me` in `.env`. Use **letters and digits only** for
passwords (they go inside URLs). Generate one straight into the clipboard:
```powershell
-join ((48..57)+(65..90)+(97..122) | Get-Random -Count 20 | ForEach-Object {[char]$_}) | Set-Clipboard
```
The Airflow **Fernet key** has its own format, so generate it after building
the Airflow image (the command is also in `.env.example`):
```powershell
docker compose build
docker run --rm mini-data-platform-airflow:3.4.0 python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```
> If PostgreSQL is already installed on your PC, set `POSTGRES_HOST_PORT=5433`
> in `.env` (see [Troubleshooting](#troubleshooting)).
 
### 2. Start the platform
```powershell
docker compose up -d --build --wait
```
Health checks make `--wait` return only when every service is ready
(2–5 minutes the first time).
 
| Service | URL | Login |
|---|---|---|
| Airflow | http://localhost:8080 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` |
| MinIO console | http://localhost:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| Metabase | http://localhost:3000 | Created in step 4 |
| PostgreSQL | `localhost:${POSTGRES_HOST_PORT}` (default 5432) | `POSTGRES_USER` / `POSTGRES_PASSWORD` |
 
### 3. Generate data and run the pipeline
```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
 
python data_generator/generate_sales.py --upload
```
In Airflow, **unpause `sales_pipeline`**. It runs every 5 minutes, or click
**▶ Trigger**. Each new CSV in `raw-sales/incoming/` is cleaned, loaded into
`sales_dw.sales`, logged in `sales_load_log`, and moved to `processed/`.
 
### 4. Set up the Metabase dashboard
1. Open Metabase and complete the setup wizard with `METABASE_ADMIN_EMAIL` /
   `METABASE_ADMIN_PASSWORD`.
2. **Admin → Databases → Add database → PostgreSQL**: host `postgres`,
   port `5432`, database `sales_dw`, user **`metabase_reader`**, password
   `METABASE_READER_PASSWORD`.
3. Create the questions in [`dashboards/sales_overview.sql`](dashboards/sales_overview.sql)
   (each one documents its chart type and filter wiring) and arrange them as
   the layout in that file describes.
 
> The open-source edition of Metabase cannot export dashboards as code, so
> `dashboards/sales_overview.sql` is the version-controlled definition of
> every card.
 
### Stop / reset
```powershell
docker compose down        # stop; data is kept in named volumes
docker compose down -v     # stop AND delete all data (fresh start)
```
 
---
 
## Using the platform
 
### Data generator
```powershell
python data_generator/generate_sales.py                     # 500 orders, random
python data_generator/generate_sales.py --rows 20 --seed 42 # reproducible
python data_generator/generate_sales.py --upload            # also send to MinIO
```
| Option | Default | Meaning |
|---|---|---|
| `--rows` | 500 | Number of orders |
| `--dirty-rate` | 0.08 | Share of orders deliberately damaged |
| `--seed` | none | Same seed → same data (used by the tests) |
| `--upload` | off | Upload to `raw-sales/incoming/` |
| `--endpoint` | `http://localhost:9000` | MinIO S3 API |
 
It prints an **answer key**, a count of each type of dirty data injected,
which the pipeline's results can be checked against.
 
---
 
## How it works
 
### The data (Rwandan online store)
- **Currency:** Rwandan francs (whole francs, `NUMERIC(12,0)`)
- **Catalogue:** 16 products in 6 categories (Electronics, Clothing, Groceries,
  Home & Kitchen, Sports, Books)
- **Cities:** Kigali (about half of all customers), Musanze, Huye, Rubavu,
  Rwamagana, Muhanga, Nyagatare, Rusizi
- **Payments:** MTN MoMo, Airtel Money, Card, Cash on Delivery
- **Names:** Faker using Rwanda's other official languages (`en_GB`, `fr_FR`,
  `sw`), since Faker has no Kinyarwanda locale
- **Dates:** spread over the last 90 days, for trends
 
### Cleaning rules: fix what's safe, reject what can't be trusted
All rules live in **one module**, `dags/sales_utils/cleaning.py`, which is
imported by both the DAG and the tests.
 
| # | Dirty example | Action |
|---|---|---|
| 1 | Exact duplicate row | **Drop** |
| 2 | Blank `order_id` | **Reject** |
| 3 | `quantity` 0, negative or not whole | **Reject** |
| 4 | `RWF 25,000` / `25,000 Frw` | **Fix** → 25000 |
| 5 | Price `abc`, `N/A` | **Reject** |
| 6 | Date `23/11/2026 14:05` | **Fix** (two accepted formats) |
| 7 | Date `not a date` | **Reject** |
| 8 | City `  kIGALI ` | **Fix** → `Kigali` |
| 9 | Blank city or name | **Fill** → `Unknown` (the sale is kept) |
| 10 | Payment `momo`, `CARD `, `COD` | **Fix** → official name |
 
**Transformation:** `total_amount = quantity × unit_price`, plus `source_file`
and `loaded_at` for traceability.
 
### The DAG: `sales_pipeline` (every 5 minutes)
```
create_tables ─▶ wait_for_new_files ─▶ list_new_files ─▶ process_file ×N ─▶ report
 IF NOT EXISTS   S3KeySensor            the CSVs          read → clean →     totals
                 (reschedule, 4 min,                      load → move
                  skipped if no file)                     (one task per file)
```
- **Idempotent:** upsert on `order_id`. Re-sending a file updates rows instead
  of duplicating them, and its load-log row is replaced.
- **Atomic:** a file's rows and its log row are committed in **one
  transaction**.
- **Safe ordering:** the file moves to `processed/` only **after** a successful
  load. A crash in between means a harmless retry.
- `max_active_runs=1` and 2 retries per task.
 
### Tables (`sales_dw`)
| Table | Key columns | Purpose |
|---|---|---|
| `sales` | `order_id` (PK), `order_date`, `category`, `quantity`, `unit_price`, `total_amount`, `payment_method`, `source_file`, `loaded_at` | One row per clean order, with `CHECK` and `NOT NULL` rules as a second line of defence |
| `sales_load_log` | `source_file`, `rows_read`, `duplicates_dropped`, `rows_rejected`, `rows_loaded` | Before/after evidence for every file |
 
Health check (the two must always agree):
```sql
SELECT (SELECT SUM(rows_loaded) FROM sales_load_log) AS log_says,
       (SELECT COUNT(*) FROM sales) AS table_has;
```
 
### Dashboard: "Rwanda Online Store – Sales Overview"
| Row | Cards |
|---|---|
| KPIs | Total revenue (RWF) · Orders · Average order value · Load rate (%) |
| Trend | Revenue by day |
| Breakdowns | Revenue by category · Payment mix · Top 5 products · Orders by city |
| Data quality | Load log by file · Problems per file |
 
One **Order date** filter controls the sales cards. The data-quality cards are
deliberately **not** wired to it (they describe files arriving, not orders).
 
---
 
## Testing and CI/CD
 
### Tests
```powershell
flake8                                     # style (same rules as CI)
pytest                                     # 32 unit tests; integration tests skipped
$env:RUN_INTEGRATION = "1"; pytest tests/integration -v --tb=short; Remove-Item Env:RUN_INTEGRATION
```
| Suite | What it proves |
|---|---|
| `tests/test_cleaning.py` (32) | Every cleaning rule, edge cases, and the generator's answer key across 4 seeds |
| `tests/integration/test_data_flow.py` (4) | A seeded file flows **MinIO → Airflow → PostgreSQL → Metabase API** with exactly the expected counts |
 
### GitHub Actions (`.github/workflows/main.yml`)
Runs on every push and pull request to `main`:
 
| Job | Steps |
|---|---|
| **Lint and build** | flake8 → pytest → hadolint (Airflow Dockerfile) → `docker compose config` → `docker compose build` |
| **Deploy to test environment + data-flow test** (needs job 1) | Fresh random secrets (masked) → `docker compose up --build --wait` on the runner → integration test → logs on failure → `docker compose down -v` |
 
The **test environment is the GitHub runner itself**: a fresh, isolated
machine for every run, destroyed afterwards. It's free for public repos, and
safe (unlike a self-hosted runner on a public repo).
 
**Evidence that CI catches real bugs:** a closed pull request plants a bug that
moves files to the wrong folder. Linting, unit tests and the build all passed,
but the data-flow test failed at exactly the broken stage.
 
---
 
## Design decisions
| Decision | Why |
|---|---|
| LocalExecutor instead of Celery | One machine, so no Redis or workers needed. Simpler and lighter |
| Secrets only in `.env`; Airflow connections from environment variables | Public repo: no passwords in code, and none stored in Airflow's database |
| One shared cleaning module | The DAG and the tests can never disagree |
| Upsert + one transaction + move-after-load | The pipeline is safe to retry and re-run |
| `sales_load_log` table instead of log lines | Queryable, chartable, testable evidence of cleaning |
| Read-only `metabase_reader` (with default privileges) | Least privilege: the dashboard tool can't change data |
| Metabase settings stored in PostgreSQL | Dashboards survive container re-creation |
| Health checks + `depends_on` conditions + `--wait` | Reliable start order, which CI relies on |
| Exact pins, plus digests where only `latest` exists | Reproducible builds |
| Ephemeral CI secrets | Nothing long-lived to leak; matches a throw-away test environment |
| `POSTGRES_HOST_PORT` setting | Works on PCs that already run PostgreSQL on 5432 |
| `.gitattributes` (`*.sh eol=lf`) | Shell scripts run inside Linux containers |
 
---
 
## Findings
From the dashboard (your numbers will vary, since the data is random):
- **Electronics** brings in about **74%** of revenue, driven by the 4K Monitor and Smartphone.
- **Kigali** accounts for about **44%** of orders.
- **Mobile money** (MTN MoMo + Airtel Money) is used for about **66%** of orders.
- About **95.8%** of incoming rows pass cleaning. The rest are duplicates or untrustworthy rows, matching the generator's ~8% dirty rate.
 
---
 
## Troubleshooting
| Problem | Fix |
|---|---|
| `password authentication failed` connecting to `localhost:5432` from Windows | Another PostgreSQL is installed on the PC. Set `POSTGRES_HOST_PORT=5433` in `.env`, then `docker compose up -d` |
| `$'\r': command not found` in Postgres logs | A `.sh` file has Windows line endings. Switch it to LF (`.gitattributes` prevents this in Git) |
| `docker pull minio/minio` fails | Expected: the official image was withdrawn. This project uses Chainguard's |
| Metabase shows the setup wizard after a restart | Check whether setup was ever completed: `SELECT email FROM core_user;` in the `metabase` database |
| A DAG task can't see a new file | Files must be under `raw-sales/incoming/` and end in `.csv` |
| `metabase_reader` login fails after a password change | Re-run `docker compose exec postgres bash /docker-entrypoint-initdb.d/02_create_metabase_reader.sh` (safe to re-run), then update the password in Metabase |
 
---
 
## Repository structure
```text
├── .github/workflows/main.yml        CI/CD: lint · test · build · deploy · data-flow test
├── config/
│   ├── airflow/                      Dockerfile + pinned providers
│   └── postgres/init/                databases + read-only Metabase user
├── dags/
│   ├── sales_pipeline.py             the DAG
│   ├── sales_utils/cleaning.py       the 10 cleaning rules (shared)
│   └── sql/create_sales_tables.sql   sales + sales_load_log
├── dashboards/sales_overview.sql     every Metabase card, as code
├── data_generator/generate_sales.py  synthetic Rwandan sales (+ MinIO upload)
├── tests/
│   ├── test_cleaning.py              32 unit tests
│   └── integration/test_data_flow.py MinIO → Airflow → PostgreSQL → Metabase
├── docker-compose.yml                the whole platform
├── .env.example                      every setting, no secrets
├── requirements.txt                  pinned local / CI packages
├── .flake8 · pytest.ini · .gitattributes · .gitignore
└── README.md
```
 
---
 
## Deliverables
| Requirement | Where |
|---|---|
| Four services in one `docker-compose.yml` | `docker-compose.yml` |
| Persistent storage (volumes) | `postgres_data`, `minio_data`, `airflow_logs` |
| Network bridge: Airflow ↔ MinIO + PostgreSQL | `data_platform` network; `AIRFLOW_CONN_*` |
| Synthetic data generator | `data_generator/generate_sales.py` |
| DAG: detect → clean/transform → load | `dags/sales_pipeline.py` + `dags/sales_utils/cleaning.py` |
| Metabase connected to PostgreSQL | `metabase_reader` + [Quick start step 4](#4-set-up-the-metabase-dashboard) |
| Dashboard with KPIs and trends | `dashboards/sales_overview.sql` |
| CI: build and lint on every commit | `main.yml` → **Lint and build** |
| CD: deploy to a test environment | `main.yml` → **Deploy…** (`docker compose up --build --wait`) |
| Data-flow validation incl. Metabase API | `tests/integration/test_data_flow.py` |
| `.gitignore` excluding volumes, logs, `.env` | `.gitignore` |
| Setup instructions and documentation | This README |
