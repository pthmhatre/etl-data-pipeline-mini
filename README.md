
# ETL Data Pipeline Mini-Project (Airflow + S3/MinIO + Postgres)

**What it does**
- Orchestrates a daily ETL flow:
  1) **Extract** JSON via API
  2) **Transform** with Python → compute KPIs
  3) **Load** CSV to **S3 (MinIO)** and **Postgres**
  4) Use the CSV to **build a Power BI dashboard** (or any BI tool)

**Why this is useful**
- Demonstrates Airflow DAGs, task dependencies, idempotent runs
- Shows object storage + SQL warehouse targets
- Provides a clean, resume‑ready project you can push to GitHub

---

## Quick Start

### 1) Clone & configure
```bash
cp .env.example .env
# Edit .env as needed (keep defaults for local demo)
```

### 2) Install & run (Docker required)
```bash
docker compose up -d --build
# Wait ~20–40s for webserver to boot
```

### 3) Open UIs
- **Airflow**: http://localhost:8080 (user/pass: `admin` / `admin`)
- **MinIO Console**: http://localhost:9001 (use creds from `.env`)
- **Postgres**: localhost:5432 (airflow/airflow database)

### 4) Enable & run the DAG
- In Airflow UI, unpause `daily_etl_to_s3_and_db` and click **Trigger DAG** once.
- After it finishes:
  - Check **MinIO** → bucket `${MINIO_BUCKET}` → `kpis/daily_kpis.csv`
  - Check **Postgres** → table `daily_kpis`

### 5) Dashboard (Power BI)
- Open **Power BI Desktop** → **Get Data → Text/CSV** → select `airflow/dags/data/processed/daily_kpis.csv` (repo copy),
  or connect to your S3/MinIO object storage / Postgres table.
- Create a card for `record_count` and (if present) `completion_rate`.

---

## Project Structure
```
.
├── airflow
│   ├── dags
│   │   ├── etl_pipeline.py
│   │   └── utils
│   │       ├── extract.py
│   │       ├── loaders.py
│   │       └── transform.py
│   └── requirements.txt
├── data
│   ├── raw
│   │   └── mock_api.json
│   └── processed
│       └── .gitkeep
├── scripts
│   └── init_db.sql
├── tests
│   └── test_transform.py
├── .env.example
├── docker-compose.yml
└── README.md
```

---

## Notes
- Default API is `jsonplaceholder.typicode.com/todos`. If offline, the pipeline falls back to `data/raw/mock_api.json`.
- S3 is provided by **MinIO** locally. Adjust `.env` if using AWS S3.
- The DAG writes `daily_kpis.csv` and loads it into `daily_kpis` table.

**Enjoy!** If you deploy this publicly, remove default passwords and rotate secrets.
