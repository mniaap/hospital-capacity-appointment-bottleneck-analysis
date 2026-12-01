# Hospital Capacity and Appointment Bottleneck Analysis

Academic project for Data Engineering and Visualization Lab (23CSE3159). A privacy-conscious operational analytics system built entirely from reproducible synthetic data. It does not diagnose, recommend treatment, or make clinical decisions.

## Features

- Seeded generator for 6,500 appointments, 1,400 admissions, 24 doctors, 6 departments, and 360 beds, with intentionally injected and documented data-quality faults.
- Pandas ETL with extraction, quality report, conservative cleaning/quarantine, reusable transformations, SQLite load, and idempotent fact-table replacement.
- SQLAlchemy relational schema with PK/FK constraints and indexes.
- Separate PySpark DataFrame implementation with typed schemas, joins, null/date handling, grouping, a window calculation, and Parquet output.
- Streamlit dashboard with database-backed views, filters, drill-down, CSV exports, pipeline monitoring, and operational threshold flags.
- Pytest numerical tests for metrics, occupancy, cleaning assessment, bottlenecks, admissions, and repeat loads.

## Architecture

```mermaid
flowchart LR
  A[Seeded synthetic CSVs] --> B[Extract and assess]
  B --> C[Clean and quarantine]
  C --> D[Transform metrics]
  D --> E[(SQLite via SQLAlchemy)]
  E --> F[Streamlit and Plotly]
  D --> G[Processed CSV and quality JSON]
  A --> H[Optional PySpark pipeline]
  H --> I[Parquet outputs]
```

## Setup and run

Python 3.11–3.13 is recommended. Python 3.14 may be ahead of supported versions of some dependencies, particularly Spark. Install dependencies in a virtual environment:

```bash
python -m venv .venv
source .venv/bin/activate  # Windows: .venv\\Scripts\\activate
pip install -r requirements-spark.txt
python -m scripts.generate_data
python -m scripts.run_etl
streamlit run app.py
```

Set `HOSPITAL_RAW_DIR`, `HOSPITAL_PROCESSED_DIR`, `HOSPITAL_REPORT_DIR`, or `HOSPITAL_DB_URL` to change paths. By default, the SQLite database is `data/hospital.db` (ignored by Git).

### Spark processing

Spark is an educational and scalability path; this small local dataset does not benefit from distributed execution. Install Java 17 or newer, set `JAVA_HOME`, and install the optional Spark requirements with `pip install -r requirements-spark.txt`. Then run:

```bash
python -m scripts.run_spark --raw data/raw --output data/synthetic/spark
```

Spark results are written as Parquet by table. Spark may need resources beyond a small student laptop, and Java/Spark errors are reported with setup guidance.

### Tests and SQL

```bash
pytest -q
```

Documented parameterized query examples are in `sql/analytical_queries.sql`. SQLAlchemy access and validated table selection are demonstrated in `reports/export.py`.

## Repository structure

`analytics/` reusable formulas · `pipeline/` ETL · `database/` schema and engine · `spark/` Spark path · `dashboard/` dashboard data-access helpers · `app.py` Streamlit navigation · `reports/` exports · `sql/` examples · `scripts/` CLI entry points · `tests/` deterministic verification · `docs/` academic write-up.

## Screenshots

Add dashboard screenshots here after running the application (overview, capacity, bottlenecks, and data-quality pages).

## Assumptions and limitations

- Occupancy uses a half-open stay interval: admission day counts as occupied and discharge day does not. Open admissions remain occupied through the selected date.
- Doctor capacity is roster `daily_capacity` multiplied by the number of calendar dates whose English weekday is listed in `available_days`. It measures completed visits against scheduled appointment slots, not working hours.
- Appointment delay includes negative early starts; only completed records with parseable scheduled and actual timestamps contribute.
- Synthetic data reproduces plausible shapes but cannot establish real hospital behavior. Thresholds are adjustable management indicators, never clinical assessments.
