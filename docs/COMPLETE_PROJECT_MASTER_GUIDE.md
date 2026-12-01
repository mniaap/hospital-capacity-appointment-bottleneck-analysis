# Complete Project Master Guide

## Hospital Capacity and Appointment Bottleneck Analysis

**Course:** Data Engineering and Visualization Lab  
**Course code:** 23CSE3159  
**Purpose of this file:** definitive learning, source walkthrough, runbook, demonstration plan, troubleshooting guide, and viva workbook for the code currently in this repository.

> **Read this guide as an audit, not a promise.** It describes the actual files and behavior inspected in this workspace on 2026-11-13. The pandas ETL and dashboard have been run; the current PySpark process has not completed successfully because the available Java is 11 and Spark reports that it needs Java 17. A helper in `reports/report_generator.py` can create a small PDF if ReportLab is installed, but it is not connected to the dashboard or included in the core requirements. Inconsistencies and gaps are identified explicitly below.

## Table of contents

1. [How to use this guide and verification labels](#1-how-to-use-this-guide-and-verification-labels)
2. [Project from first principles](#2-project-from-first-principles)
3. [Actual architecture and end-to-end data journey](#3-actual-architecture-and-end-to-end-data-journey)
4. [Audited directory tree and file-by-file map](#4-audited-directory-tree-and-file-by-file-map)
5. [Environment, dependencies, and configuration](#5-environment-dependencies-and-configuration)
6. [Synthetic datasets and data dictionary](#6-synthetic-datasets-and-data-dictionary)
7. [Synthetic generator walkthrough](#7-synthetic-generator-walkthrough)
8. [Data engineering and pandas ETL](#8-data-engineering-and-pandas-etl)
9. [SQLite, SQLAlchemy, and relational design](#9-sqlite-sqlalchemy-and-relational-design)
10. [Pandas analytics and metric formulas](#10-pandas-analytics-and-metric-formulas)
11. [Bottleneck detection](#11-bottleneck-detection)
12. [PySpark implementation and verified runtime boundary](#12-pyspark-implementation-and-verified-runtime-boundary)
13. [Streamlit and Plotly dashboard walkthrough](#13-streamlit-and-plotly-dashboard-walkthrough)
14. [Exports and reporting](#14-exports-and-reporting)
15. [Tests and what they prove](#15-tests-and-what-they-prove)
16. [Exact setup and execution runbook](#16-exact-setup-and-execution-runbook)
17. [Examiner demonstration scripts](#17-examiner-demonstration-scripts)
18. [Troubleshooting and debugging handbook](#18-troubleshooting-and-debugging-handbook)
19. [Implementation boundaries, risks, and critical thinking](#19-implementation-boundaries-risks-and-critical-thinking)
20. [External viva workbook: 120 questions](#20-external-viva-workbook-120-questions)
21. [Alphabetical technical glossary](#21-alphabetical-technical-glossary)
22. [Examination readiness checklist](#22-examination-readiness-checklist)
23. [Thirty essential facts to remember](#23-thirty-essential-facts-to-remember)

---

## 1. How to use this guide and verification labels

This is a teaching document, so it explains basic terms before applying them to this code. The project is a university-scale local prototype. It is **not** a hospital information system and is not production-ready.

The guide uses these labels:

- **Verified here:** directly inspected or executed in this workspace.
- **Implemented, runtime unverified:** source code exists, but the required runtime path did not complete here.
- **Optional helper:** source exists, but it is not wired into the normal application or not in core dependencies.
- **Known limitation:** current code has a behavior or gap relevant to interpretation.
- **Theoretical note:** an explanation of a general engineering concept, not a claim that this project implements it.

### Audit snapshot

The workspace is `/home/mniaap/Projects/DVEL`. The root contains the source tree, synthetic raw CSVs, processed CSVs, quality JSON, and `data/hospital.db`. The current database has 6 departments, 23 cleaned doctors, 6,195 cleaned appointments, 1,398 cleaned admissions, 360 beds, 900 daily department metric rows, and 5 successful pandas run-history rows. The latest pipeline report records 8,292 input rows across the five raw files, 7,982 retained rows across those files, 310 excluded rows, and 2 exact/business-key duplicate rows (one appointment key and one admission key; in each case the duplicated row is also an exact duplicate).

The system Python is 3.14.8. Core requirements were installed into `.venv`; the audited versions were pandas 3.1.1, NumPy 2.5.4, SQLAlchemy 2.1.8, Streamlit 1.67.0, Plotly 6.9.0, and pytest 9.2.0. PySpark 4.3.0 is present in this virtual environment, but `java -version` reports OpenJDK 11. Running `python -m scripts.run_spark` failed with `UnsupportedClassVersionError`: Spark’s Java class file version 61 is newer than Java 11’s maximum class version 55. `spark/spark_session.py` then wraps the gateway failure with a Java 17+ setup message. No Spark Parquet outputs were created.

**Verified:** `python -m scripts.run_etl` completed; the nine tests present at that time passed, and after adding the department aggregation test the current test suite passed with **10 tests**. Streamlit AppTest rendered all seven routes without exceptions before the final drill-down change, and the affected bottleneck, data explorer, capacity pages were rechecked afterward. The Spark transformation module was inspected and syntax-parsed but was not executed because of Java incompatibility.

---

## 2. Project from first principles

### 2.1 What the project is

This is a local operational analytics application. It reads five CSV files describing departments, doctors, appointments, admissions, and a bed inventory. It checks data shape and selected quality rules, cleans the rows it can safely retain, computes summaries, writes cleaned CSV files, loads a relational snapshot into SQLite, and presents database-backed results in Streamlit with Plotly charts.

The central engineering lesson is the complete journey:

> independent files → controlled synthetic input → extraction → data-quality assessment → conservative cleaning → transformations and metrics → relational storage → query and visualization → downloadable operational summaries.

The project also contains an independent Spark implementation intended to demonstrate DataFrame operations and Parquet output. It is separate from the default pandas pipeline.

### 2.2 The operational problem

Hospitals coordinate multiple constrained resources. Appointment schedules use doctor time; inpatient stays use beds; departments organize both activities. If each operational record lives in a separate spreadsheet, a manager may not readily see that:

- a department has a high appointment delay and high admission volume at the same time;
- the number of completed visits is high or low relative to the roster’s estimated appointment capacity;
- a bed was occupied on a particular historical date, even though the stay is now closed;
- a source file contains invalid IDs, malformed dates, or duplicated rows that would distort a report.

**Hospital capacity management** means monitoring how demand for resources compares with the available inventory or planned capacity. In this project, “capacity” has two specific meanings: bed inventory from `bed_capacity.csv`, and roster appointment slots estimated from doctor weekday availability multiplied by `daily_capacity`.

**Appointment bottleneck analysis** means surfacing operational signals such as late starts, high department appointment volume, high bed occupancy, or a doctor’s completed appointments exceeding a configured proportion of estimated slots. The project does not model the full causal chain behind a delay. A delay flag says “inspect this operational pattern,” not “this is why it happened.”

### 2.3 Why combine datasets

The files use IDs as join keys. An appointment’s `doctor_id` and `department_id` connect a scheduled visit to its roster and department. An admission’s `bed_id` and `department_id` connect a stay to the bed inventory and department. Joining these sources permits calculations that one file alone cannot support. For example, appointment delay can be grouped by department only after appointment records are connected to the department name; occupancy needs both stay dates and bed inventory denominators.

A spreadsheet-only process tends to repeat manual lookup and filtering. It is vulnerable to slightly different department spellings, hidden duplicate rows, mixed date conventions, stale copies, and calculations that are difficult to reproduce. This project centralizes those steps in code and a database snapshot.

### 2.4 Intended users, scope, and non-goals

The intended user is a student demonstrating data-engineering concepts and, conceptually, an operations manager inspecting synthetic aggregate indicators. The application uses entirely synthetic fictional names and pseudonymous patient IDs. The user interface and downloadable appointment tables omit `patient_id`; the underlying synthetic source, processed CSV, and database retain it because it is part of the requested source model.

Deliberately outside scope:

- diagnosis, treatment, medication, triage, or any clinical decision;
- claims about real hospital performance;
- patient identity resolution or access to real patient data;
- predictive forecasting, causal inference, staff-hours accounting, authentication, role control, or production deployment;
- a real hospital’s scheduling system or integration with paid/cloud services.

### 2.5 Inputs and outputs

| Kind | Actual artifacts | Produced/consumed by |
|---|---|---|
| Inputs | Five `data/raw/*.csv` files | `pipeline.extract.extract_all()` and Spark reader |
| Cleaned data | Five entity CSVs plus `daily_department_metrics.csv` under `data/processed/` | `pipeline.run_pipeline.run_pipeline()` |
| Quality report | `data/reports/data_quality_report.json` | ETL and Data Quality page |
| Relational output | `data/hospital.db` | SQLAlchemy loader and Streamlit database reads |
| Optional Spark output | `data/synthetic/spark/<table>/` Parquet directories | `spark.spark_pipeline.run()`; not generated in this audited environment |
| User-facing output | KPI values, charts, tables, CSV downloads, summary text | `app.py` |
| Test output | pytest pass/failure report and temporary generator fixture CSVs | `tests/` |

---

## 3. Actual architecture and end-to-end data journey

### 3.1 Mermaid overview

```mermaid
flowchart LR
    GEN[scripts/generate_data.py\nNumPy seeded generator] --> RAW[data/raw\n5 synthetic CSVs]
    RAW --> EX[pipeline/extract.py\nread and basic schema check]
    EX --> QA[pipeline/validate.py\nsource counts, nulls, rule counts]
    QA --> CL[pipeline/clean.py\nnormalize, deduplicate, reject]
    CL --> TR[pipeline/transform.py + analytics/\nappointment and occupancy metrics]
    TR --> CSV[data/processed\nclean CSV snapshots]
    TR --> JSON[data/reports\nquality JSON]
    TR --> LOAD[pipeline/load.py\ntransactional snapshot replacement]
    LOAD --> DB[(data/hospital.db\nSQLAlchemy models + SQLite)]
    DB --> DA[dash/data.py\nallowlisted table reads]
    DA --> UI[app.py\nStreamlit routes and filters]
    UI --> PLOT[Plotly charts, KPI cards, tables, exports]
    RAW --> SP[spark/spark_transformations.py\nseparate optional Spark path]
    SP --> PQ[data/synthetic/spark\nParquet tables]
```

### 3.2 Each box in practical terms

1. **Generator:** creates deterministic reference, roster, appointment, bed, and admission records. Defects are added deliberately after valid-shaped base rows are made.
2. **Raw CSVs:** are the pipeline’s source-of-truth inputs for a run. `extract_all` expects all five named files.
3. **Extract/assess/clean:** read the CSVs as string-valued columns, check required column presence and report source defects, then normalize selected data and filter invalid rows.
4. **Analytics/transformation:** `appointment_metrics` adds delay minutes; `occupancy` reconstructs active beds; `build_daily_metrics` groups appointment facts and outer-joins occupancy by date and department.
5. **CSV and JSON outputs:** the run writes cleaned entity files and daily metrics, and writes the quality report. These are written before the SQLite load begins.
6. **SQLite load:** creates tables from SQLAlchemy model metadata if absent, deletes current snapshot rows in child-first order, inserts parent-first, inserts daily metrics, and records a run in one transaction.
7. **Dashboard data access:** `dashboard.data.read_table` allows a fixed set of table names and uses pandas to read each table.
8. **Streamlit:** `app.py` runs top-to-bottom on each interaction, presents one of seven routes, applies selected filters to pandas records, and creates interactive Plotly figures.
9. **Spark path:** `scripts.run_spark` starts a local Spark session and calls a separate Spark transformation function, then writes each returned DataFrame to Parquet. It does not load the Spark results to SQLite or serve them in Streamlit.

### 3.3 Dependency and call map

```mermaid
flowchart TD
  settings[config/settings.py] --> gen[scripts/generate_data.py]
  settings --> runner[pipeline/run_pipeline.py]
  extract[pipeline/extract.py] --> runner
  validate[pipeline/validate.py] --> runner
  clean[pipeline/clean.py] --> runner
  transform[pipeline/transform.py] --> runner
  appmetrics[analytics/appointments.py] --> transform
  occupancy[analytics/bed_occupancy.py] --> transform
  loader[pipeline/load.py] --> runner
  models[database/models.py] --> loader
  db[database/db.py] --> loader
  app[app.py] --> dashboarddata[dashboard/data.py]
  app --> analytics[analytics/*]
  app --> runner
  sparkscript[scripts/run_spark.py] --> sparkpipe[spark/spark_pipeline.py]
  sparkpipe --> session[spark/spark_session.py]
  sparkpipe --> transformations[spark/spark_transformations.py]
```

`app.py` is the single Streamlit application entry point. There are no separate `dashboard/overview.py`, `dashboard/capacity.py`, or similar page files; route rendering is inline in `app.py`. The dashboard package currently contains only `__init__.py` and `data.py`.

---

## 4. Audited directory tree and file-by-file map

This tree separates maintained source from generated artifacts. `.venv`, bytecode caches, and pytest cache are environment-generated/ignored, not authored application modules. The audit also found pytest temporary generator fixtures under `data/reports/pytest-of-<user>/`; these are test scratch files created because the project report directory was used as `TMPDIR`, not project reports or ETL outputs. The root is not currently a Git repository (`git status` reported “not a git repository”), although `.gitignore` and a GitHub-ready README are present.

```text
DVEL/
├── .env.example
├── .gitignore
├── README.md
├── requirements.txt
├── requirements-spark.txt
├── app.py
├── analytics/
│   ├── __init__.py
│   ├── admissions.py
│   ├── appointments.py
│   ├── bed_occupancy.py
│   ├── bottleneck_detection.py
│   ├── department_analysis.py
│   └── doctor_utilization.py
├── config/
│   └── settings.py
├── dashboard/
│   ├── __init__.py
│   └── data.py
├── data/
│   ├── hospital.db
│   ├── raw/
│   │   ├── admissions.csv
│   │   ├── appointments.csv
│   │   ├── bed_capacity.csv
│   │   ├── departments.csv
│   │   └── doctors.csv
│   ├── processed/
│   │   ├── admissions.csv
│   │   ├── appointments.csv
│   │   ├── bed_capacity.csv
│   │   ├── daily_department_metrics.csv
│   │   ├── departments.csv
│   │   └── doctors.csv
│   ├── reports/
│   │   ├── data_quality_report.json
│   │   └── pytest-of-<user>/... (local test scratch)
│   └── synthetic/ (Spark output destination; no Parquet created in this audit)
├── database/
│   ├── __init__.py
│   ├── db.py
│   ├── models.py
│   └── schema.sql
├── docs/
│   ├── COMPLETE_PROJECT_MASTER_GUIDE.md (this file)
│   ├── data_dictionary.md
│   ├── database_design.md
│   ├── methodology.md
│   ├── presentation_outline.md
│   ├── project_documentation.md
│   ├── results_and_analysis.md
│   └── viva_questions.md
├── pipeline/
│   ├── __init__.py
│   ├── clean.py
│   ├── extract.py
│   ├── load.py
│   ├── run_pipeline.py
│   ├── transform.py
│   └── validate.py
├── reports/
│   ├── export.py
│   └── report_generator.py
├── scripts/
│   ├── generate_data.py
│   ├── run_etl.py
│   └── run_spark.py
├── spark/
│   ├── spark_pipeline.py
│   ├── spark_session.py
│   └── spark_transformations.py
├── sql/
│   └── analytical_queries.sql
└── tests/
    ├── test_bed_occupancy.py
    ├── test_data_quality.py
    ├── test_database.py
    ├── test_dataset_generation.py
    ├── test_metrics.py
    └── test_transformations.py
```

### 4.1 Root files

| Path | Responsibility, dependencies, execution, and demonstration |
|---|---|
| `.env.example` | Commented examples of environment variable names: raw, processed, reports, and DB URL. It is not loaded by `python-dotenv` (that package is not installed or imported). To use a value, export/set it in the shell. It is optional and safe to delete; demonstrate it by showing a variable name and explaining `config/settings.py` reads `os.getenv`. |
| `.gitignore` | Excludes Python caches, virtual environments, `.env`, SQLite database files, Spark warehouse, generated raw/processed/report files, synthetic Spark outputs, and OS metadata. It includes exceptions for `.gitkeep` although no `.gitkeep` files are present. It does not create a Git repository. Essential for keeping generated artifacts out of commits, but not needed at runtime. |
| `README.md` | User-facing installation, feature, architecture, run, Spark, test, limitations, and screenshot-placeholder guide. It calls the dashboard package “data access helpers” in the current version. It is not a replacement for this file. |
| `requirements.txt` | Core Python dependencies only: pandas, NumPy, SQLAlchemy, Streamlit, Plotly, pytest. Install for the standard pipeline/dashboard. It intentionally does not list PySpark or ReportLab. |
| `requirements-spark.txt` | Includes `requirements.txt` and `pyspark>=3.5,<5`. Use it for the optional Spark path. It cannot install the Java runtime; Java must separately satisfy Spark’s requirements. |
| `app.py` | Streamlit entry point and all seven inline routes. Imports data, analytics, loader, reports; sets page layout; reads database tables; calculates/filter metrics; renders Plotly charts and CSV/text downloads. Run with `streamlit run app.py`. Its details are in [the dashboard section](#13-streamlit-and-plotly-dashboard-walkthrough). |

### 4.2 `config/`

| Path | Exact role |
|---|---|
| `config/settings.py` | Defines `ROOT`, `RAW_DIR`, `PROCESSED_DIR`, `REPORT_DIR`, `DB_URL`, and `SEED`. Path overrides come from environment variables `HOSPITAL_RAW_DIR`, `HOSPITAL_PROCESSED_DIR`, `HOSPITAL_REPORT_DIR`, and `HOSPITAL_DB_URL`. Imported by generator, ETL runner, and app. It executes on import, not as a command. |

### 4.3 `pipeline/`

| Path | Main behavior and call chain |
|---|---|
| `pipeline/__init__.py` | Empty package marker. No functions. Its presence makes package intent explicit; Python namespace packages can work without it in modern Python, but removing it changes package packaging assumptions. |
| `pipeline/extract.py` | `FILES` lists five required inputs; `extract_all(raw_dir)` checks each path, reads strings with `pd.read_csv(..., on_bad_lines='error')`, lowercases/strips headers, logs row counts, and returns a dictionary of DataFrames. Called by `run_pipeline`. |
| `pipeline/validate.py` | `REQUIRED`, `BUSINESS_KEYS`, `assess(data)`, `parse_dates(series)`, `validation_issues(data)`. Checks required columns, source row counts, exact/business-key duplicates, null counts, appointment status/date/time/duration/references/doctor-department relation, doctor required fields, and admission date/range/dept/bed checks. Called before clean and before writing the report. Rule counts can overlap. |
| `pipeline/clean.py` | `clean_data(raw)` copies the mapping; lowercases columns; drops exact duplicates; keeps first department/doctor/bed business IDs; drops incomplete dimensions/rosters; coerces roster capacity; normalizes date/time/status strings; filters invalid appointment records; validates admission date order and references; drops duplicate admission IDs; removes appointments whose doctor and department disagree. It returns cleaned DataFrames. See [cleaning details](#8-data-engineering-and-pandas-etl). |
| `pipeline/transform.py` | `build_daily_metrics(data)` creates delay-enriched appointments, groups appointment counts, mean delay, and delayed percentage by date/department, computes occupancy, outer joins the two, and fills missing aggregate values with zero. Returns the dataframe loaded/stored as daily metrics. |
| `pipeline/load.py` | `load_data(engine,data,daily,run)` creates model tables, deletes old snapshot rows in child-first order, inserts dimensions before fact tables, inserts daily metrics and run metadata, all inside `engine.begin()` transaction. Unused imports (`PipelineRun`, datetime, timezone, pandas) are present. |
| `pipeline/run_pipeline.py` | Orchestrates extract → assess → clean → counts → transform → CSV/JSON writes → SQLite load. `run_pipeline(...)` accepts paths, URL, and a `mode` string. **The `mode` argument only gets written to run metadata; it does not choose Spark.** Spark is invoked by a separate script. It also writes a success-labelled quality report before database loading succeeds; if load fails, that report may falsely imply successful completion. |

### 4.4 `analytics/`

| Path | Functions and role |
|---|---|
| `analytics/__init__.py` | Empty package marker. |
| `analytics/appointments.py` | `appointment_metrics(df)` copies appointments, parses dates, and adds `delay_minutes` only for `Completed` rows with both time values. `appointment_summary(df)` calculates counts, delay mean/median/max, late percentage, cancellation/no-show rates, and completed consultation mean. Returns a dictionary including the valid delay series. |
| `analytics/bed_occupancy.py` | `occupancy(admissions,beds,dates=None)` counts distinct inventory beds per department; determines date span from admission minimum to discharge maximum (or first admission date if all discharges are null); for each day and department counts distinct active bed IDs using admission-inclusive/discharge-exclusive dates; returns date, department, occupied, total, percent. |
| `analytics/doctor_utilization.py` | `doctor_utilization(appointments,doctors,start_date=None,end_date=None)` infers range from appointment dates when omitted, counts calendar days whose English weekday appears in pipe-delimited `available_days`, multiplies by each doctor’s daily capacity, counts completed visits in the range, and returns utilization percent. It is slot utilization, not work-hour utilization. |
| `analytics/admissions.py` | `admission_trends(admissions)` parses event dates, counts admissions/discharges per date, fills missing event counts with zero, calculates net movement, computes whole-day difference for valid closed stays, and returns `(daily_dataframe, average_los_or_None)`. |
| `analytics/bottleneck_detection.py` | `detect_bottlenecks(...)` evaluates department average delay and occupancy, optional doctor utilization and daily admission counts, applies thresholds, assigns severity, and returns only flagged records. No “Normal” rows are emitted. See [bottleneck section](#11-bottleneck-detection). |
| `analytics/department_analysis.py` | `department_performance(appointments,departments,admissions=None,occupancy=None)` uses delay-enriched appointments grouped by department to produce appointment count, mean delay, late percentage, cancellation rate and no-show rate; left joins department names; optionally adds admission volume and average occupancy. This is used by the department dashboard and tested numerically. |

### 4.5 `database/`

| Path | Responsibility |
|---|---|
| `database/__init__.py` | Empty package marker. |
| `database/db.py` | `make_engine(url)` creates a SQLAlchemy engine. For SQLite it registers a `connect` event that runs `PRAGMA foreign_keys=ON` for each DB-API connection. An unused `sessionmaker` import remains; no ORM session is currently created. |
| `database/models.py` | Declarative SQLAlchemy `Base` and seven mapped classes: Department, Doctor, Bed, Appointment, Admission, DailyMetric, PipelineRun. Defines primary keys, foreign keys, nullability, indexes via `index=True`, and daily unique `(date,department_id)`. `Date` and `Time` imports are unused; date/time columns are actually strings. |
| `database/schema.sql` | Comments plus two explicit `CREATE INDEX` statements (appointment date/status composite and admission dates composite). **The ETL never reads or executes this file.** The actual DB schema is created by `Base.metadata.create_all`; the current database therefore has ORM-declared single-column indexes, not these two composite indexes. |

### 4.6 `dashboard/`

| Path | Responsibility |
|---|---|
| `dashboard/__init__.py` | Package docstring says page orchestration is in `app.py`, metrics in `analytics/`. |
| `dashboard/data.py` | Allowlist `TABLES` and `read_table(engine,name)`. Rejects unsupported names with `ValueError`, reads a table to pandas, but catches all read errors and returns an empty DataFrame. The catch-all can hide a genuine schema/database problem as an empty view. Called through `app.table()`. |

### 4.7 `data/` generated artifacts

The `data/` tree is runtime output and is ignored by Git patterns. Raw synthetic CSVs can be regenerated with the generator; processed CSVs, quality JSON, and SQLite are pipeline outputs. `data/synthetic/` is the Spark output root, but no Parquet was produced in the verified run. Pytest temporary fixture folders under `data/reports/pytest-of-...` are incidental scratch artifacts, not actual quality reports.

### 4.8 `spark/` and `scripts/`

| Path | Responsibility |
|---|---|
| `spark/spark_session.py` | `create_spark(app_name=...)` builds a local `SparkSession` with `master('local[*]')`, UTC SQL timezone, and wraps startup errors with Java/PySpark guidance. |
| `spark/spark_transformations.py` | `clean_and_aggregate(spark,raw_dir)` declares schemas; reads five CSVs; cleans/deduplicates; joins dimensions; calculates delays, daily department metrics, occupancy expansion, roster capacity, appointment summary/status/hour tables, admission flow/LOS, and a doctor window count. Full details are in [PySpark](#12-pyspark-implementation-and-verified-runtime-boundary). |
| `spark/spark_pipeline.py` | `run(raw_dir,output_dir)` starts Spark, invokes transformations, writes every returned DataFrame as overwrite-mode Parquet, returns row counts, and stops the session in `finally`. If session creation fails, the `try/finally` is not entered because creation precedes it. |
| `scripts/generate_data.py` | `generate(out_dir,seed,appointment_count,admission_count)` creates all five raw CSVs and reports raw counts; argparse `__main__` supports `--out`, `--seed`, `--appointments`, `--admissions`. |
| `scripts/run_etl.py` | Argparse wrapper for raw/processed/report paths and database URL; calls pandas `run_pipeline`. |
| `scripts/run_spark.py` | Argparse wrapper for raw and output directory; calls Spark `run`. |

### 4.9 `reports/` and `sql/`

| Path | Responsibility and status |
|---|---|
| `reports/export.py` | `query_table(engine,table,where='',params=None)` allowlists table names and reads SQL through SQLAlchemy text; `where` is interpolated into SQL and must only be supplied by trusted code, while values should be in `params`. `operational_summary(...)` returns one sentence with appointment count, mean delay, department row count, and flag count. The app calls it with an empty bottleneck DataFrame, so its exported flag count is always zero—known bug. `query_table` is not used by the dashboard. |
| `reports/report_generator.py` | `create_pdf(summary,destination)` lazily imports ReportLab, creates a one-page PDF, writes a title and only the first 115 characters of summary. ReportLab is not in requirements; the function is not called by the app or tested. `operational_summary` import in this file is unused. Treat as optional/unintegrated, not a demonstrated export feature. |
| `sql/analytical_queries.sql` | Six documented examples: delay by department with date parameters; historical peak occupancy; doctor slot utilization with recursive weekday calendar; daily admissions; status counts; threshold query against daily metrics. It is a reference file and is not called at runtime by `app.py`. The application’s table reads are pandas `SELECT *` through `dashboard/data.py`; the ETL writes through `to_sql`. |

### 4.10 `tests/` and `docs/`

There are six test modules and ten test functions; details are in [testing](#15-tests-and-what-they-prove). Tests use small deterministic frames and `tmp_path`. There is no Spark test, no AppTest committed in `tests/`, and no test for PDF, SQL examples, pipeline failure audit, full CLI, filters, or exported content.

Existing docs are `README.md`, `docs/data_dictionary.md`, `database_design.md`, `methodology.md`, `presentation_outline.md`, `project_documentation.md`, `results_and_analysis.md`, and `viva_questions.md`. They give concise project context. A few older statements are now stale: `project_documentation.md` says results are intentionally not prewritten although `results_and_analysis.md` now contains measured results; the latter then asks the student to record counts that it already records. This master guide takes the current database/report snapshot as the audited source of truth.

---

## 5. Environment, dependencies, and configuration

### 5.1 Dependency concepts

A Python **package** is reusable code installed into an interpreter environment. `requirements.txt` is a list of package constraints, not a lockfile: it says acceptable version ranges, but does not pin one exact complete dependency graph. `.venv` isolates installed packages from system Python so one project’s version choices do not alter another project.

| Name | Project use | Core/optional | If missing |
|---|---|---|---|
| Python 3.11+ | Runs all scripts and app; uses type syntax such as `str | None`. Python 3.11–3.13 is recommended in README. | Essential | Nothing runs. |
| pandas | CSV reading/writing, DataFrames, joins, grouping, calculations, dashboard table loads. | Core | ETL/dashboard imports fail. |
| NumPy | `default_rng`, random integer/choice/normal/exponential/clipping in generator. | Core | Dataset generator fails. |
| SQLAlchemy | Engine, event hook, ORM declarative models, schema creation, SQL text. | Core | database/loader imports fail. |
| SQLite | Python’s embedded DB engine; the file is `data/hospital.db`. No separate server package. | Core runtime | database cannot be opened/created if SQLite support is absent from Python build. |
| Streamlit | Web application, page routing widgets, KPI cards, tables, downloads. | Core | `streamlit run` unavailable and `app.py` import fails. |
| Plotly | `plotly.express` charts. | Core | app import/chart functions fail. |
| pytest | Unit/integration test runner. | Core requirements here | Tests cannot run; app/ETL still can. |
| PySpark | Separate Spark DataFrame and Parquet path. | Optional `requirements-spark.txt` | `create_spark` wraps import/start error with setup guidance. |
| Java | JVM Spark runtime. | Required only by Spark | Spark gateway fails. This host Java 11 failed with Spark 4.3; use Java 17+ as module message states. |
| ReportLab | Lazy import in optional PDF helper only. | Optional, not declared | `create_pdf` raises `RuntimeError` asking to install ReportLab. |
| Pandera | Not imported or used. | Not used | No effect. Validation is custom pandas/Python logic. |
| `python-dotenv` | Not imported or used. | Not used | `.env.example` does not load automatically; set environment variables in shell. |

### 5.2 Settings behavior

`config/settings.py` calculates `ROOT` from its own path, then uses `os.getenv(name, default_path)`. `DB_URL` defaults to `sqlite:///<absolute-project-path>/data/hospital.db`; four slashes appear because a SQLite URL combines `sqlite:///` and an absolute path beginning with `/`. `SEED=3159` is passed as the generator’s default. There is no command-line seed setting for ETL; the generator has `--seed`.

Example shell overrides (run in a shell; do not paste into Python):

```bash
export HOSPITAL_RAW_DIR="$PWD/data/raw"
export HOSPITAL_PROCESSED_DIR="$PWD/data/processed"
export HOSPITAL_REPORT_DIR="$PWD/data/reports"
export HOSPITAL_DB_URL="sqlite:///$PWD/data/hospital.db"
```

PowerShell uses `$env:HOSPITAL_RAW_DIR = "..."`; the settings module reads the process environment when imported. `.env.example` is only a template and does not make `export` unnecessary.
---

## 6. Synthetic datasets and data dictionary

### 6.1 Source files and observed sizes

Five CSVs live in data/raw. They are locally generated, contain no real patient data, and include controlled defects.

| CSV | Base generator count | Current raw rows | Current cleaned rows |
|---|---:|---:|---:|
| departments.csv | 6 | 6 | 6 |
| doctors.csv | 24 | 24 | 23 |
| appointments.csv | 6,500 | 6,501 | 6,195 |
| admissions.csv | 1,400 | 1,401 | 1,398 |
| bed_capacity.csv | 360 | 360 | 360 |

The source calendar is 150 consecutive dates, 2026-01-01 through 2026-05-30. The extractor reads every CSV field as a string first, then cleaning converts selected columns.

### 6.2 Relational relationships

```mermaid
erDiagram
    DEPARTMENTS ||--o{ DOCTORS : contains
    DEPARTMENTS ||--o{ APPOINTMENTS : schedules
    DOCTORS ||--o{ APPOINTMENTS : attends
    DEPARTMENTS ||--o{ BED_CAPACITY : owns
    DEPARTMENTS ||--o{ ADMISSIONS : records
    BED_CAPACITY ||--o{ ADMISSIONS : assigned_to
    DEPARTMENTS ||--o{ DAILY_DEPARTMENT_METRICS : summarized_by
    DEPARTMENTS {
      string department_id PK
      string department_name
      string location
    }
    DOCTORS {
      string doctor_id PK
      string department_id FK
      string available_days
      int daily_capacity
    }
    APPOINTMENTS {
      string appointment_id PK
      string doctor_id FK
      string department_id FK
      string appointment_date
      string appointment_status
    }
    BED_CAPACITY {
      string bed_id PK
      string department_id FK
      string bed_type
      string capacity_status
    }
    ADMISSIONS {
      string admission_id PK
      string department_id FK
      string bed_id FK
      string admission_date
      string discharge_date
    }
    DAILY_DEPARTMENT_METRICS {
      int id PK
      string department_id FK
      string date
      int appointment_count
      float occupancy_pct
    }
```

A primary key (PK) uniquely identifies a row, for example appointment_id A000001. A foreign key (FK) must reference a matching parent key, for example appointments.doctor_id must exist in doctors. SQLite enforces these links because the SQLAlchemy connection hook enables foreign keys. daily_department_metrics additionally has a unique constraint on (date, department_id). pipeline_runs is an audit table with no relationship to operational entities.

### 6.3 Data dictionary: departments.csv

| Column | Actual example | Rule / relation | Later use |
|---|---|---|---|
| department_id | D00 | Required PK/business key | Joins to doctors, appointments, admissions, beds, daily metrics. |
| department_name | Cardiology | Required; not declared unique | Labels and grouping. |
| location | Block A | Required in source contract; DB non-null | Descriptive only. |

Department names are Cardiology, Emergency, Orthopedics, Pediatrics, Neurology, General Medicine. IDs are D00–D05.

### 6.4 Data dictionary: doctors.csv

| Column | Example | Rule / relation | Later use |
|---|---|---|---|
| doctor_id | DR001 | Required PK/business key | Appointment FK and utilization group. |
| doctor_name | Dr. Mira Rao | Required to keep roster; one blank/null source value is rejected | Display and bottleneck reason. |
| department_id | D00 | Required FK to departments | Department grouping. Cleaner does not explicitly reject unknown doctor departments, which can fail DB loading. |
| available_days | Monday|Tuesday|Wednesday|Thursday|Friday|Saturday | Required pipe-separated weekdays | Capacity denominator. |
| shift_start | 09:00 | Source-required string; not validated or used by formula | Roster description only. |
| shift_end | 17:00 | Source-required string; not validated or used by formula | Roster description only. |
| daily_capacity | 24 | Read as string; numeric coercion; valid 1–1,000; stored integer | Multiplied by roster-available dates. |

Raw roster has 24 rows, four per department. The missing-name row is DR001; after cleaning D00 has three doctors and each other department has four.

### 6.5 Data dictionary: appointments.csv

| Column | Current source example | Rule / relation | Later use |
|---|---|---|---|
| appointment_id | A000001 | Required PK; exact duplicates removed. Conflicting repeated IDs are detected but pandas cleaning does not explicitly deduplicate by ID, so a new conflict could violate the DB PK. | Record identity/count. |
| patient_id | P00907 | Required; SQL non-null; synthetic pseudonym | Kept internally in DB/processed CSV, hidden from dashboard tables/downloads. Not a metric input. |
| doctor_id | DR014 | Required FK to a retained doctor | Doctor utilization/performance. |
| department_id | D01 | Required FK to department | Department summaries. |
| appointment_date | 2026-03-10; one injected value uses a month/day/year string | Required; mixed-format parse, normalized ISO | Date filters, delay, daily counts. |
| scheduled_time | 17:00:00 | Required; parsed and normalized HH:MM:SS | Delay baseline and hour charts. |
| actual_start_time | 17:15:00; blank for non-completed | Completed requires valid clock; other statuses may be blank | Actual-vs-scheduled and delay. |
| appointment_status | Completed, raw No-show, Cancelled | Normalized to Completed, Cancelled, No-Show; invalid Waiting rejected | Delay mask, distributions, rates. |
| appointment_type | Emergency, General, Follow-up | Required and title-normalized; no explicit allowed-category check | Retained, not currently a core aggregation. |
| consultation_duration_minutes | 24 | Coerce numeric; retain 1–480; integer after cleaning | Average completed duration. Blank and -12 injected. |

Clean status totals are Completed 4,833, Cancelled 853, No-Show 509. Type totals are Follow-Up 2,086, Emergency 2,058, General 2,051. These are seed-specific synthetic values.

### 6.6 Data dictionary: admissions.csv

| Column | Example | Rule / relation | Later use |
|---|---|---|---|
| admission_id | AD00001 | Required PK; first duplicate ID kept after filtering | Stay identity/count. |
| patient_id | P02563 | Required non-null synthetic pseudonym | Internal retention only; omitted from dashboard display/download; not used in formulas. |
| department_id | D02 | Required FK to department | Admission volumes and occupancy grouping. Not checked against bed’s department in pandas cleaner. |
| admission_date | 2026-05-30 | Required valid date, normalized ISO | Stay start/admission count. |
| discharge_date | 2026-01-12 or blank | Blank is open stay; if set it must be on/after admission | Occupancy release, discharge count, LOS. There are 40 open stays. |
| admission_type | Emergency, Transfer, Planned | Required; no current type-based chart | Descriptive. |
| bed_id | B0081 | Required FK to inventory | Active bed count. |

Clean admission types: Emergency 479, Transfer 469, Planned 450. By department: D00 252, D01 228, D02 210, D03 230, D04 218, D05 260.

### 6.7 Data dictionary: bed_capacity.csv

| Column | Example | Rule / relation | Later use |
|---|---|---|---|
| bed_id | B0001 | Required PK/business key; retain first | FK target and distinct occupancy count. |
| department_id | D00 | Required FK; unknown departments are dropped | Department denominator. |
| bed_type | General, ICU, Observation | Required, not in occupancy formula | Descriptive only. |
| capacity_status | Available | Required, but all generated beds have this value | Not used to filter inventory or calculate occupancy. |

There are 60 beds in each department and 120 per bed type. Current availability is computed as total inventory minus active distinct beds, not from capacity_status.

### 6.8 Derived daily metrics

data/processed/daily_department_metrics.csv is created by ETL, not a raw source. It contains date, department_id, appointment_count, average_delay_minutes, delayed_pct, occupied_beds, total_beds, occupancy_pct. SQLite adds id and enforces uniqueness on date + department. Appointment count includes all statuses; delay statistics only include valid completed delay values. Occupancy is joined independently with an outer join. Missing aggregates are filled with zero; zero may mean no appointment group, not proof of measured zero-delay appointments.

---

## 7. Synthetic generator walkthrough

Source: scripts/generate_data.py. The reusable function is generate(out_dir, seed, appointment_count, admission_count); the main block defines argparse CLI flags.

1. pathlib.Path handles paths, argparse handles command-line values, NumPy provides the random generator, pandas builds tables, and config.settings supplies default directory/seed.
2. np.random.default_rng(seed) creates a deterministic random stream. Same seed and same arguments reproduce generated CSV bytes in the test. A different seed changes sampled records.
3. Six department names are enumerated into D00–D05; chr(65+i) produces Block A–F.
4. Twenty-four fictional doctors are built. i modulo six assigns four roster rows to each department. First and last names are selected from fixed lists. All rosters list weekdays Monday–Saturday, 09:00–17:00, daily capacity 24.
5. Three hundred sixty beds are created; j modulo six distributes 60 per department. IDs use B0001 form; types cycle; status is always Available.
6. pandas date_range creates 150 dates beginning 2026-01-01 and ending 2026-05-30.
7. Every appointment randomly selects a doctor/date, hour from 8 through 17, and quarter-hour from 00/15/30/45. Status probabilities: 78% Completed, 14% Cancelled, 8% No-show. Completed delay is normal with mean 18 and standard deviation 24, converted to int. Noncompleted actual time is blank. Duration is normal with mean 22/stddev 8, clipped to 5–65. Sequential appointment IDs and sampled pseudonyms P00001–P03000 are used.
8. Each admission selects a bed/date. Stay length is exponential(scale 4)+1, clipped 1–18 days. If discharge lies after the calendar maximum, the field is left blank; otherwise it is ISO-formatted.
9. Defects are applied after valid base tables: missing duration; Waiting status; invalid department D99; malformed time 29:75:00; negative duration -12; one US date; duplicate appointment; invalid admission department D98; unparseable admission date; duplicate admission; blank doctor name. Row positions and values are fixed.
10. Five CSV files are written with index=False. Return counts include intentional duplicates.
11. CLI flags are --out, --seed, --appointments, --admissions. Because faults are assigned to fixed row indexes, very small appointment/admission counts are unsupported; the deterministic test uses 60 and 50.

Synthetic generation does not model genuine correlation, real appointment books, holidays, changing rosters, bed conflicts, real identities, or true patient journeys. A bed may be sampled for overlapping admissions. Occupancy counts unique bed IDs and therefore cannot represent multiple simultaneous stays in the same bed separately.

---

## 8. Data engineering and pandas ETL

### 8.1 Fundamentals

Data engineering builds systems that reliably move, validate, transform, store, and provide data. Ingestion brings records into a controlled pipeline. ETL means Extract, Transform, Load: read sources, standardize/derive values, persist outputs. A pipeline is the sequence of these tasks.

Reproducibility here comes from fixed generation seed, source dates, documented code, and local inputs. Run UUIDs and timestamps differ each time. Idempotence means a repeated ETL refreshes the current database snapshot rather than duplicating facts; pipeline_runs intentionally accumulates history.

### 8.2 Extract: pipeline/extract.py

FILES contains exactly the five expected basenames. extract_all(raw_dir) turns the argument into a Path, checks each named CSV, raises FileNotFoundError for a missing one, and uses pandas read_csv with dtype string and on_bad_lines error. Parser exceptions are wrapped in ValueError with the source path. Header names are stripped/lowercased, row counts are logged, and a dictionary of DataFrames is returned.

A DataFrame is a labeled rectangular table. Reading all source fields as strings avoids accidental type inference from malformed values; cleaning decides which fields become numbers/dates. Extract does not define typed schema classes; assess verifies required headers next.

### 8.3 Assessment and validation

assess(data) compares each table’s headers with REQUIRED and raises ValueError if any are missing. It records total rows, max(exact duplicate rows, duplicate business keys), null counts, then placeholders for cleaned counts. validation_issues(data) returns detailed rule counts. Counts can overlap; a row may violate more than one rule.

| Check | Actual detection | Handling |
|---|---|---|
| Required header | Difference from REQUIRED list | Stops run with table and missing columns. |
| Exact duplicates | DataFrame.duplicated() | Removed during cleaning. |
| Duplicate business key | duplicated(BUSINESS_KEYS[table]) | First row kept for departments/doctors/beds; admissions are deduplicated by ID. Conflicting duplicate appointment IDs are not explicitly removed by pandas cleaner. |
| Missing values | isna().sum() by source column | Reported; cleaning decides whether row can remain. |
| Appointment status | strip/title then isin allowed values | Invalid status excluded. |
| Appointment date | parse_dates with errors=coerce, format=mixed | Valid alternate representation standardized; unparseable date rejected. |
| Appointment schedule time | pandas mixed-format parse | Invalid becomes missing and row rejected. |
| Actual time | Completed plus invalid/missing parsed actual | Completed invalid-time row rejected; blank for cancellation/no-show is expected. |
| Duration | to_numeric then between 1 and 480 | Invalid, missing, nonnumeric, negative, zero, or >480 rejected. |
| Appointment refs | membership in source department/doctor ID sets | Appointment excluded if not found. |
| Doctor-department match | map doctor_id to roster department and compare | Appointment removed on mismatch. |
| Doctor completeness | missing required roster fields | Roster row dropped; referring appointments subsequently fail membership. |
| Admission date/order | parsed date and discharge >= admission when present | Invalid date/reversed stay rejected; open stays retained. |
| Admission references | membership tests for department and bed | Invalid references rejected. |

In the current JSON, actual_start_time is null in 1,430 rows, mostly expected noncompleted visits; one Completed record has an invalid actual clock. The one US-format date is valid and normalized rather than rejected.

Known coverage gaps: the issue report does not fully attribute all 305 removed appointment records. It compares doctor references against the raw doctor IDs, so it does not separately identify all appointments referring to DR001 after that incomplete roster is removed. It also does not detect every bad doctor department, admission-to-bed department mismatch, or ID/domain issue.

### 8.4 Clean: pipeline/clean.py

clean_data(raw) copies each frame and normalizes header text. Exact duplicates are dropped first.

- Departments: keep first department_id; drop missing ID/name. A missing location can survive cleaning but violate the database model’s NOT NULL constraint.
- Doctors: keep first ID; require ID, name, department, available_days, capacity; coerce capacity; retain 1–1,000; convert to int. It does not validate shift times, weekday vocabulary, or doctor department existence.
- Beds: keep first bed ID; require bed ID/department/type/status; reject missing or unknown department.
- Appointments: parse dates and times; normalize statuses/types with title casing; coerce duration. Keep rows with required identifiers/type/date/schedule, allowed status, known doctor/department, valid time (completed requires actual time), duration 1–480. Then compare roster doctor department and appointment department; remove mismatches.
- Admissions: normalize dates; require ID/patient/type/admission date, valid department and bed, discharge absent or not earlier than admission; keep first admission ID.

Deleting removes an invalid row from clean outputs. Canonicalizing changes representation without changing meaning, e.g. converting a valid 03/10/2026 date to ISO. Imputing estimates a missing value; this project does not invent a start or discharge. Quarantining would retain rejected row content in a separate store; this project does not create a quarantine file/table. Raw sources remain as the recovery source, while reports retain counts/rules. The pipeline message says “quarantined by exclusion,” but precisely the records are rejected/excluded, not persisted to quarantine.

### 8.5 Transform: pipeline/transform.py

build_daily_metrics(data) calls appointment_metrics, formats date as ISO, and groups appointment rows by date + department:
- appointment_count counts appointment IDs across all statuses;
- average_delay_minutes averages valid non-null completed delays;
- delayed_pct measures valid delay values >0 divided by valid-delay count.

Example: two completed visits with +12 and -3 minutes and one cancelled visit gives count 3; mean delay 4.5; late rate 50%. The cancelled row does not contribute to delay denominator.

It then calls occupancy(admissions,beds), standardizes occupancy date strings, outer-merges by date/department, fills selected missing aggregate fields with zero, returns the output DataFrame.

### 8.6 Load, transactions, reruns, and failure behavior

load_data(engine,data,daily,run) calls Base.metadata.create_all, then starts engine.begin transaction. It deletes child tables before parent tables; inserts departments/doctors/beds before appointment/admission facts, then daily metrics, then pipeline_runs. pandas to_sql appends into ORM-created constrained tables. A text statement with bound values writes the run row. If an exception occurs inside transaction, the DB changes should roll back.

Rerun replaces current snapshot rows but keeps earlier pipeline_runs records. The database test loads twice into in-memory SQLite and expects one appointment row and two run-history rows.

Important ordering flaw: run_pipeline writes clean CSVs and the JSON report before attempting the database load and prepares run status success first. If DB loading fails, files may look successful while DB is rolled back. Failed attempts are not recorded in pipeline_runs.

---

## 9. SQLite, SQLAlchemy, and relational design

### 9.1 Database concepts

A relational database stores records in tables with defined relationships. A table’s columns define fields; a row is one entity/fact. SQLite stores the database in a local file and does not require a running database server, which makes it useful for a laptop-scale course project. It is not a replacement for a managed multi-user production database.

SQLAlchemy provides a database Engine and declarative mapping. An ORM maps Python classes to SQL tables, but this project mostly uses the ORM to define metadata and constraints; pandas to_sql performs the bulk inserts. No SQLAlchemy Session is used. The engine is a reusable connection factory/pool, not one persistent connection.

A primary key prevents duplicate entity identifiers. A foreign key ensures a child points at a parent. An index can accelerate lookup/filtering but costs disk and makes writes somewhat more expensive. A unique constraint enforces a value combination, such as one department metric per date. A transaction groups database mutations into an all-or-nothing operation. Normalization separates shared entities (for example department name) from event rows to avoid repeating and inconsistently editing that value in every appointment.

### 9.2 Actual ORM model mapping

database/models.py defines Base and seven classes:

- Department → departments: department_id primary key; department_name and location non-null.
- Doctor → doctors: doctor_id primary key; department_id references departments; department ID indexed.
- Bed → bed_capacity: bed_id primary key; department_id FK and index.
- Appointment → appointments: appointment_id PK; patient_id non-null; doctor_id FK/index; department_id FK/index; appointment_date/index; appointment_status/index; time/status/type/duration fields.
- Admission → admissions: admission_id PK; patient_id non-null; department and bed foreign keys/indexes; admission_date indexed; discharge can be null.
- DailyMetric → daily_department_metrics: autoincrement id PK; date and department indexes; department FK; counts/percentages; unique date+department.
- PipelineRun → pipeline_runs: run_id PK and status/mode/timestamps/record counts/message.

The model imports Date and Time types, but does not use them. Appointment/admission times and dates are strings in the created SQLite tables. Database models also do not declare ON DELETE cascades; ETL manually deletes in child-first order.

database/db.py uses SQLAlchemy create_engine(url,future=True). For SQLite it registers a connect listener; every DB-API connection runs PRAGMA foreign_keys=ON. This is critical because SQLite foreign key enforcement is not automatically enabled for every connection by default.

### 9.3 Actual database inventory and indexes

At audit time, data/hospital.db contained:
- departments: 6 rows
- doctors: 23
- appointments: 6,195
- admissions: 1,398
- bed_capacity: 360
- daily_department_metrics: 900
- pipeline_runs: 5

Foreign-key audit showed doctors.department_id → departments; appointments.department_id → departments and doctor_id → doctors; admissions.department_id → departments and bed_id → bed_capacity; bed_capacity.department_id → departments; daily metrics department_id → departments.

Indexes visible in sqlite_master are generated by mapped fields with index=True, plus primary-key autoindexes and unique date/department. database/schema.sql adds two composite-index statements, but no code executes that file. The existing database has no indexes for those SQL declarations unless a user executes the file manually.

### 9.4 Query examples and how to explain them

The six examples live in sql/analytical_queries.sql and are not automatically called.

1. **Delay by department:** joins appointments and departments on department_id; filters Completed, actual start present, and inclusive ISO start/end dates; julianday turns timestamp text into numeric day values; actual minus scheduled × 1,440 converts days to minutes; AVG and GROUP BY summarize department. Values start_date/end_date are bind parameters.
2. **Peak historical occupancy:** reads precomputed daily_department_metrics, joins names, groups per department, takes MAX occupancy, sorts descending. It asks for historical maximum, not current occupancy.
3. **Doctor utilization:** recursive CTE emits each date in the requested range. A capacity CTE cross joins each doctor with those dates, checks the weekday number against pipe-delimited available_days using instr, sums eligible days, multiplies daily_capacity. A completed CTE counts completed appointments in the date range. Final SELECT left joins observed visits and divides by estimated slots, handling zero slots. This mirrors roster slot assumptions.
4. **Admission daily trend:** date-range filter, GROUP BY admission_date, COUNT, ORDER BY date.
5. **Status distribution:** groups normalized status and counts rows.
6. **Department pressure:** joins daily metrics to department, selects rows above bound delay OR occupancy limits.

In SQL, JOIN aligns related rows; WHERE filters before aggregation; GROUP BY defines groups; AVG/MAX/COUNT summarize each group; ORDER BY controls output ordering; a named parameter such as :start_date lets a caller bind a value rather than splice user text.

reports/export.query_table has a table allowlist and accepts bound params, but its optional where fragment is inserted into the SQL string. Keep that fragment trusted/static. dashboard.data.read_table has a separate allowlist and performs SELECT *.

---

## 10. Pandas analytics and formulas

All formulas are operational, not clinical. Let A be the cleaned appointment rows, C the completed rows with valid schedule/actual timestamps, dᵢ a valid delay, and Bₖ the inventory beds for department k.

### 10.1 Appointment delay

Source/function: analytics/appointments.py, appointment_metrics(df).

The function copies the frame, parses appointment_date, creates a missing delay column, and masks Completed rows with both clock values. It concatenates date and time to form timestamps and subtracts scheduled from actual:

**delayᵢ (minutes) = (actual_startᵢ − scheduled_startᵢ) × 60 seconds/minute.**

Example: 09:15 actual minus 09:00 scheduled = +15 minutes (late). 09:50 actual minus 10:00 = −10 (early). For those two records, mean = (15−10)/2 = 2.5, median =2.5, max=15, late percent = one positive / two valid ×100 =50%.

appointment_summary then returns:
- total_appointments: every row in scope, all statuses;
- mean/median/max: non-null delays only;
- delayed_pct: valid delay values >0 divided by valid delay count;
- cancellation_rate: Cancelled count / all rows ×100;
- no_show_rate: No-Show count / all rows ×100;
- average_consultation_minutes: mean numeric duration for Completed rows.

Audited snapshot: 6,195 total; mean 17.47196; median 17; maximum 112; late 75.2328%; cancellation 13.7692%; no-show 8.2163%; completed duration mean 21.4871. The denominator for cancellation/no-show is all cleaned appointments, while the delay denominator is completed rows with valid times.

If no valid delays, mean/median/max/delayed_pct become None. If appointment set is empty, cancellation/no-show are zero. The Executive display converts a falsey average to 0.0, which can obscure “no data” as zero. Delay uses the same calendar date for both clock strings; no overnight rollover is inferred.

### 10.2 Bed occupancy

Source/function: analytics/bed_occupancy.py, occupancy(admissions,beds,dates=None).

For each department and day:
- occupied = distinct active bed IDs;
- total = distinct inventory bed IDs in that department;
- occupancy percentage = occupied / total ×100, or zero with zero denominator.

A stay is the half-open interval [admission_date, discharge_date): admission date counts, discharge date does not. Open discharge means active throughout evaluated days.

Example: two beds; B1 admitted Jan 1 and discharged Jan 3. Jan 1 occupancy 1/2=50%; Jan 2=50%; Jan 3=0. This exact result is asserted in test_bed_occupancy.py.

When dates are omitted, function spans minimum admission date to maximum discharge date. If every discharge is missing, the end becomes the first admission date only—a limitation. Current snapshot spans Jan 1–May 30, with 900 department-days; average over those rows is 10.6241%, peak 26.6667%.

The Capacity page separately calculates current/selected-date occupancy with the same interval filter. On 2026-05-30, 37 distinct beds are occupied out of 360; 323 are available by subtraction; rate 10.2778%. Historical average and selected-date rate are different measures. Neither uses capacity_status to shrink the denominator; all generated beds say Available.

### 10.3 Doctor utilization

Source/function: analytics/doctor_utilization.py, doctor_utilization(appointments,doctors,start_date=None,end_date=None).

For each doctor, it gets explicit range or min/max appointment date, generates inclusive calendar dates, counts dates where English weekday appears in the pipe-separated roster, multiplies eligible days by daily_capacity, counts completed visits in range, and divides.

**utilization % = completed appointments / (eligible roster weekdays × daily_capacity) ×100.**

Example: Monday–Friday range of five days, daily capacity 10 → 50 slots. Five completions → 10%. The test asserts all three values. This measures appointment slots, not work hours. No holidays, leave, partial shifts, or changing capacity are modeled. Utilization can exceed 100% if visits exceed the estimate. Overview KPI is an unweighted average of doctor percentages, not system-wide total completions divided by total slots. Current average is 6.7872%.

### 10.4 Admissions, discharges, movement, and LOS

Source/function: analytics/admissions.py, admission_trends(admissions).

It parses both date columns. Admissions are counted by admission date; discharges by discharge date. It concatenates event counts by date, fills missing event type with zero, then computes:

**net patient movement per date = admissions − discharges.**

LOS for closed records is whole calendar date difference: discharge date minus admission date. Open records do not enter the LOS average. Example Jan 1 admission and Jan 3 discharge gives 2 days. Current mean closed LOS =4.34757 days; maximum daily admissions 18; maximum daily discharges 19.

### 10.5 Department performance

Source/function: analytics/department_analysis.py, department_performance(appointments,departments,admissions=None,occupancy=None).

It enriches appointment delays, groups by department_id, calculates appointment count, average valid delay, positive-delay percentage, cancellation percentage, and no-show percentage. It left joins names so departments without visit rows remain. Optional admissions adds row count per department; optional occupancy adds mean daily occupancy. The department dashboard uses all four input tables and exports the resulting CSV.

Rates are calculated within a department; averaging department rates later without weighting would not equal an overall rate.

### 10.6 Peak appointment hour and volume charts

app.py takes the first two characters of scheduled_time, groups hour strings and counts all cleaned appointment statuses. This is scheduled visit volume by hour, not actual workload hours. Appointment trend groups all appointment rows by date. Status distribution counts rows. The scheduled-versus-actual scatter uses completed rows with non-null delay.

There is no weighted “daily operational pressure score” in the code. Pressure is represented with separate threshold findings. Do not invent a composite formula in the viva.

---

## 11. Bottleneck detection

Source/function: analytics/bottleneck_detection.py, detect_bottlenecks(...).

### 11.1 Meaning

An operational bottleneck indicator signals a pattern worth reviewing. It does not prove causation or identify why a schedule/bed is constrained. Current department values are aggregate averages over the period, not a consistency rule such as “threshold exceeded on at least N days.”

### 11.2 Actual comparisons and severities

- Department average delay is flagged only when observed > delay_threshold (default 30).
- Department occupancy is flagged only when observed > occupancy_threshold (default 85).
- For those metrics: Critical when observed ≥1.5× threshold; else High when ≥1.2×; else Moderate.
- Doctor utilization is flagged when > utilization_threshold (default 90); Critical at ≥150%, otherwise High.
- Daily admissions are flagged when count > admission_threshold; Critical at ≥1.5×, otherwise High.
- The output contains only flagged rows. Normal is not emitted as a row; absence of finding is the normal case.

Example: delay threshold 30, value 32 → Moderate; 36 → High; 45 → Critical. Occupancy 90 with threshold 85 → Moderate. Admissions threshold 20: 21 is High, 30 Critical. Doctor utilization threshold 90: 91 High, 150 Critical. The numerical test uses delay 40/30 (High) and occupancy 90/85 (Moderate).

Dashboard threshold controls are sidebar number inputs. Defaults on admissions are 20; current maximum daily admissions is 18, so default admissions flags do not appear. Current average department delays/occupancy and doctor utilization also sit below defaults, so default findings may be empty. Lowering a threshold can demonstrate the mechanism, but explain that it is a demonstration setting.

Output includes department, period, metric, observed value, threshold, severity, reason, affected_doctor. It can be downloaded. A selected finding exposes appointment rows (patient_id hidden), a daily admissions finding exposes admission rows (patient_id hidden), and a doctor finding exposes that doctor’s appointments.

All findings require management review and are never medical/clinical recommendations.

---

## 12. PySpark implementation and verified runtime boundary

### 12.1 Spark vocabulary

Apache Spark is an engine for processing data in parallel. PySpark is its Python API. In a cluster, the driver plans/co-ordinates jobs and executors run tasks on worker processes. Here the application chooses local[*], which runs locally using available cores; it is not a multi-node cluster.

A Spark DataFrame is a distributed table with a schema. A transformation builds a new logical dataset (filter, join, withColumn, groupBy); an action requests results or writes output (first, count, write). Spark lazily evaluates many transformations until an action forces execution. Partitions are execution/data units. A shuffle redistributes records for joins/aggregations and can cost time/network. Caching stores computed partitions for reuse; this code does not call cache/persist. Parquet is a columnar, typed file format suited to analytical reads.

Pandas is appropriate for the small local default data; Spark is included to teach a scalable processing model. Local Spark is not evidence that this project performs distributed cluster computation.

### 12.2 Actual source walkthrough

- spark/spark_session.py:create_spark(app_name) imports SparkSession lazily, sets app name, master local[*], Spark SQL timezone UTC, then getOrCreate. It catches exceptions and raises RuntimeError with Java/PySpark guidance.
- spark/spark_transformations.py:clean_and_aggregate(spark,raw_dir) declares schemas using StructType/StructField/StringType for all five CSVs. It reads header files using explicit schemas and calls dropDuplicates.
- Doctors are de-duplicated on doctor_id and filtered for non-null name and numeric capacity. Appointment date uses try_to_timestamp for ISO or MM/DD/YYYY then to_date. Duration casts int; status is trimmed/title-cased.
- Appointment DataFrame drops duplicate appointment IDs, joins department and doctor frames, renames doctor department before join to compare it with appointment department, filters status/date/duration/dept consistency, and builds scheduled_ts/actual_ts with try_to_timestamp. delay_minutes is timestamp seconds difference /60. Completed rows without valid times are removed.
- Admissions are de-duplicated by ID; parse admission/discharge dates; join department and bed; check that admission department matches bed department; require valid admission date and non-reversed dates. This bed/department consistency check exists in Spark but is missing in pandas cleaning, a parity difference.
- A groupBy date/department calculates appointment count, completed mean delay, and late percentage.
- For occupancy, each admission is expanded through dates with sequence and explode. Discharge date is exclusive; open stays are extended through max calculated date. It groups distinct bed IDs by department/date, joins total bed counts, calculates occupancy, cross joins a calendar with inventory departments, and full-joins appointment daily data.
- Doctor capacity builds a date sequence for appointment min/max, cross joins doctors/dates, filters weekday names parsed from available_days, multiplies eligible-day count × daily_capacity, joins completed appointment counts, calculates utilization.
- Appointment summary calculates total, average, approximate median using percentile_approx, max delay, delayed percentage, cancellation/no-show percentage, and average completed consultation duration. Spark median is approximate; pandas median is exact.
- Separate DataFrames count status and scheduled hour.
- Admission trends full-join daily admissions and discharges and calculate net movement; summary computes average closed LOS.
- A Window partitions by doctor_id and orders by appointment_date, then computes doctor_running_completed as a cumulative sum. Same-day row ordering lacks a tiebreaker, so row progression within one date is unspecified.
- spark/spark_pipeline.py:run starts session, calls transformations, writes every output DataFrame in overwrite-mode Parquet to output/table-name, calls count() to return row counts, and stops Spark in finally. If SparkSession creation fails, it fails before entering try/finally.

### 12.3 Transformations and actions in this code

| Operation | Classification | Explanation |
|---|---|---|
| CSV read, withColumn, filter, drop, dropDuplicates, join, groupBy/agg, sequence/explode, crossJoin, fillna, Window expression | DataFrame plan construction / transformations | Describe derived DataFrames. |
| first(), count() | Actions | Materialize rows/count and trigger Spark jobs. |
| write.mode(...).parquet(...) | Action | Evaluates and persists a DataFrame. |
| SparkSession getOrCreate() | Runtime startup side effect | Starts or obtains JVM Spark context. |

The code calls first()/count() while determining date bounds, so jobs execute before Parquet writes; it is not one fully lazy plan.

### 12.4 Runtime verification and differences from pandas

The code targets PySpark >=3.5 because try_to_timestamp was added in Spark 3.5; official reference: https://spark.apache.org/docs/3.5.7/api/python/reference/pyspark.sql/api/pyspark.sql.functions.try_to_timestamp.html.

In the audited environment, PySpark 4.3.0 imports but Java 11 fails when launching Spark: UnsupportedClassVersionError says Spark class version 61 requires Java 17; gateway exits before transformations. No Spark Parquet output exists. The Spark processing function is source-inspected and syntax-parsed, not runtime-verified.

Pandas and Spark implement analogous outputs, but there is no parity test. Differences include approximate Spark median; Spark validates bed’s department relationship while pandas does not; cleaning/date parser behavior can differ; Spark explicitly deduplicates appointment IDs while pandas only removes exact duplicates; edge date horizons/empty datasets may differ. Do not claim exact equal output until you run both under compatible Java and compare common cleaned records.

---

## 13. Streamlit and Plotly dashboard walkthrough

### 13.1 Streamlit fundamentals and app startup

Streamlit turns a Python script into a local browser app. Run app.py with streamlit run, not plain python for interactive use. The script runs top-to-bottom; widget changes cause a rerun with new values. This app does not explicitly use session_state or caching. It rereads the local tables each rerun, acceptable for this sample size.

At startup app.py sets wide layout, shows title/caption, creates the SQLAlchemy engine, defines table(name) through dashboard.data.read_table, then loads departments, doctors, appointments, admissions, beds, and daily metrics. If appointments are empty, it shows a button that generates raw CSVs and runs the pandas ETL. It then calls st.stop for that script run. It assumes core dependencies and raw files are available.

Plotly Express builds figure objects; st.plotly_chart renders them with hover/zoom interaction. st.dataframe displays tables and supports sorting. No chart uses hardcoded demonstration records.

### 13.2 Executive Overview

The route is inline in app.py. Six cards show:
- appointments: count of rows in the current appointment frame;
- average delay: mean valid completed delay, one decimal minute;
- bed occupancy: arithmetic mean of daily_department_metrics occupancy_pct;
- doctor utilization: arithmetic mean of doctor utilization percentages;
- cancellation/no-show: matching status rows divided by total appointments.

Charts:
1. Line: date on x, appointment count on y; all statuses are counted.
2. Bar: department name on x, appointment count on y after joining department labels.
3. Line: date on x, mean department occupancy percent on y.
4. A number shows departments above default delay/occupancy thresholds. This overview check does not include doctor utilization or daily admission thresholds.

A summary text download calls reports.export.operational_summary with an empty bottleneck DataFrame. Therefore its reported number of flags is always zero, a known bug. Avoid claiming this export reflects actual bottleneck findings.

### 13.3 Appointment Analytics

Sidebar filters include date range, department, status, doctor. The date range is inclusive. Filtered pandas rows are used for charts and the appointment CSV download.

- Box plot: department vs delay_minutes, completed valid delays only; quartiles/median/spread.
- Histogram: delay_minutes with 40 bins; negative early arrivals remain visible.
- Histogram: scheduled_time colored by status; counts by scheduled clock/status.
- Pie chart: appointment status row shares.
- Scatter: scheduled time x and actual start y, colored by delay, with department/doctor in hover. Time values are formatted strings; axis type may be categorical.
- Bar chart: count grouped by first two time characters (hour); all statuses.
- Doctor/status histogram: appointment mix by doctor, not delay quality.
- Download: current filtered appointment data with patient_id dropped.

### 13.4 Bed Capacity & Admissions

A report-date input defaults to latest appointment date. Admissions are active when admission date ≤ reporting date and discharge is missing or later than the reporting date. Cards show total inventory, distinct occupied beds, inventory minus occupied, and percentage.

Charts/tables: historical daily occupancy line, department mean occupancy bar, admissions/discharges daily lines, average LOS metric, admission count by department. The caption explains admission-day inclusion and discharge-day release. Current date occupancy is not the historical period mean.

On the audited snapshot for 2026-05-30: 37 distinct active beds / 360 inventory = 10.2778%; 323 available by subtraction.

### 13.5 Department & Doctor Performance

Doctor utilization bar chart uses doctor_name and utilization_pct; its table exposes completed appointments, estimated scheduled slots, and utilization. Department table comes from analytics.department_analysis and includes visit count, average delay, late percentage, cancellation/no-show percentages, admission volume, average occupancy. A CSV download exports the summary.

Utilization is roster slots, not hours. Department mean occupancy is the mean of daily percentage values; it is not necessarily total occupied bed-days / total inventory bed-days.

### 13.6 Bottleneck Analysis

This route starts with all appointments; the appointment-specific date filters are not shown here. It calculates department mean delay, joins average occupancy, computes doctor utilization, and groups admissions by date. Sidebar number inputs configure four thresholds. The function returns only flagged rows; it does not emit Normal.

The table and CSV include department, period, metric, observed value, threshold, severity, reason and affected doctor. The record selector lets a reviewer inspect doctor appointments, admissions on a flagged date, or department appointments. Patient pseudonym is omitted. Department supporting appointments are not narrowed to a flagged calendar day because department values summarize a period.

### 13.7 Data Explorer

Select appointments, doctors, departments, admissions, or bed_capacity. patient_id is dropped. Search performs a case-insensitive substring check over all displayed cell values. Page sizes are 25, 50, 100 and page number is bounded by filtered row count. The table supports sorting. Download exports every search-matching row, not just the currently visible page.

The app’s shared filter preamble also appears on this route and operates on the appointment frame. It does not apply selected appointment filters to a non-appointment table selected in the explorer; generic explorer search is the relevant filter for that table.

### 13.8 Data Quality & Pipeline

Displays latest ten pipeline_runs records, renders data_quality_report.json and provides JSON download. A button runs the pandas pipeline under a spinner, then reruns the app. It does not launch Spark or show a dedicated set of per-table KPI cards; counts/rules appear in the JSON.

### 13.9 Visual design facts

The app uses wide layout, custom CSS for spacing/max width/type, Plotly stretch-width charts and native Plotly interaction. A metric-card CSS class is defined but st.metric is used instead. Light/dark theme toggle is absent. There are no separate dashboard page modules: all view logic is in app.py.

---

## 14. Exports and reporting

Working dashboard downloads:
- filtered appointments CSV with patient_id removed;
- department performance CSV;
- bottleneck CSV;
- searched explorer CSV;
- quality JSON;
- operational summary text (its flag count is currently always zero).

reports/report_generator.py has create_pdf(summary,destination), but it is optional and unintegrated. It imports ReportLab lazily, writes one page with title and only first 115 characters. ReportLab is not in requirements.txt; app.py has no PDF button; no PDF test exists. Describe it as a helper, not a verified user-visible feature.

reports/export.query_table is not used by the dashboard. It allowlists table names and accepts SQL parameters, but interpolates the optional where clause as text; only trusted static SQL should be passed there. Bind values via params.

---

## 15. Tests and what they prove

A unit test verifies one function or rule with controlled inputs. Integration tests combine pieces. pytest discovers test functions; assert compares actual results to known expectations. pytest tmp_path supplies isolated temporary directories. Coverage measures executed lines/branches and does not itself prove correctness. No coverage report is configured.

Ten tests passed in the audited run:

| Test | Input / expected output | What failure suggests |
|---|---|---|
| test_half_open_admission_discharge_convention | One B1 stay Jan 1–Jan 3 and two beds; occupied [1,1,0], pct [50,50,0]. | Boundary or denominator regression. |
| test_mixed_date_parse | ISO, US format, invalid string; two timestamps and NaT. | Parser behavior regression. |
| test_duplicate_and_missing_report | Two identical department rows, two null locations; count 2, duplicate 1, null count 2. | Assessment regression. |
| test_delay_sign_and_summary | +15, -10 and cancellation; mean/median 2.5, late 50%, cancellation 1/3. | Delay sign/denominator regression. |
| test_roster_capacity_utilization | Five weekdays × 10 slots, five visits; capacity 50, utilization 10%. | Roster capacity calculation regression. |
| test_bottleneck_threshold_severity | Delay 40/30, occupancy 90/85; High and Moderate. | Threshold bands regression. |
| test_admission_discharge_and_los | Jan 1 to Jan 3; admission/discharge count and LOS 2. | Event grouping/LOS regression. |
| test_department_performance_expected_metrics | Two completions +10/-10 and cancellation; count 3, mean 0, late 50%, cancellation ≈33.33%. | Department aggregate regression. |
| test_load_replaces_rows_on_rerun | Load same miniature frame twice into sqlite://; one appointment, two run records. | Snapshot replacement/transaction regression. |
| test_generator_reproducibility_and_clean_references | Same seed outputs identical appointment bytes; cleaned appointment doctor/dept and admission bed references valid; status/duration valid. | Determinism or FK cleaning regression. |

Coverage gaps: no Spark test, no full pipeline test against a temporary database, no deliberate FK failure test, no assertion for quality JSON rule totals, no committed Streamlit AppTest, no export/PDF test, no SQL query execution test, no pipeline failure-status test, and no exact pandas/Spark parity test. Streamlit AppTest was separately run during audit; all seven routes rendered without exception before the last drill-down change; affected pages were then rechecked. Those checks are not included in pytest.

---

## 16. Exact setup and execution runbook

Commands should run from the project root, /home/mniaap/Projects/DVEL or the equivalent clone directory. First use pwd to check working directory. The audited environment’s standard Python is 3.14.8; README recommends 3.11–3.13.

### 16.1 Enter the repository and check Python

```bash
cd /home/mniaap/Projects/DVEL
python --version
```

cd changes the shell’s current directory. python --version prints interpreter version. No data files are changed.

### 16.2 Create and activate an isolated environment

```bash
python -m venv .venv
source .venv/bin/activate
```

python -m invokes standard-library venv; .venv is the destination directory. Activation adds its interpreter to PATH in this terminal. Windows PowerShell activation: .venv\Scripts\Activate.ps1. A fresh clone needs this step; current workspace already contains ignored .venv.

### 16.3 Install core or Spark requirements

```bash
python -m pip install -r requirements.txt
```

python -m pip uses pip for the selected interpreter; -r reads package constraints. This core installation command completed in the audited environment (invoked through .venv/bin/python). It supplies pandas, NumPy, SQLAlchemy, Streamlit, Plotly, pytest. It does not install Spark or ReportLab.

Optional Spark installation:

```bash
python -m pip install -r requirements-spark.txt
```

This includes core dependencies and PySpark. It does not install Java. Select Java 17+, set JAVA_HOME, and ensure java is on PATH. Current Java 11 caused an actual class-version failure.

### 16.4 Generate raw data

```bash
python -m scripts.generate_data
```

Run from root. -m executes the module so project imports resolve. Defaults write five named CSVs in data/raw using seed 3159, 6,500 base appointments, 1,400 base admissions. Existing CSVs are overwritten. Expected printed counts: appointments 6501, doctors 24, departments 6, admissions 1401, beds 360.

Custom generation:

```bash
python -m scripts.generate_data --out /tmp/hospital-raw --seed 3159 --appointments 6500 --admissions 1400
```

--out selects output directory, --seed changes random stream, appointment/admission args change base row counts. Fixed defect injection means do not use tiny counts below fixed row indexes; the test uses 60 and 50.

### 16.5 Run ETL

```bash
python -m scripts.run_etl
```

This invokes the pandas orchestrator. It reads five CSVs, checks source, cleans, derives daily metrics, writes processed CSVs + quality JSON, creates/replaces SQLite snapshot, then inserts run record. Current expected rows are 6 departments, 23 doctors, 6,195 appointments, 1,398 admissions, 360 beds, and 900 daily metrics. Outputs live in data/processed, data/reports/data_quality_report.json, data/hospital.db.

Custom paths:

```bash
python -m scripts.run_etl --raw /path/to/raw --processed /path/to/processed --reports /path/to/reports --db sqlite:////absolute/path/hospital.db
```

scripts/run_etl.py parses these options and forwards them. Use four slashes for an absolute SQLite path.

### 16.6 Run Spark

```bash
python -m scripts.run_spark --raw data/raw --output data/synthetic/spark
```

This is the implemented independent Spark command, but it did not complete in this audit. Actual failure: Spark class version 61 is incompatible with Java 11 (maximum 55), then JAVA_GATEWAY_EXITED. With compatible Java 17+, expected behavior is row-count output and one Parquet directory per returned table. Do not claim success until you have rerun it successfully.

### 16.7 Start and stop dashboard

```bash
streamlit run app.py
```

Run from repository root with core dependencies. Streamlit prints a local URL, normally http://localhost:8501, and may open a browser. Copy URL into a browser if not. Stop the foreground process with Ctrl+C.

### 16.8 Navigate and export

- Overview: explain cards and date series.
- Appointment Analytics: set date/department/status/doctor filters; explain +/− delays; download CSV.
- Capacity: choose date; explain current versus historical occupancy; inspect admission/discharge charts and LOS.
- Performance: explain roster slot denominator; show department CSV.
- Bottlenecks: change a threshold to surface a flag; inspect supporting rows; emphasize operational-only.
- Explorer: search, change page size/page, sort, download.
- Quality: inspect JSON/run rows; download JSON; click rerun to refresh pandas snapshot.

### 16.9 Test

```bash
python -m pytest -q
```

Run from root after core dependency install. pytest discovers tests and prints pass/fail summary. Ten tests passed in audit. In a restricted environment with no writable system temp, set TMPDIR to a writable path; a student laptop should use its normal temporary directory.

Syntax-only check:

```bash
python -c "import ast,pathlib; [ast.parse(p.read_text()) for p in pathlib.Path('.').rglob('*.py') if '.venv' not in p.parts]"
```

This verifies parsing, not imports, Spark, SQL constraints, or UI runtime.

### 16.10 Rerun and inspect

Run ETL a second time. Snapshot entity counts should stay stable; pipeline_runs increments by one. Open the JSON report and processed CSVs. Query SQLite with a GUI if installed or Python sqlite3. No DB browser is part of requirements.

---

## 17. Examiner demonstration scripts

### 17.1 Full chronological demo

| Step | Do/open/execute | Show and explain | Examiner learning |
|---|---|---|---|
| 1 | Open repository root | Point out analytics, pipeline, database, spark, tests, docs. | Separation of concerns. |
| 2 | Show README and master guide | Explain supported commands and verification boundaries. | Reproducibility/documentation. |
| 3 | Open five raw CSVs | Show IDs, dates, statuses, relationships; do not read pseudonyms aloud. | Synthetic modeling. |
| 4 | Run python -m scripts.generate_data | Explain seed, output counts, controlled defects. | Deterministic generation. |
| 5 | Open quality JSON | Show null/duplicate/invalid rules; clarify overlapping counts and no quarantine table. | Validation. |
| 6 | Open extract.py and validate.py | Trace read_csv, required headers, errors and rules. | Extraction/assessment. |
| 7 | Open clean.py | Explain normalization, conversion, filters, reference checks. | Cleaning/no invented facts. |
| 8 | Open appointment and occupancy analytics | Work +15/-10 and Jan 1–3 half-open example. | Numerical formula. |
| 9 | Open transform.py | Explain groupby, aggregation, outer merge. | Derived analytics. |
| 10 | Run python -m scripts.run_etl | Show logs, cleaned CSVs, JSON, DB. | Full pandas ETL. |
| 11 | Open models.py and inspect SQLite | Show table counts, PK/FK, unique key. | Relational design. |
| 12 | Open analytical_queries.sql | Explain one delay query and doctor CTE. | SQL understanding. |
| 13 | Open Spark sources | Explain schema, joins, groupBy, window, Parquet; show Java prerequisite honestly. | Spark concepts. |
| 14 | Run Spark only if Java 17 path is preconfigured | Show actual Parquet outputs only if successful; otherwise show observed error. | Environment/runtime honesty. |
| 15 | Run streamlit run app.py | Open printed localhost URL. | Live app. |
| 16 | Navigate Overview | Explain denominators and synthetic caveat. | KPI interpretation. |
| 17 | Appointment page | Change multiple filters; export and show pseudonym omitted. | Interactive filtering/privacy. |
| 18 | Capacity page | Select report date; contrast current 37/360 with historical mean. | Bed reconstruction. |
| 19 | Performance page | Explain available weekdays × capacity and department table. | Utilization assumptions. |
| 20 | Bottleneck page | Change threshold, select finding, inspect source rows. | Transparent flags/drilldown. |
| 21 | Explorer page | Search, paginate, sort, download. | Data inspection. |
| 22 | Quality page | Show run history/report/rerun. | Monitoring. |
| 23 | Run python -m pytest -q | Show 10 passing tests; explain expected-value assertion. | Verification. |
| 24 | Ctrl+C and state limitations | No real patient/clinical claims; Spark Java requirement. | Critical reflection. |

### 17.2 Time plans

**10 minutes:** project architecture 1 min; data generation and defects 1; ETL and DB 2; formulas 1; overview/appointment filter 2; occupancy/bottleneck 2; tests/limitations 1.

**15 minutes:** add SQL explanation, department utilization, data explorer, quality page and one threshold change.

**20 minutes:** perform all steps above. Only run Spark live if Java 17 was verified before the exam; retain a pandas-only fallback.

### 17.3 Unexpected live demonstration

Clarify which file/table/metric is being asked about. Open its function, identify input columns, mask, denominator, output. Trace one synthetic row by ID through raw → clean CSV → DB → UI. State formula and small arithmetic example. If the feature is missing, say so: e.g. there is no composite pressure score; Normal is not output; PDF is not UI-wired. For failure, read the full traceback, classify environment vs code, and avoid editing data live. Never imply real patient use, clinical interpretation, or Spark success without evidence.

---

## 18. Troubleshooting and debugging handbook

| Symptom | Likely cause | Diagnose | Solution / actual behavior |
|---|---|---|---|
| ModuleNotFoundError for pandas, SQLAlchemy, Streamlit | Wrong interpreter or packages missing | Check python --version and python -m pip show pandas | Activate .venv and install requirements.txt. |
| Python too old | Runtime below requirement | python --version | Use Python 3.11+; README recommends 3.11–3.13. |
| CSV missing | Wrong working directory/raw override or generation not run | pwd; list data/raw | Generate data or pass --raw/HOSPITAL_RAW_DIR. Extract raises a named FileNotFoundError. |
| Malformed CSV | Invalid quoting or row structure | Inspect first parser error and source row | Correct source. read_csv uses on_bad_lines=error; it does not silently skip malformed rows. |
| Missing required header | Wrong/missing column name | Compare against REQUIRED in pipeline/validate.py | Restore expected header. Headers are lowercased/stripped, not arbitrarily aliased. |
| Invalid dates disappear | Unsupported representation | Compare raw source and JSON rule findings | Valid ISO and US appointment formats normalize; invalid text is rejected. Extend parser explicitly for new valid formats. |
| Foreign-key failure | Child reference has no parent or cleaner missed relationship | Inspect traceback; run PRAGMA foreign_key_check; compare IDs | Correct source or add validator. Doctor department and admission-to-bed department gaps are known. Transaction should roll back. |
| NOT NULL error | Missing field survived cleaning | Identify failed table/column; compare model constraints | Add conservative validation. Example: department location can survive cleaning but model declares non-null. |
| Duplicate key error | Conflicting repeated ID not removed | Find duplicate business key in raw | Appointment cleaner removes exact duplicates, not conflicting repeated appointment IDs. Reject or deduplicate by key. |
| SQLite locked | Another writer or DB GUI holds lock | Close GUI/other app and inspect processes | Retry after lock clears; SQLite has limited write concurrency. |
| Wrong DB contents | HOSPITAL_DB_URL points elsewhere | Inspect shell env, URL, DB timestamps | Unset or set correct URL; settings are evaluated at import. |
| Missing tables | ETL never ran against selected DB | Inspect table list and logs | Run python -m scripts.run_etl with correct DB URL. |
| Dashboard says no records | Empty DB, wrong URL, or read error | Query DB directly; inspect pipeline_runs | Run ETL/check URL. dashboard.read_table catches errors and returns empty frame, possibly masking causes. |
| Empty chart | Filters remove rows or metric has no valid observations | Reset sidebar controls; inspect filtered table | Delay charts need completed records with valid timestamps. |
| Filter seems ineffective | Filter is route-specific or explorer table is not appointments | Check page route and selected data table | Shared filters change appointment frame, not every entity table. |
| streamlit command missing | Wrong activated environment | which streamlit; python -m pip show streamlit | Activate .venv and install core requirements. |
| Port conflict | Another local server owns 8501 | Read Streamlit startup message | Use streamlit run app.py --server.port 8502. |
| Spark gateway fails | Missing/incompatible Java or JAVA_HOME | java -version; inspect first JVM error | Select Java 17+, set JAVA_HOME and PATH. Here Java 11 produced class version 61 vs max 55. |
| Spark output absent | Startup failed before writes or write error | Check command exit status/log and output tree | Fix Java/runtime; current failed startup produced no Parquet. |
| Invalid count differs from rule totals | Rules overlap or don't cover every exclusion reason | Compare raw total minus cleaned total to detailed findings | Aggregate rejected count is calculated; rule counts are overlapping and not a complete row-level ledger. |
| Rerun appears to add rows | Different DB URL or custom loader bypassed replacement | Compare entity counts and pipeline_runs | Standard load deletes current snapshot; run history intentionally grows. |
| Report says success but database old | Report written before database transaction | Compare report summary and DB run timestamp/counts | Known ordering flaw. A robust revision would publish success only after commit and record failures. |
| PDF import error | ReportLab missing | Inspect exception | Optional helper; ReportLab is not in core requirements and PDF is not exposed in UI. |
| pytest cannot create temp files | TMPDIR not writable | Check permissions and TMPDIR | Set TMPDIR to a writable folder. On normal laptop use system temp. |
| .env settings ignored | No dotenv integration | Check process environment | Export HOSPITAL_* variables; .env.example is documentation only. |
| Schema column error in Spark | CSV header drift or transformation references missing column | Compare explicit StructType and CSV header | Restore expected schema/header; Spark uses explicit schemas. |

Debug systematically: reproduce with one command; read the first error and chained cause; classify input/schema, cleaning, database, UI, package, or JVM; inspect source row and expected model; compare raw, processed, report, and DB counts; fix deterministically; rerun focused and full tests. Do not call a partially successful report proof that DB loading worked.

---

## 19. Implementation boundaries and critical thinking

### 19.1 Verified capability

The seeded generator produced five CSVs. The pandas ETL completed, wrote cleaned CSVs and JSON, populated SQLite, and was safely rerun. Ten numerical/reproducibility/database tests pass. Streamlit pages rendered in AppTest. The database has seven tables and enabled foreign keys. CSV, JSON, and text exports are visible in the app.

### 19.2 Implemented but not runtime-verified

The Spark source contains schemas, joins, metrics, a window, and Parquet writes, but the process failed before transformations because Java 11 cannot load Spark 4.3 class version 61. No Spark Parquet result exists. Spark is therefore source-inspected, not execution-verified. There is no automated Pandas/Spark equality test. PDF code is optional/unintegrated and not tested. SQL examples are not called by app and have no integration test.

### 19.3 Important code gaps

1. There is no separate rejected-row quarantine store; only counts/rule summary.
2. Repeated conflicting appointment IDs are counted by assessment but not removed by business key in pandas cleaning; they can fail SQLite primary key insertion.
3. Pandas does not validate doctor department references, nor that an admission department equals the referenced bed department. Spark does check the latter.
4. Missing department location may survive cleaner but fail database NOT NULL.
5. Missing shift/weekday semantics are not fully validated.
6. Aggregate excluded count is reliable as total minus cleaned; issue categories overlap and do not explain every row, including all appointments to removed DR001.
7. Processed CSV/JSON and success-labelled run object are written before database load. Load failure can create inconsistent files/DB; failure is not recorded in pipeline_runs.
8. run_pipeline mode is metadata only; passing pyspark does not invoke Spark. Spark runs only through scripts/run_spark.py.
9. Overview summary receives an empty bottleneck frame, so its downloaded flag count is always zero.
10. PDF helper is not linked in UI, ReportLab not in requirements, text truncates to 115 characters.
11. Normal is not emitted; only findings. Department severity bands differ from doctor/admission severity.
12. “Consistently high” delay is not a persistence test; current department check is a period average.
13. capacity_status is ignored by bed denominator; generated values happen to all be Available.
14. If every discharge date is missing, pandas historical occupancy defaults to only the earliest admission date.
15. patient_id remains in raw/processed CSV and SQLite, though synthetic and removed from dashboard tables/downloads.
16. database/schema.sql’s composite indexes are not executed by ETL; current DB has ORM-created single-column indexes.
17. Current directory has no .git metadata; .gitignore does not initialize Git.
18. pytest temp source files exist under data/reports/pytest-of-... due TMPDIR choice; they are scratch artifacts and ignored.

### 19.4 Production requirements

Real deployment requires authorized governance and security review, authentication/authorization, encryption controls, protected secrets, audit and retention policy, backups, source contracts, schema migrations, failure monitoring, proper quarantine, concurrent-write strategy, approved metric definitions, real calendars/rosters/bed conflict rules, privacy review, accessibility, and operational support. Do not call this project production-ready.

### 19.5 Defensible answers to hard questions

- Why synthetic? It enables repeatable engineering and tests without real patient exposure; it is not evidence of actual hospital patterns.
- Can a flag prove a bottleneck cause? No. It is a threshold signal; review operational context.
- Will Spark make this dataset faster? No claim. The default small dataset is suited to pandas; Spark demonstrates a scalable programming approach. Local[*] remains one host.
- What if data grows tenfold? Measure memory/processing first; pandas/SQLite may still suffice. If not, test Spark/Parquet, partitioning, DB alternatives, and output parity.
- Biggest quality improvement? Row-level rejection reason/quarantine and fuller cross-reference validation.
- Is utilization actual doctor working time? No; it is completed visits divided by estimated appointment slots.
- Are normal flags present? No, no finding is emitted when metrics are at/below thresholds.
- What did you verify? Pandas ETL, SQLite, tests, and dashboard rendering; Spark startup failed specifically due Java version.

### 19.6 Source-code navigation and import map

Line numbers below refer to the audited source snapshot. Use the file/function name if later edits shift the line number.

| Source location | Entry point / key imports | Code path |
|---|---|---|
| config/settings.py:4-9 | pathlib.Path, os | Defines root, configurable paths/URL, seed. |
| scripts/generate_data.py:7-40 | argparse, NumPy, pandas, settings | generate creates departments → doctors/beds → appointments/admissions → defects → CSV writes. |
| pipeline/extract.py:8-21 | Path, logging, pandas | extract_all reads required sources and returns frames. |
| pipeline/validate.py:11-56 | pandas | assess, parse_dates, validation_issues. |
| pipeline/clean.py:4-50 | pandas, parse_dates | clean_data canonicalizes and filters. |
| analytics/appointments.py:3-23 | pandas | appointment_metrics, appointment_summary. |
| analytics/bed_occupancy.py:3-17 | pandas | occupancy. |
| analytics/doctor_utilization.py:3-14 | pandas | doctor_utilization. |
| analytics/admissions.py:3-10 | pandas | admission_trends. |
| analytics/department_analysis.py:4-22 | pandas, appointment_metrics | department_performance. |
| analytics/bottleneck_detection.py:3-18 | pandas | detect_bottlenecks. |
| pipeline/transform.py:5-14 | pandas, appointments, occupancy | build_daily_metrics. |
| database/models.py:1-24 | SQLAlchemy ORM and SQL types | Base plus seven mapped model classes. Date/Time are imported but unused. |
| database/db.py:4-10 | create_engine, event | make_engine and SQLite FK pragma. sessionmaker is imported but unused. |
| pipeline/load.py:6-19 | SQLAlchemy text, Base, pandas to_sql | load_data transaction. PipelineRun, datetime/timezone, pandas imports include unused names. |
| pipeline/run_pipeline.py:14-29 | logging, uuid, paths, all ETL stages | run_pipeline orchestration. pandas import unused; mode only metadata. |
| app.py:18-120 | Streamlit, Plotly Express, pandas, project modules | Entry point, table reads, route/filters/charts/downloads. SQLAlchemy text is imported but unused. |
| dashboard/data.py:4-12 | pandas | TABLES allowlist and read_table. |
| spark/spark_session.py:1-6 | lazy SparkSession import | create_spark and guidance exception. |
| spark/spark_transformations.py:1-55 | Spark SQL functions, Window, schema types | schemas, cleaning, joins, metrics. IntegerType is imported but unused. |
| spark/spark_pipeline.py:5-11 | Path, Spark modules | run, Parquet output, count actions, finally stop. |
| reports/export.py:4-11 | pandas, SQLAlchemy text | query_table and operational_summary. |
| reports/report_generator.py:3-8 | lazy ReportLab import | create_pdf; imported operational_summary is unused. |
| tests/test_*.py | pandas, project functions, pytest | Ten deterministic expected-value test functions described in section 15. |

### 19.7 Important Python/SQL operations in plain language

- DataFrame.copy creates an independent working frame so cleaning does not change the extracted source frame.
- drop_duplicates removes repeated rows; when subset is supplied it compares only those key columns. The exact-row call and key-based calls have different meanings.
- dropna(subset=...) rejects rows missing fields required for a later join or database constraint; it does not fill those values.
- pd.to_datetime(..., errors='coerce', format='mixed') parses supported date/time representations and yields missing values for failures.
- pd.to_numeric(..., errors='coerce') converts numeric strings and marks invalid strings missing.
- Series.between(1,480) returns a Boolean mask; the cleaner uses it to filter allowed durations.
- Series.isin(set_of_ids) returns True where a source reference exists in an allowed key set.
- groupby(keys).agg(named_column=(source_column,operation)) groups rows and calculates output columns. reset_index converts group keys back to columns.
- merge(left,right,on=keys,how='outer') aligns both frames using keys and retains unmatched rows from either side.
- nunique counts distinct IDs, important so an occupied bed is not double-counted from repeated records.
- sqlalchemy.text creates SQL expression text; named placeholders bind values separately.
- engine.begin opens a transactional connection context; normal exit commits, exception exit rolls back.
- Spark withColumn defines a new column expression; filter keeps rows meeting predicate; groupBy/agg aggregates; Window specifies related rows; write.parquet evaluates/persists.
- Streamlit radio/selectbox/multiselect/date_input/number_input create widgets; on rerun their returned values drive DataFrame masks and route branches.
---

## 20. External viva workbook: 120 project-specific questions

The answers below are short enough to say aloud, but each gives a project example and an expected follow-up. Difficulty labels: B = beginner, I = intermediate, A = advanced, T = tricky.

### 20.1 Project introduction

1. **[B] What is this project?** **Answer:** A local operational analytics app that cleans synthetic appointment, roster, admission, and bed data and presents summaries. **Project example:** app.py reads SQLite-backed rows. **Follow-up:** What are the outputs? Clean CSV, JSON report, SQLite, dashboard.
2. **[B] What course problem does it address?** **Answer:** Separate operational files make capacity and appointment delays difficult to compare. **Example:** appointment rows join doctors/departments. **Follow-up:** Does it make clinical decisions? No.
3. **[I] What is the main user-facing result?** **Answer:** Seven interactive Streamlit routes with KPI cards, charts, data tables, and exports. **Example:** Bed Capacity page. **Follow-up:** What feeds it? SQLite tables.
4. **[T] Is it production-ready?** **Answer:** No; it is a synthetic academic prototype without authentication, production monitoring, or verified Spark runtime. **Example:** Java 11 blocked Spark 4.3. **Follow-up:** What would production need? Governance/security/reliability work.

### 20.2 Problem definition

5. **[B] What is hospital capacity management?** **Answer:** Comparing operational demand with available beds or estimated roster slots. **Example:** bed occupancy percentage. **Follow-up:** Are doctor hours measured? No.
6. **[B] What is an appointment bottleneck?** **Answer:** An operational signal such as delay exceeding a configured threshold. **Example:** detect_bottlenecks. **Follow-up:** Does it prove cause? No.
7. **[I] Why combine datasets?** **Answer:** Joins provide context and denominators unavailable in one source. **Example:** appointments to doctors/departments. **Follow-up:** What connects admissions to bed inventory? bed_id.
8. **[T] Why not use separate spreadsheets?** **Answer:** Manual copies make consistency, formulas, and reruns harder to audit. **Example:** date normalization centralized in clean.py. **Follow-up:** Is a database always required? No; it fits this relational demonstration.

### 20.3 Data engineering fundamentals

9. **[B] Define data engineering.** **Answer:** Building reliable systems to ingest, prepare, store, and deliver data. **Example:** pipeline package. **Follow-up:** What is ETL? Extract, Transform, Load.
10. **[B] What is ingestion?** **Answer:** Bringing source records into a controlled process. **Example:** extract_all reads five CSVs. **Follow-up:** How are malformed rows handled? Error raised.
11. **[I] What makes output reproducible?** **Answer:** Fixed inputs, code, seed, and assumptions. **Example:** generator seed 3159. **Follow-up:** Are run IDs constant? No.
12. **[A] What does idempotent mean here?** **Answer:** Repeating a load refreshes the snapshot without adding duplicate facts; run history grows. **Example:** load_data deletes then inserts. **Follow-up:** What test verifies it? Database rerun test.

### 20.4 Dataset design

13. **[B] Name the source files.** **Answer:** departments, doctors, appointments, admissions, bed_capacity. **Example:** raw directory. **Follow-up:** Which supplies occupancy denominator? bed_capacity.
14. **[I] What is a business key?** **Answer:** A domain identifier for an entity/event. **Example:** appointment_id. **Follow-up:** Is it a DB key? Yes, it is the primary key.
15. **[I] Why read source columns as strings?** **Answer:** To defer type choices until malformed values are handled explicitly. **Example:** dtype string in extract_all. **Follow-up:** What becomes integer? duration and daily capacity.
16. **[T] Are patient identifiers real?** **Answer:** No, P-prefixed synthetic pseudonyms. **Example:** generated from random integer. **Follow-up:** Are they stored? Yes, but hidden from dashboard displays/downloads.

### 20.5 Synthetic data generation

17. **[B] Why use a random seed?** **Answer:** To repeat the same random sequence. **Example:** default_rng(3159). **Follow-up:** What changes if seed changes? Random assignments and values.
18. **[I] How are statuses sampled?** **Answer:** NumPy choice with 78%, 14%, and 8% probabilities. **Example:** Completed/Cancelled/No-show. **Follow-up:** Are these real-world rates? No.
19. **[I] How are stays created?** **Answer:** A bed/date is sampled and an exponential stay length is clipped. **Example:** discharge after 1–18 days or blank beyond range. **Follow-up:** Are bed conflicts prevented? No.
20. **[T] Why inject bad rows?** **Answer:** To exercise reproducible validation paths. **Example:** Waiting status, D99, 29:75:00. **Follow-up:** What happens to bad completed time? Row is rejected.

### 20.6 Data quality

21. **[B] What does validation check?** **Answer:** Required columns, missingness, duplicate IDs, and selected domain/reference/date rules. **Example:** pipeline.validate. **Follow-up:** Missing header? Stop with ValueError.
22. **[I] How are duplicates counted?** **Answer:** Exact row duplicates and repeated business keys are assessed. **Example:** duplicated() and BUSINESS_KEYS. **Follow-up:** Are rule counts exclusive? No.
23. **[I] How is an invalid status handled?** **Answer:** Normalize then compare to allowed values and reject if unmatched. **Example:** Waiting. **Follow-up:** Allowed values? Completed, Cancelled, No-Show.
24. **[A] Does the report explain every rejection?** **Answer:** Not fully; the total is accurate but rule-level attribution is incomplete. **Example:** appointments linked to removed DR001. **Follow-up:** Improvement? Per-row rejection reasons.

### 20.7 Data cleaning

25. **[B] What is normalization?** **Answer:** Standardizing valid representations. **Example:** date to ISO and status title-case. **Follow-up:** Does it impute facts? No.
26. **[I] Why reject negative durations?** **Answer:** They violate the explicit 1–480-minute rule. **Example:** injected -12. **Follow-up:** Is that a clinical threshold? No, it is an operational data bound.
27. **[I] Why retain missing discharge dates?** **Answer:** They represent open stays; absence does not mean discharge occurred. **Example:** occupancy counts them active. **Follow-up:** Do they enter LOS? No.
28. **[T] Where is quarantine data written?** **Answer:** Nowhere; invalid rows are excluded and only counts/rules are reported. **Example:** no quarantine table/file. **Follow-up:** Why call it out? Pipeline message uses “quarantined” imprecisely.

### 20.8 ETL

29. **[B] What does extract_all return?** **Answer:** A dictionary of five named pandas DataFrames. **Example:** raw table names map to frames. **Follow-up:** Missing file behavior? FileNotFoundError.
30. **[I] What is the run_pipeline order?** **Answer:** Extract, assess, clean, transform, write files, then load DB. **Example:** run_pipeline.py. **Follow-up:** Is JSON written after DB commit? No.
31. **[I] How are daily metrics grouped?** **Answer:** By date and department with appointment count/delay/late rate, then occupancy merge. **Example:** build_daily_metrics. **Follow-up:** Does count include cancelled? Yes.
32. **[A] What is a transaction?** **Answer:** An all-or-nothing set of database changes. **Example:** engine.begin in load_data. **Follow-up:** Are CSV writes included? No.

### 20.9 Pandas

33. **[B] What is pandas?** **Answer:** A Python library for labeled tabular data. **Example:** raw CSVs become DataFrames. **Follow-up:** Why use it here? Small local volume.
34. **[I] What does groupby do?** **Answer:** Splits rows into groups before calculation. **Example:** appointments by department/date. **Follow-up:** What does count return? Rows/IDs per group.
35. **[I] What does merge do?** **Answer:** Joins DataFrames through shared key columns. **Example:** daily metrics joined on date and department. **Follow-up:** Why outer join? Preserve rows from either input.
36. **[A] What does errors=coerce do?** **Answer:** Converts unparseable values to missing markers rather than throwing immediately. **Example:** invalid duration becomes NaN. **Follow-up:** Then? Cleaning filters it.

### 20.10 Python programming

37. **[B] What is a function?** **Answer:** Reusable logic with inputs and return value. **Example:** clean_data(raw) returns cleaned frames. **Follow-up:** Why modular? Easier to reuse/test.
38. **[I] Why copy input frames?** **Answer:** To avoid mutating raw source DataFrames during cleaning. **Example:** d = {k:v.copy()...}. **Follow-up:** What is raw preserved as? CSV files.
39. **[I] What is exception chaining?** **Answer:** A clearer error retains the original cause. **Example:** extract wraps parser exception using from exc. **Follow-up:** What context is added? File path.
40. **[T] Are all imports used?** **Answer:** No; audit found unused imports including sessionmaker, some SQL types, and app text. **Follow-up:** Do they change runtime? No, but cleanup is reasonable.

### 20.11 SQLite

41. **[B] What is SQLite?** **Answer:** An embedded relational database stored in a local file. **Example:** data/hospital.db. **Follow-up:** Separate server? No.
42. **[I] Why was SQLite selected?** **Answer:** It is free, local, offline, and supports SQL/constraints without service setup. **Follow-up:** Limitation? Concurrent write scale.
43. **[I] How many tables exist?** **Answer:** Seven, including five entities, daily metrics, and runs. **Follow-up:** Which contains aggregates? daily_department_metrics.
44. **[A] Why run PRAGMA foreign_keys=ON?** **Answer:** SQLite needs FK enforcement enabled per connection. **Example:** SQLAlchemy connect event. **Follow-up:** What prevents orphan doctor IDs? Constraint.

### 20.12 SQL

45. **[B] What does GROUP BY do?** **Answer:** Forms groups before aggregation. **Example:** average delay per department. **Follow-up:** Which function? AVG.
46. **[I] What is a JOIN?** **Answer:** Combines rows on related keys. **Example:** appointment department_id with departments. **Follow-up:** Why keep departments separate? Avoid repeated names.
47. **[I] Why bind SQL parameters?** **Answer:** Values are passed separately from SQL text, improving quoting/safety. **Example:** :start_date. **Follow-up:** Is all dynamic SQL bound? No; where fragments must be trusted.
48. **[A] Why multiply julianday difference by 1,440?** **Answer:** It yields fractional days; there are 1,440 minutes per day. **Example:** SQL delay query. **Follow-up:** 24×60.

### 20.13 Database design

49. **[B] What is a primary key?** **Answer:** A unique identifier for each row. **Example:** appointment_id. **Follow-up:** Can it be null? No.
50. **[I] What is referential integrity?** **Answer:** Child IDs must reference existing parent records. **Example:** appointment doctor_id. **Follow-up:** Where is enforcement enabled? SQLite connection event.
51. **[I] What is normalization?** **Answer:** Separating shared entities to reduce repeated facts. **Example:** department names are stored in departments. **Follow-up:** How display a name? Join.
52. **[T] Are schema.sql composite indexes active?** **Answer:** Not automatically; ETL never executes that file. **Example:** current DB has ORM single-column indexes. **Follow-up:** What creates tables? Base.metadata.create_all.

### 20.14 SQLAlchemy

53. **[B] What is SQLAlchemy?** **Answer:** Python SQL toolkit and ORM. **Example:** Engine and declarative models. **Follow-up:** Does it require a server? No, SQLite is embedded.
54. **[I] What does create_all do?** **Answer:** Creates missing tables/indexes represented by ORM metadata. **Example:** load_data. **Follow-up:** Does it execute schema.sql? No.
55. **[I] Why use DataFrame.to_sql?** **Answer:** Insert tabular pandas data into existing SQL tables efficiently. **Example:** load_data. **Follow-up:** Is it replacing schema? No, append into constrained tables.
56. **[A] Are ORM sessions used?** **Answer:** No; sessionmaker is unused. **Example:** code uses engine connections and pandas to_sql. **Follow-up:** Could sessions be used? Yes, but not current design.

### 20.15 PySpark

57. **[B] What is PySpark?** **Answer:** Python API for Apache Spark. **Example:** spark package. **Follow-up:** Default mode? Pandas.
58. **[I] What is an explicit schema?** **Answer:** Declared columns/types instead of inference. **Example:** StructType in spark_transformations.py. **Follow-up:** Why strings? Parse explicitly.
59. **[I] What does the window function do?** **Answer:** Calculates across related rows without collapsing them. **Example:** cumulative completions by doctor. **Follow-up:** Partition/order? doctor_id / appointment_date.
60. **[A] Does local[*] mean a cluster?** **Answer:** No; it uses local cores on one machine. **Example:** SparkSession builder. **Follow-up:** Academic purpose? Demonstrate scalable API concepts.

### 20.16 Distributed processing

61. **[B] What is distributed processing?** **Answer:** Splitting computation across multiple processes or machines. **Example:** Spark is designed for it. **Follow-up:** Did this run on a cluster? No.
62. **[I] What is a driver?** **Answer:** Coordinates a Spark application and plans jobs. **Example:** local Spark driver. **Follow-up:** Executor? Runs tasks.
63. **[I] What is a shuffle?** **Answer:** Redistribution across partitions for joins or groups. **Example:** groupBy department. **Follow-up:** Why costly? It can move data over network/disk.
64. **[T] Why did Spark fail here?** **Answer:** Spark 4.3 class version 61 needs Java 17; host Java 11 supports only class version 55. **Follow-up:** Fix? Set Java 17 in JAVA_HOME/PATH.

### 20.17 Transformation concepts

65. **[B] What is a transformation?** **Answer:** Converting raw data into cleaned or derived data. **Example:** normalize date then calculate delay. **Follow-up:** ETL stage? Transform.
66. **[I] Why outer-join daily occupancy and appointments?** **Answer:** Keep date/department pairs found on either side. **Example:** build_daily_metrics. **Follow-up:** What happens to null aggregates? Selected columns filled with zero.
67. **[I] Why convert duration types?** **Answer:** Arithmetic/range checks need numeric values. **Example:** to_numeric then integer. **Follow-up:** Invalid text? Coerces missing and is filtered.
68. **[A] Why could Spark and pandas differ?** **Answer:** Approximate Spark median and different cleaning/reference/date rules. **Example:** Spark checks bed department. **Follow-up:** How establish parity? Shared fixtures and comparisons.

### 20.18 Data visualization

69. **[B] Why use charts?** **Answer:** They expose patterns and distributions faster than scanning rows. **Example:** delay histogram. **Follow-up:** Do charts prove cause? No.
70. **[I] Why use a box plot for delay?** **Answer:** Compares medians, spread, quartiles and outliers across departments. **Example:** delay by department. **Follow-up:** Can early starts appear? Yes, negative values.
71. **[I] What does a histogram show?** **Answer:** Counts values in bins. **Example:** 40-bin delay distribution. **Follow-up:** What influences shape? Bin width and data distribution.
72. **[A] What is occupancy denominator?** **Answer:** Distinct bed inventory for that department. **Example:** 60 beds each generated department. **Follow-up:** Does status filter it? No.

### 20.19 Streamlit

73. **[B] What does streamlit run do?** **Answer:** Starts a local web server that reruns the Python script as widgets change. **Example:** app.py. **Follow-up:** Default port? Usually 8501.
74. **[I] How do filters affect charts?** **Answer:** Pandas rows are sliced before chart code. **Example:** selected statuses. **Follow-up:** All pages? Shared appointment filters only on two routes.
75. **[I] Is session state or caching used?** **Answer:** No explicit state/cache decorators. **Example:** tables are reread on rerun. **Follow-up:** Is that acceptable? For this small local data, yes.
76. **[T] Does explorer department filter affect all tables?** **Answer:** No, it alters appointment frame; selected non-appointment table uses its own text search. **Follow-up:** What should you say? Distinguish the filters accurately.

### 20.20 Plotly

77. **[B] What is Plotly?** **Answer:** Interactive charting library. **Example:** plotly.express in app.py. **Follow-up:** Which Streamlit call renders it? plotly_chart.
78. **[I] What does scheduled-vs-actual scatter encode?** **Answer:** Scheduled clock x, actual clock y, delay color, doctor/department hover. **Follow-up:** Which records? Completed valid timestamps.
79. **[I] Are charts demonstration constants?** **Answer:** No, chart frames derive from database records. **Example:** groupby current table. **Follow-up:** Source path? SQLite to pandas.
80. **[A] Why may clock axis be categorical?** **Answer:** Clock values are strings and Plotly type inference controls axis. **Follow-up:** Improve? Convert to datetime/time numeric explicitly.

### 20.21 Analytical formulas

81. **[B] How is delay calculated?** **Answer:** Actual minus scheduled in minutes for completed rows with valid timestamps. **Example:** 09:15−09:00=+15. **Follow-up:** Negative? Early.
82. **[I] What is late percentage denominator?** **Answer:** Valid completed delays only. **Example:** positive delay count / valid delay count. **Follow-up:** Cancelled rows? Excluded.
83. **[I] How is cancellation rate defined?** **Answer:** Cancelled rows divided by all appointments in scope. **Example:** 853/6195≈13.77%. **Follow-up:** No-show? Same denominator.
84. **[A] What does maximum delay mean?** **Answer:** Largest positive value, not largest absolute deviation. **Example:** current 112 min. **Follow-up:** How see earliest? Minimum delay.

### 20.22 Bed occupancy

85. **[B] Give occupancy formula.** **Answer:** Distinct active beds divided by inventory beds times 100. **Example:** 1/2=50%. **Follow-up:** Does discharge date count? No.
86. **[I] Why reconstruct historical occupancy?** **Answer:** A closed stay still tells us past bed use. **Example:** admission/discharge interval. **Follow-up:** How infer past? Compare date to stay boundaries.
87. **[I] State the stay convention.** **Answer:** Admission inclusive, discharge exclusive. **Example:** Jan1–Jan3 occupies Jan1 and Jan2. **Follow-up:** Why? Discharge date is release date.
88. **[T] What if all discharges are null?** **Answer:** Current occupancy function’s inferred range collapses to earliest admission day. **Follow-up:** Improvement? Explicit reporting end date.

### 20.23 Doctor utilization

89. **[B] What is scheduled capacity?** **Answer:** Available weekdays in range multiplied by daily_capacity. **Example:** five days ×10=50 slots. **Follow-up:** Are shift hours calculated? No.
90. **[I] Why might utilization exceed 100%?** **Answer:** Completed records can exceed estimated slots; no cap is applied. **Example:** 55/50=110%. **Follow-up:** Is that necessarily bad data? No.
91. **[I] What roster detail is missing?** **Answer:** Holidays, leave, partial shifts, dynamic capacity and actual hours. **Follow-up:** What data improves it? Daily planned slots and actual working time.
92. **[A] How does overview average utilization?** **Answer:** Unweighted mean of each doctor’s utilization. **Follow-up:** Alternative? Total completions / total slots.

### 20.24 Appointment delays

93. **[B] Which appointments get a delay?** **Answer:** Completed with valid scheduled and actual time. **Example:** analytics.appointments mask. **Follow-up:** Why not canceled? No consultation start.
94. **[I] How is early start represented?** **Answer:** Negative delay. **Example:** test expects -10. **Follow-up:** Late test? Strictly greater than zero.
95. **[I] What happens to malformed actual time?** **Answer:** A Completed row with invalid time is excluded; noncompleted blank time is permitted. **Example:** 29:75:00. **Follow-up:** How reported? Invalid actual time for completed rule.
96. **[T] Does function handle midnight crossing?** **Answer:** It combines each clock with the same date; no rollover inference. **Follow-up:** Improvement? Store full timestamps and define rollover policy.

### 20.25 Bottleneck detection

97. **[B] What thresholds are shown by default?** **Answer:** Delay 30 minutes, occupancy 85%, doctor utilization 90%, daily admissions 20. **Follow-up:** Configurable? Sidebar inputs.
98. **[I] Explain department severity.** **Answer:** Moderate above threshold; High at 1.2×; Critical at 1.5×. **Follow-up:** Same for doctors? No.
99. **[I] Does it detect persistent delay?** **Answer:** Not explicitly; department input is period average. **Follow-up:** How add persistence? Count high days across a window.
100. **[T] Does output contain Normal?** **Answer:** No, only triggered rows. **Follow-up:** What means normal? No threshold finding was emitted.

### 20.26 Testing

101. **[B] Why pytest?** **Answer:** It discovers tests and reports assertions. **Example:** ten tests. **Follow-up:** Command? python -m pytest -q.
102. **[I] Why assert exact numbers?** **Answer:** Numerical tests detect formula errors, unlike merely checking execution. **Example:** occupancy [1,1,0]. **Follow-up:** More? Utilization 10%.
103. **[I] What is tmp_path?** **Answer:** A pytest-provided temporary directory fixture. **Example:** generator creates two isolated outputs. **Follow-up:** Why useful? Avoid modifying raw dataset.
104. **[A] Is testing complete?** **Answer:** No; Spark, exports, SQL execution, load failure and parity are not tested. **Follow-up:** Highest priority? Data-quality coverage and pandas/Spark comparisons.

### 20.27 Git and GitHub

105. **[B] What is Git?** **Answer:** Version control for recording and comparing changes. **Example:** .gitignore is present. **Follow-up:** Is workspace a Git repository? Audit found no .git metadata.
106. **[I] Why ignore the database?** **Answer:** It is generated/reproducible binary output. **Example:** *.db pattern. **Follow-up:** Recreate? Run generator then ETL.
107. **[I] Are raw synthetic CSVs tracked by default?** **Answer:** .gitignore excludes data/raw/*.csv. **Follow-up:** How does clone get them? Generator command.
108. **[T] Does .gitignore create Git?** **Answer:** No; it only filters files in a repository. **Follow-up:** What is needed? git init and commits.

### 20.28 Security and privacy

109. **[B] Is patient information real?** **Answer:** No; all records are synthetic. **Example:** P-prefixed random IDs. **Follow-up:** Could real data be substituted? Technically paths allow it, but controls would be mandatory.
110. **[I] How does dashboard limit exposure?** **Answer:** patient_id is dropped in explorer, appointment download and drill-down. **Follow-up:** Is it removed from DB? No.
111. **[I] Does app need API credentials?** **Answer:** No; local SQLite and synthetic data. **Follow-up:** Does .env.example load automatically? No.
112. **[A] What would real data require?** **Answer:** Authorization, access control, encryption, audit, retention and privacy/security review. **Follow-up:** Is app production-ready? No.

### 20.29 Limitations

113. **[B] What is synthetic-data limitation?** **Answer:** It cannot prove real hospital patterns or correlations. **Example:** sampled visits and bed stays. **Follow-up:** Why use it? Safe repeatable engineering tests.
114. **[I] State doctor utilization’s main assumption.** **Answer:** Fixed daily slots on listed weekdays approximate planned capacity. **Follow-up:** Actual hours? Not measured.
115. **[I] What is a data-quality limitation?** **Answer:** Rule-level counts overlap and do not attribute every rejected row. **Follow-up:** Remedy? Row-level quarantine/reason codes.
116. **[T] Are flags recommendations?** **Answer:** No; they are operational indicators needing management review. **Follow-up:** Clinical use? None.

### 20.30 Future improvements

117. **[B] Name a practical next step.** **Answer:** Write rejected rows with reason codes to a quarantine dataset. **Follow-up:** Why? Auditability and repair.
118. **[I] How improve roster capacity?** **Answer:** Use daily calendar exceptions, leave, and planned slot counts. **Follow-up:** Current assumption? Weekday × fixed capacity.
119. **[A] How prove Spark parity?** **Answer:** Execute both on shared deterministic fixtures and compare metrics with justified tolerances. **Follow-up:** Why tolerance? Spark median is approximate.
120. **[T] What must happen before production?** **Answer:** Add security, governance, robust monitoring, migrations, validated definitions and failure audit. **Follow-up:** Is current project production-ready? No.

---

## 21. Alphabetical technical glossary

- **Action (Spark):** Operation that triggers computation or output, such as count or Parquet write. In this code, write/count materialize DataFrames.
- **Admission:** Synthetic inpatient stay record; has start date and optional discharge date.
- **Aggregation:** Summarization such as count, mean or maximum; grouped by date/department in ETL.
- **ANSI mode:** SQL behavior that can turn invalid casts into errors; Spark try_to_timestamp is used to return null for bad time inputs.
- **Appointment delay:** Actual start minus scheduled start in minutes for completed valid appointments.
- **Available capacity:** For this project, bed inventory minus active distinct beds on a selected date; capacity_status is not used.
- **Bed occupancy:** Active distinct bed count divided by department inventory.
- **Business key:** Domain ID for a row, such as admission_id.
- **Cache:** Stored computed data for reuse; dashboard does not use Streamlit caching.
- **Calendar date range:** Continuous sequence of days; used for roster capacity and occupancy.
- **Canonicalization:** Converting valid values into consistent representation, e.g. ISO dates.
- **Column:** Named field in a DataFrame/table.
- **CSV:** Comma-separated values text file used for synthetic inputs and processed outputs.
- **DataFrame:** Labeled table in pandas or Spark. Pandas uses local in-memory frames; Spark frames are distributed plans.
- **Data ingestion:** Bringing source data into a process; extract_all performs CSV ingestion.
- **Data quality:** Fitness indicators such as nulls, duplicates and valid references.
- **Data dictionary:** Documentation of columns, meanings, types and relationships; this guide’s dataset section is detailed dictionary.
- **Data engineering:** Reliable collection, transformation, storage and delivery of data.
- **Data lineage:** Trace from source record through processing to output; current project has file/module flow but no row-level lineage store.
- **Database:** Structured store; here SQLite file.
- **Database index:** Lookup structure on columns; ORM creates selected indexes.
- **Department:** Organizational dimension keyed by department_id.
- **Distributed computing:** Parallel processing across executors/hosts; Spark supports it, but current builder uses local[*].
- **Driver:** Spark coordinator that plans and submits work.
- **ETL:** Extract, Transform, Load; run_pipeline orchestrates these stages.
- **Executor:** Spark process that executes tasks.
- **Foreign key:** Constraint linking child row to parent key.
- **GroupBy:** Creates groups for aggregation; used for department/day metrics.
- **Histogram:** Binned counts; used for delay and schedule distribution.
- **Idempotence:** Repeating load preserves snapshot rather than multiplying facts.
- **Index:** See database index.
- **JVM:** Java Virtual Machine needed by Spark runtime.
- **Lazy evaluation:** Spark postpones transformations until actions request execution.
- **Length of stay (LOS):** Discharge date minus admission date in calendar days for closed stays.
- **Median:** Middle sorted value; pandas uses exact median, Spark uses approximate percentile_approx.
- **Metric:** Defined numerical measure, such as average delay.
- **Missing value:** Absent/unknown field represented by pandas missing marker after CSV read.
- **Normalization (database):** Separating entities to reduce redundant facts. Do not confuse with normalizing date strings.
- **Null:** Database representation of unknown/absent value.
- **NumPy Generator:** Seedable random source, default_rng, used to create synthetic variability.
- **Operational indicator:** Threshold signal for management review, not a clinical decision.
- **ORM:** Object-relational mapper; SQLAlchemy maps classes to tables.
- **Parquet:** Columnar analytical file format; Spark output target.
- **Partition:** A unit of Spark data/task work.
- **Pandas:** Python table processing library used by default ETL and dashboard.
- **Pipeline:** Repeatable sequence of processing stages.
- **Plotly:** Interactive chart library used through plotly.express.
- **Primary key:** Unique row identity.
- **PySpark:** Python API for Apache Spark.
- **Quarantine:** Separate retention of rejected records; not implemented here.
- **Random seed:** Starting state for deterministic random sequence; 3159.
- **Referential integrity:** Valid parent-child ID relationships.
- **Relational model:** Tables linked through keys.
- **Roster availability:** Pipe-delimited weekday list on doctor row.
- **Severity:** Label assigned to a triggered bottleneck by threshold ratio.
- **Shuffle:** Spark redistribution needed for some joins/aggregations.
- **SparkSession:** Entry point/configuration for Spark SQL and DataFrames.
- **SQL:** Declarative language for relational queries.
- **SQLAlchemy:** Python engine/ORM toolkit used for schema and DB connections.
- **SQLite:** Embedded local relational DB.
- **Streamlit:** Python framework that reruns a script to render a local interactive web app.
- **Synthetic data:** Artificial records generated for development/testing, not observations from a real hospital.
- **Transformation:** DataFrame operation that defines derived data; in Spark often lazy.
- **Transaction:** All-or-nothing set of database changes.
- **Unique constraint:** Prevents duplicate value or key combinations; daily metrics use date+department.
- **Utilization:** Here completed appointments / estimated appointment slots, expressed percent.
- **Validation:** Checking structure/domain/reference rules before accepted output.
- **Window function:** Calculation over related Spark rows without collapsing each row; used for running completed count.
- **Zero fill:** Replacing missing aggregate values with 0; interpretation depends on whether a group existed.


---

## 22. Examination readiness checklist

Mark an item only when you can explain it aloud without reading the answer. A checkbox is a study aid, not a claim that the application implements every textbook feature.

### 22.1 Project understanding

- [ ] I can explain the operational problem and why separate data sources need to be combined.
- [ ] I can state the scope: operational reporting only, synthetic records, and no clinical decision-making.
- [ ] I can trace one appointment from raw CSV through cleaning, SQLite, analytics, filtering, and a chart.
- [ ] I can distinguish verified Pandas execution from the Spark runtime limitation.

### 22.2 Folders and files

- [ ] I can find the generator, ETL stages, database layer, analytics, app, tests, SQL examples, and documentation.
- [ ] I can explain why dashboard page implementations currently live in app.py rather than separate page modules.
- [ ] I know which files are source and which are generated artifacts.
- [ ] I can explain why generated databases, caches, and processed outputs are ignored by Git.

### 22.3 Dataset understanding

- [ ] I can describe every raw CSV and its business key.
- [ ] I can explain department, doctor, appointment, admission, and bed relationships.
- [ ] I know which identifiers are synthetic and which fields are hidden in dashboard exports.
- [ ] I can explain the fixed generator seed and controlled defects.

### 22.4 ETL understanding

- [ ] I can name what extract, assess, clean, transform, and load do in this implementation.
- [ ] I can give examples of detected defects and how they are handled.
- [ ] I understand exclusion versus imputation versus quarantine; this project excludes but does not persist row-level quarantine.
- [ ] I can explain why rerunning the loader refreshes fact tables while adding run-history entries.
- [ ] I know the caveat that the report/files can be written before a database-load failure.

### 22.5 Database understanding

- [ ] I can identify the seven current tables and their roles.
- [ ] I can explain primary keys, foreign keys, constraints, indexes, and transactions.
- [ ] I can explain the SQLAlchemy engine and ORM models at a high level.
- [ ] I can inspect a table and explain how data gets there.

### 22.6 SQL understanding

- [ ] I can explain SELECT, JOIN, WHERE, GROUP BY, and aggregate functions with a project query.
- [ ] I can describe parameter binding and why values should not be concatenated into SQL.
- [ ] I know that schema.sql contains indexes not applied by the ORM-based pipeline.

### 22.7 PySpark understanding

- [ ] I can distinguish Spark transformations from actions and explain lazy evaluation.
- [ ] I can point to CSV reads, schema definitions, cleaning, joins, aggregation, window logic, and Parquet writes.
- [ ] I can honestly state that the local Spark attempt failed before data processing because Java 11 is incompatible with Spark 4.3.
- [ ] I can explain why local Spark does not demonstrate a performance win and why Pandas is the default for this dataset.
- [ ] I can describe how I would compare Spark and Pandas results after installing Java 17+ and successfully running Spark.

### 22.8 Analytics understanding

- [ ] I can calculate delay from actual minus scheduled clock time and interpret negative values.
- [ ] I can explain the half-open occupancy interval [admission date, discharge date).
- [ ] I can distinguish historical occupancy from occupancy on the selected date.
- [ ] I can derive doctor capacity from eligible roster weekdays and daily_capacity.
- [ ] I can explain why utilization is an appointment-slot ratio, not working-hour utilization.
- [ ] I can explain each bottleneck threshold and its severity multiplier.

### 22.9 Dashboard understanding

- [ ] I can navigate all seven Streamlit routes.
- [ ] I can demonstrate filters changing a supported chart/table and identify filters that do not affect the selected non-appointment table.
- [ ] I can explain where chart data is queried and how Plotly encodes dimensions.
- [ ] I can show that patient IDs are omitted from displayed/downloaded appointment tables.
- [ ] I can explain the operational summary export's current zero-bottleneck input caveat.

### 22.10 Testing understanding

- [ ] I can run pytest and explain what each of the ten tests verifies numerically.
- [ ] I can distinguish unit-level metric tests from database/pipeline integration coverage.
- [ ] I know a passing test suite does not prove Spark runtime execution.
- [ ] I can explain at least one failure assertion and what defect it would reveal.

### 22.11 Demonstration readiness

- [ ] I can run the exact commands in section 16 from the repository root.
- [ ] I can show raw defects, quality report, clean data, database tables, and a supporting dashboard record.
- [ ] I can demonstrate the ETL rerun and explain its idempotent snapshot behavior.
- [ ] I have a truthful response ready if Spark cannot start on the examiner's machine.
- [ ] I can adapt the 10-, 15-, and 20-minute plans to the time available.

### 22.12 Viva readiness

- [ ] I can answer the 120 questions in section 20 in my own words.
- [ ] I can answer a “why” and a “what if” follow-up for each major design decision.
- [ ] I can identify limitations without presenting them as implemented features.
- [ ] I can defend formulas with a small hand calculation.

---

## 23. Thirty essential facts to remember

1. The project is an academic **operational analytics prototype**, not a clinical or production hospital system.
2. All generated records are synthetic; the generator uses seed 3159.
3. The five raw entities are departments, doctors, appointments, admissions, and bed inventory.
4. The default pipeline is Pandas-based; Spark is a separate executable path.
5. The main application entry point is app.py.
6. Streamlit reruns the Python script when users interact with widgets.
7. The pipeline’s stages are extract, assess, clean, transform, and load.
8. A DataFrame is a labeled, tabular in-memory structure in Pandas and Spark.
9. Validation detects issues; cleaning decides which records can safely enter clean output.
10. An excluded row is not automatically a quarantined row; this project has no row-level quarantine store.
11. Foreign keys connect child records to parent entities and preserve referential integrity.
12. Appointment delay is actual start clock time minus scheduled clock time, in minutes.
13. Negative appointment delay means early start; positive means late start.
14. Delay metrics use completed appointments with valid timestamps.
15. The occupancy interval is admission-inclusive and discharge-exclusive: [admission, discharge).
16. An open admission with no discharge remains occupied through the selected reporting date.
17. Bed occupancy denominator is inventory bed count; capacity_status is not used to exclude beds.
18. Historical occupancy is date-specific and should not be confused with the selected-date current snapshot.
19. Doctor utilization is completed appointments divided by estimated roster appointment slots.
20. Doctor utilization is not a measure of hours worked or clinical productivity.
21. The current overview takes an unweighted mean of doctor utilization percentages.
22. Bottleneck thresholds are configurable and flags are management review indicators only.
23. Moderate, High, and Critical are assigned by the current threshold ratios described in section 11.
24. SQLite is embedded and stored in a local database file.
25. SQLAlchemy supplies database connectivity and ORM table definitions.
26. A transaction makes a group of database writes commit together or roll back together.
27. Pipeline reruns replace the cleaned snapshot, while pipeline_runs history accumulates.
28. The pipeline may write files/report before a failed DB load; its success reporting is not fully atomic.
29. The normal database loader builds schema from ORM metadata; schema.sql is not the loader’s execution path.
30. The audited Spark 4.3 run could not start because the environment has Java 11; Spark requires Java 17+ here. Report this honestly and never claim a successful Parquet run without one.

### How to use the final facts

Before the examination, cover the right-hand side of the viva answers and try to explain each fact in your own words. If a statement includes a limitation, retain it in your explanation. Accurate boundaries strengthen a technical defense because they show that you can distinguish implemented behavior from design intent.
