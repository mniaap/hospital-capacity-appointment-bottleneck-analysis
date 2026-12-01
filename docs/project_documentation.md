# Project Documentation

## Abstract
This project integrates synthetic outpatient appointments, doctor rosters, department reference data, admissions, and bed inventory into a repeatable local data pipeline. Data-quality issues are measured and excluded or normalized by documented rules. Clean records are stored in a relational SQLite database and summarized in an interactive Streamlit dashboard. The analysis focuses on delay, roster slot utilization, occupancy, and patient flow as operational signals. No real patient data or clinical decision logic is used.

## Introduction and problem statement
Operational records in separate files make it difficult to compare scheduling pressure with staffed appointment capacity and bed inventory. This mini-project demonstrates how an engineer can ingest, validate, transform, store, query, and visualize operational data. Its objective is an auditable local system suitable for an academic demonstration, not a production hospital information system.

## Objectives
Generate reproducible synthetic sources; measure and handle defects; model related entities in SQLite; calculate reusable operational metrics; provide pandas and Spark processing paths; expose results through interactive charts and record inspection; and document assumptions with tests.

## Existing and proposed systems
A spreadsheet-only workflow can leave inconsistent dates, duplicated rows, and unmatched IDs unnoticed. The proposed workflow assigns these responsibilities to explicit ETL stages, a constrained relational schema, reusable analytical functions, and a database-backed dashboard. It remains local and requires no credentials or paid services.

## Architecture and technologies
Python coordinates the application. Pandas and NumPy generate and process the small local dataset. SQLAlchemy maps and loads SQLite tables with keys and indexes. Streamlit provides navigation and filters; Plotly renders interactive charts. PySpark offers a separate DataFrame path and Parquet outputs to teach scalable processing patterns. Pytest checks expected numerical results. Each technology was chosen because it is locally runnable and demonstrates a distinct project concern without requiring cloud infrastructure.

## Dataset and generation method
The fixed seed (3159) creates 6,500 appointments across 150 days, 24 fictional doctors, 6 departments, 1,400 admissions, and 360 inventory beds. Patient identifiers are synthetic pseudonyms and excluded from dashboard inspection/download. The generator injects a small, deterministic selection of defects: null doctor name and duration, duplicate appointment/admission rows, mixed appointment date representation, invalid status, unknown department IDs, malformed time, negative duration, and invalid admission date. These defects are intentional and are never described as real observations.

## Quality assessment and cleaning methodology
`pipeline.validate.assess` records source totals, exact duplicates, and null counts per source column. `pipeline.clean.clean_data` removes exact duplicates, keeps first rows for duplicate dimension/business keys, parses dates and times, normalizes title casing, and coerces durations. Appointment rows are retained only when business key, date, status, duration, doctor, department, and doctor-department mapping are valid. Admissions require a parseable admission date, valid department and bed, and non-reversed stay dates. Invalid rows are excluded and counted in the report; missing actual starts remain permissible for non-completed records. No operational date, start, stay, or reference fact is fabricated.

## ETL and database design
Extract reads the five required CSVs and raises an actionable file/parse error. Assessment records source quality. Cleaning applies the rules above. Transformation creates appointment-derived daily department metrics and reconstructed occupancy. Load replaces the data snapshot in a transaction, then records the run, making reruns safe. Tables are `departments`, `doctors`, `appointments`, `admissions`, `bed_capacity`, `daily_department_metrics`, and `pipeline_runs`. IDs are primary keys; related department, doctor, and bed IDs are foreign keys. Date/status/department fields are indexed where commonly queried. The detailed relationship and data dictionary are in sibling documents.

## PySpark implementation
The Spark path defines CSV schemas, reads DataFrames, drops duplicates, parses dates, casts durations, filters invalid status/duration/FKs, joins dimensions, computes completed appointment delay, groups daily/department metrics, and calculates a per-doctor running total with a window. Outputs are overwritten to Parquet. Its purpose is to demonstrate distributed-processing techniques and provide an independently runnable path. Pandas and Spark versions should be compared on common valid records; their slightly different CSV/date parsing behavior is a known parity risk.

## Analytical definitions
- Delay (minutes): actual start minus scheduled start on the same appointment date. Completed records with both timestamps only. Positive is late; negative is early.
- Bed occupancy: distinct active bed IDs divided by inventory bed count, times 100. Active on admission date and inactive on discharge date (half-open interval). Open stays remain active.
- Doctor utilization: completed appointment count divided by `daily_capacity × roster-available weekdays in selected date span`, times 100. This represents slot utilization, not hours worked.
- Admission/discharge trend: counts by valid event date; net movement is admissions minus discharges. Length of stay is discharge minus admission in whole calendar days for valid closed stays.
- Cancellation and no-show rates: corresponding status count divided by appointment records in scope.
- Bottlenecks: observed average department delay or occupancy exceeding user-set threshold; doctor utilization flags also supported by the reusable function. Severity increases at 1.2× and 1.5× threshold. Flags are operational prompts for management review, not clinical findings.

## Dashboard modules
The Streamlit app provides Executive Overview, Appointment Analytics, Bed Capacity & Admissions, Department & Doctor Performance, Bottleneck Analysis, Data Explorer, and Data Quality & Pipeline. Date/department/status/doctor filters affect appointment views. Data Explorer omits patient pseudonyms. CSV outputs are generated from cleaned database records. Quality JSON can be downloaded and the pandas ETL rerun from the monitoring page.

## Results and analysis
Results are intentionally not prewritten as fixed numerical claims. Generate `data/reports/data_quality_report.json`, run `python -m scripts/run_etl`, and use the dashboard to inspect the actual deterministic dataset. The generator seed makes each run reproducible. `docs/results_and_analysis.md` explains how to capture the measured outcome after execution.

## Limitations and future enhancements
The source is synthetic, the availability calendar uses fixed weekday strings, daily capacity is not time-varying, beds are treated as one active stay per bed, and there is no authentication or production access control. Future work could add schema versioning, stronger record-level quarantine exports, calendar exceptions, configurable historical periods, a PDF export dependency, and independent pandas/Spark parity checks. Real-world deployment would require authorized governance and security review.

## Conclusion
The project demonstrates reproducible ingestion, quality measurement, conservative cleaning, relational loading, analytical computation, a distributed-processing example, and an interactive operational dashboard. Formulas and limitations are explicit so results can be reviewed and reproduced.

## References
Python documentation; pandas documentation; NumPy documentation; Apache Spark SQL/DataFrame documentation; SQLAlchemy 2.0 documentation; SQLite documentation; Streamlit documentation; Plotly Python documentation; pytest documentation. See each project’s official documentation for API details.
