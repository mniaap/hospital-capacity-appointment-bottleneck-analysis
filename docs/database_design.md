# Database design

`departments(department_id PK)` is the parent of `doctors`, `appointments`, `admissions`, `bed_capacity`, and `daily_department_metrics`. `doctors(doctor_id PK, department_id FK)` is referenced by appointments. `bed_capacity(bed_id PK, department_id FK)` is referenced by admissions. `pipeline_runs(run_id PK)` stores execution audit metadata. `daily_department_metrics` has an auto-increment PK plus unique `(date, department_id)` and carries appointment and occupancy aggregates.

The schema uses normalized reference tables to avoid repeating department and doctor attributes. SQLite foreign key enforcement is enabled by the SQLAlchemy connection hook. Operational date/status, foreign-key, and admission interval columns receive indexes through models or schema setup. The ETL replaces snapshot tables inside one transaction to make reruns deterministic; run history is retained.
