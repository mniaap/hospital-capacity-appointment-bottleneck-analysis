# Data dictionary

| Source/table | Key fields | Meaning |
|---|---|---|
| departments | department_id | Fictional department name and location |
| doctors | doctor_id, department_id | Fictional roster, available weekdays, shift labels, daily appointment capacity |
| appointments | appointment_id, doctor_id, department_id, appointment_date | Synthetic visit schedule, status/type, times, duration; pseudonym is internal only |
| admissions | admission_id, bed_id, department_id | Synthetic admission/discharge dates and admission type |
| bed_capacity | bed_id, department_id | Inventory bed type and capacity status |
| daily_department_metrics | date, department_id | Appointment count, delay average, delayed percent, reconstructed occupied/total beds and occupancy percent |
| pipeline_runs | run_id | Timestamp, status, mode, record counts, message |

Raw appointment statuses use Completed, Cancelled, No-show; normalized No-Show is stored. Dates are ISO `YYYY-MM-DD` and times use `HH:MM:SS` after cleaning. `data_quality_report.json` captures source-level totals, duplicates, nulls, and cleaned counts.
