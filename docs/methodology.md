# Methodology

1. Generate synthetic sources with NumPy Generator seed 3159.
2. Read required CSVs with source columns preserved as strings.
3. Count nulls and exact duplicates before cleaning.
4. Normalize dates/times and status labels; coerce numeric durations.
5. Exclude invalid business keys, statuses, durations, timestamps, foreign keys, doctor/department mismatches, incomplete doctor roster records, and invalid admission ranges. Log source totals and post-clean counts.
6. Calculate appointment delays, grouped department daily summaries, and half-open bed stays.
7. Load a transactionally replaced data snapshot and append a pipeline-run audit row.
8. Query the SQLite database in Streamlit; filters operate on loaded records.

For interpretation, a positive delay means a later start; negative means an early start. A discharge date is the first unoccupied day. Roster utilization is appointment-slot usage rather than time worked. Thresholds are visible user inputs.
