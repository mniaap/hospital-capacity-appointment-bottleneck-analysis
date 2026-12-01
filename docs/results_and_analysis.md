# Results and analysis

The following measurements were generated from seed 3159 and the SQLite snapshot produced by the local ETL on 2026-11-13. The source spans 2026-01-01 through 2026-05-30 and contains 6,501 appointment rows (including the intentional duplicate), 1,401 admission rows, 24 source doctors, 6 departments, and 360 beds. Cleaning loaded 6,195 appointments, 1,398 admissions, and 23 roster-complete doctors. The quality report counts 8,292 source rows, 7,982 retained rows across all five files, 310 excluded rows, and 2 exact duplicate rows.

For the 6,195 cleaned appointments, the mean completed-visit delay was 17.47 minutes, median 17 minutes, maximum 112 minutes, and 75.23% of timestamp-valid completed visits started late. Cancellation and no-show rates were 13.77% and 8.22% respectively (denominator: cleaned appointments). Mean consultation duration was 21.49 minutes. Mean roster appointment-slot utilization was 6.79%; this is completed visits divided by estimated roster slots, not doctor working hours. Reconstructed occupancy averaged 10.62% and peaked at 26.67% across department-days. Mean length of stay among valid discharged admissions was 4.35 calendar days; peak daily admission count was 18.

These are results of the deterministic synthetic dataset and must not be generalized to a real hospital. Rerunning the fixed seed and pipeline reproduces source values and calculations; timestamps in the pipeline audit record naturally differ.

For the submission, record the observed counts from the generated report and database, include dashboard screenshots, and discuss how injected defects were handled. Cite the seed and date range so an examiner can reproduce the values. Separate synthetic-data observations from any claims about real hospital operations.
