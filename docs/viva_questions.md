# Viva preparation: questions and answers

1. **What is Data Engineering?** Designing systems that reliably collect, validate, transform, store, and deliver data for use.
2. **What is ETL?** Extracting source data, transforming it into a consistent useful form, and loading it into a destination.
3. **What is data ingestion?** Bringing data from source files or systems into a processing workflow.
4. **What is data cleaning?** Correcting formats and handling invalid, duplicated, or missing values under stated rules.
5. **What is data validation?** Checking that data meets structural, domain, and relationship rules.
6. **What is Pandas?** A Python library for tabular data processing with labeled Series and DataFrames.
7. **What is PySpark?** The Python API for Apache Spark distributed data processing.
8. **Why include Spark here?** To demonstrate scalable DataFrame operations and a distributed path; this small dataset does not need Spark.
9. **What is a Spark DataFrame?** A distributed table with named columns and a schema.
10. **What is distributed processing?** Dividing computation and data across multiple executors or machines.
11. **What are transformations and actions in Spark?** Transformations define a new dataset; actions execute the plan and return or write results.
12. **What is lazy evaluation?** Spark delays transformations until an action requires execution.
13. **What is SQL?** A declarative language for querying and managing relational data.
14. **What is SQLite?** An embedded relational database stored locally without a separate server process.
15. **What is a primary key?** A column or set of columns uniquely identifying a row.
16. **What is a foreign key?** A constraint requiring a reference to an existing key in a related table.
17. **What is normalization?** Structuring related data into tables to reduce duplication and update anomalies.
18. **What is a JOIN?** A query operation that combines rows based on related columns.
19. **What is aggregation?** Summarizing groups of rows with operations such as count or average.
20. **How is appointment delay calculated?** Actual start timestamp minus scheduled timestamp, expressed in minutes.
21. **How is bed occupancy calculated?** Distinct active beds divided by inventory beds, times 100.
22. **What stay-date convention is used?** Admission day counts; discharge day does not, implementing a half-open interval.
23. **How is doctor utilization calculated?** Completed appointment count divided by daily roster capacity times roster-available weekdays.
24. **Does utilization represent actual work hours?** No; the data does not contain reliable working-hour records.
25. **How are bottlenecks flagged?** Transparent configured delay, occupancy, or utilization thresholds produce severity and a reason.
26. **What are missing values?** Unknown or absent values represented as null/NaN/empty, not as an invented operational fact.
27. **What is referential integrity?** Ensuring referenced IDs exist in the corresponding parent table.
28. **What is reproducibility?** The ability to recreate results from the same inputs, code, configuration, and seed.
29. **What are limitations of synthetic data?** It cannot represent all real-world patterns, establish clinical conclusions, or guarantee realistic correlations.
30. **Where is the random seed set?** `config/settings.py` defines seed 3159 and the generator uses NumPy's `default_rng`.
31. **How are source defects reported?** `pipeline.validate.assess` records totals, duplicate counts, and missing values by column before cleaning.
32. **How are invalid appointment rows handled?** They are excluded when status, duration, date, IDs, or doctor-department consistency is invalid; report counts show exclusions.
33. **Why retain missing actual start times for cancellations?** They are expected for non-completed appointments and are not used for delay metrics.
34. **How does the pipeline avoid duplicate database rows on rerun?** It transactionally deletes and reloads snapshot tables, while preserving a separate run history.
35. **What is the purpose of `daily_department_metrics`?** It stores a unique daily/department aggregate for efficient dashboard inspection.
36. **How are CSV dates parsed?** Pandas uses mixed-format tolerant parsing; unparseable dates become invalid and are rejected where required.
37. **What Spark operations are demonstrated?** Explicit schemas, CSV loading, deduplication, casts, null/date handling, joins, groupBy, and a window running total.
38. **What does the Spark window calculate?** A per-doctor running count of completed appointments ordered by appointment date.
39. **How can Spark output be inspected?** The independent script writes each result DataFrame to a Parquet table directory.
40. **How do dashboard filters work?** Streamlit filters the actual database-backed pandas records before metrics and charts are drawn.
41. **How is patient privacy addressed?** All records are synthetic; data explorer and appointment downloads omit patient pseudonyms.
42. **Why use SQLAlchemy?** It provides engine management and declarative schema definitions with primary and foreign key constraints.
43. **Why enable SQLite foreign keys explicitly?** SQLite connection defaults may not enforce them unless `PRAGMA foreign_keys=ON` is set.
44. **What is an idempotent pipeline?** Repeating a run yields the same current data snapshot without duplicate facts.
45. **What is the role of `pipeline_runs`?** It records execution time, mode, status, and record counts for monitoring.
46. **How is cancellation rate defined?** Cancelled appointments divided by all appointment records in the selected scope, times 100.
47. **How is average length of stay defined?** Mean whole calendar days from admission date to discharge date for valid discharged stays.
48. **Why can utilization exceed 100%?** The observed completed visits can exceed the roster capacity estimate for the selected period.
49. **Can a positive operational flag diagnose a hospital problem?** No. It is an indicator for management review and has no clinical interpretation.
50. **What would be needed for production use?** Governed authorized data access, security, stronger monitoring, operational calendars, validated definitions, and privacy/legal review.
