"""Database-backed dashboard data access with an allowlisted table surface."""
import pandas as pd

TABLES={'departments','doctors','appointments','admissions','bed_capacity','daily_department_metrics','pipeline_runs'}

def read_table(engine, name):
    if name not in TABLES:
        raise ValueError(f'Unsupported dashboard table: {name}')
    try:
        return pd.read_sql_query(f'SELECT * FROM {name}',engine)
    except Exception:
        return pd.DataFrame()
