import pandas as pd
from sqlalchemy import text

def query_table(engine, table, where='', params=None):
    allowed={'appointments','doctors','departments','admissions','bed_capacity','daily_department_metrics','pipeline_runs'}
    if table not in allowed: raise ValueError('Unsupported table')
    return pd.read_sql_query(text(f'SELECT * FROM {table} {where}'),engine,params=params or {})

def operational_summary(appointments, departments, bottlenecks):
    n=len(appointments); mean=appointments.get('delay_minutes',pd.Series(dtype=float)).mean()
    return f"Operational summary: {n:,} appointments analyzed; mean completed appointment delay {mean:.1f} minutes; {len(departments)} departments in scope; {len(bottlenecks)} operational indicators flagged. Indicators support management review and are not clinical assessments."
