from sqlalchemy import text
from database.models import Base, PipelineRun
from datetime import datetime, timezone
import pandas as pd

def load_data(engine, data, daily, run):
    Base.metadata.create_all(engine)
    # Atomic replacement makes each rerun idempotent and leaves no duplicate snapshots.
    with engine.begin() as conn:
        for table in ['daily_department_metrics','appointments','admissions','doctors','bed_capacity','departments']:
            conn.execute(text(f'DELETE FROM {table}'))
        for name in ['departments','doctors','bed_capacity','appointments','admissions']:
            frame=data[name].copy()
            if name in ('appointments','admissions'):
                for col in (['appointment_date'] if name=='appointments' else ['admission_date','discharge_date']):
                    frame[col]=frame[col].where(frame[col].notna(),None)
            frame.to_sql(name,conn,if_exists='append',index=False)
        daily.to_sql('daily_department_metrics',conn,if_exists='append',index=False)
        conn.execute(text('INSERT INTO pipeline_runs(run_id,started_at,finished_at,status,processing_mode,source_records,valid_records,invalid_records,duplicate_records,message) VALUES (:run_id,:started_at,:finished_at,:status,:processing_mode,:source_records,:valid_records,:invalid_records,:duplicate_records,:message)'),run)
