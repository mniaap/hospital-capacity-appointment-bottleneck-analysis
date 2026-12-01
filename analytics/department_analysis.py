import pandas as pd
from analytics.appointments import appointment_metrics

def department_performance(appointments, departments, admissions=None, occupancy=None):
    """Assemble operational measures per department from cleaned dataframes."""
    a=appointment_metrics(appointments)
    base=a.groupby('department_id').agg(
        appointment_count=('appointment_id','count'),
        average_delay_minutes=('delay_minutes','mean'),
        delayed_pct=('delay_minutes',lambda s:float((pd.to_numeric(s,errors='coerce').dropna()>0).mean()*100) if pd.to_numeric(s,errors='coerce').notna().any() else 0),
        cancellation_rate=('appointment_status',lambda s:float(s.eq('Cancelled').mean()*100)),
        no_show_rate=('appointment_status',lambda s:float(s.eq('No-Show').mean()*100)),
    ).reset_index()
    result=departments[['department_id','department_name']].merge(base,on='department_id',how='left')
    result[['appointment_count','delayed_pct','cancellation_rate','no_show_rate']]=result[['appointment_count','delayed_pct','cancellation_rate','no_show_rate']].fillna(0)
    if admissions is not None:
        volume=admissions.groupby('department_id').size().rename('admission_volume').reset_index()
        result=result.merge(volume,on='department_id',how='left'); result['admission_volume']=result.admission_volume.fillna(0).astype(int)
    if occupancy is not None:
        occ=occupancy.groupby('department_id').occupancy_pct.mean().rename('occupancy_pct').reset_index()
        result=result.merge(occ,on='department_id',how='left')
    return result
