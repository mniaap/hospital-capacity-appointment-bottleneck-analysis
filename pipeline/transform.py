import pandas as pd
from analytics.appointments import appointment_metrics
from analytics.bed_occupancy import occupancy

def build_daily_metrics(data):
    a=appointment_metrics(data['appointments'])
    a['appointment_date']=pd.to_datetime(a.appointment_date).dt.strftime('%Y-%m-%d')
    grouped=a.groupby(['appointment_date','department_id']).agg(appointment_count=('appointment_id','count'),average_delay_minutes=('delay_minutes','mean'),delayed_pct=('delay_minutes',lambda s:float((pd.to_numeric(s,errors='coerce').dropna()>0).mean()*100) if pd.to_numeric(s,errors='coerce').notna().any() else 0)).reset_index().rename(columns={'appointment_date':'date'})
    occ=occupancy(data['admissions'],data['bed_capacity'])
    if len(occ):
        occ['date']=pd.to_datetime(occ.date).dt.strftime('%Y-%m-%d')
        grouped=grouped.merge(occ[['date','department_id','occupied_beds','total_beds','occupancy_pct']],on=['date','department_id'],how='outer')
    for c in ['appointment_count','occupied_beds','total_beds','occupancy_pct','delayed_pct']: grouped[c]=grouped[c].fillna(0)
    return grouped
