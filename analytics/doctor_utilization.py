import pandas as pd

def doctor_utilization(appointments, doctors, start_date=None, end_date=None):
    a=appointments.copy(); a['appointment_date']=pd.to_datetime(a.appointment_date,errors='coerce')
    if start_date is None: start_date=a.appointment_date.min()
    if end_date is None: end_date=a.appointment_date.max()
    days=pd.date_range(start_date,end_date,freq='D') if pd.notna(start_date) and pd.notna(end_date) else []
    rows=[]
    for _,d in doctors.iterrows():
        eligible=sum(day.day_name() in str(d.available_days).split('|') for day in days)
        cap=eligible*int(d.daily_capacity)
        done=int(((a.doctor_id==d.doctor_id)&a.appointment_status.eq('Completed')&a.appointment_date.between(start_date,end_date)).sum())
        rows.append({'doctor_id':d.doctor_id,'doctor_name':d.doctor_name,'department_id':d.department_id,'completed_appointments':done,'scheduled_capacity':cap,'utilization_pct':done/cap*100 if cap else 0})
    return pd.DataFrame(rows)
