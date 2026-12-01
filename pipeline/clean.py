import pandas as pd
from pipeline.validate import parse_dates

def clean_data(raw):
    d = {k:v.copy() for k,v in raw.items()}
    for k,df in d.items():
        df.columns = [c.strip().lower() for c in df.columns]
        d[k] = df.drop_duplicates()
    # Dimensions: retain first business-key occurrence; referential integrity enforced downstream.
    d['departments'] = d['departments'].drop_duplicates('department_id').dropna(subset=['department_id','department_name'])
    d['doctors'] = d['doctors'].drop_duplicates('doctor_id')
    d['doctors'] = d['doctors'].dropna(subset=['doctor_id','doctor_name','department_id','available_days','daily_capacity'])
    d['doctors']['daily_capacity']=pd.to_numeric(d['doctors']['daily_capacity'],errors='coerce')
    d['doctors']=d['doctors'][d['doctors']['daily_capacity'].between(1,1000)].copy()
    d['doctors']['daily_capacity']=d['doctors']['daily_capacity'].astype(int)
    d['bed_capacity']=d['bed_capacity'].drop_duplicates('bed_id').dropna(subset=['bed_id','department_id','bed_type','capacity_status'])
    d['bed_capacity']=d['bed_capacity'][d['bed_capacity'].department_id.isin(set(d['departments'].department_id))].copy()
    for col in ['appointment_date']:
        d['appointments'][col] = parse_dates(d['appointments'][col]).dt.strftime('%Y-%m-%d')
    for col in ['admission_date','discharge_date']:
        d['admissions'][col] = parse_dates(d['admissions'][col]).dt.strftime('%Y-%m-%d')
    a=d['appointments']
    a['appointment_status']=a['appointment_status'].str.strip().str.title()
    a['appointment_type']=a['appointment_type'].str.strip().str.title()
    a['scheduled_time']=pd.to_datetime(a['scheduled_time'],errors='coerce',format='mixed').dt.strftime('%H:%M:%S')
    a['actual_start_time']=pd.to_datetime(a['actual_start_time'],errors='coerce',format='mixed').dt.strftime('%H:%M:%S')
    a['consultation_duration_minutes']=pd.to_numeric(a['consultation_duration_minutes'],errors='coerce')
    valid_status={'Completed','Cancelled','No-Show'}
    valid_dept=set(d['departments'].department_id.dropna())
    valid_doc=set(d['doctors'].doctor_id.dropna())
    valid_times=a.scheduled_time.notna() & (~a.appointment_status.eq('Completed') | a.actual_start_time.notna())
    mask=(a.appointment_id.notna() & a.patient_id.notna() & a.appointment_type.notna() & a.appointment_date.notna() & a.scheduled_time.notna() &
          valid_times & a.appointment_status.isin(valid_status) & a.department_id.isin(valid_dept) & a.doctor_id.isin(valid_doc) &
          a.consultation_duration_minutes.between(1,480))
    d['appointments']=a.loc[mask].copy()
    d['appointments']['consultation_duration_minutes']=d['appointments']['consultation_duration_minutes'].astype(int)
    adm=d['admissions']
    adm['admission_date']=parse_dates(adm.admission_date).dt.strftime('%Y-%m-%d')
    adm['discharge_date']=parse_dates(adm.discharge_date).dt.strftime('%Y-%m-%d')
    valid_adm=(adm.admission_id.notna() & adm.patient_id.notna() & adm.admission_type.notna() & adm.admission_date.notna() & adm.department_id.isin(valid_dept) &
               adm.bed_id.isin(set(d['bed_capacity'].bed_id)) &
               (adm.discharge_date.isna() | (adm.discharge_date >= adm.admission_date)))
    d['admissions']=adm.loc[valid_adm].copy()
    d['admissions']=d['admissions'].drop_duplicates('admission_id',keep='first')
    valid_beds=set(d['bed_capacity'].bed_id)
    d['admissions']=d['admissions'][d['admissions'].bed_id.isin(valid_beds)]
    # Doctor/dept mismatch is excluded rather than rewriting source facts.
    docdept=d['doctors'].set_index('doctor_id').department_id.to_dict()
    d['appointments']=d['appointments'][d['appointments'].apply(lambda r: docdept.get(r.doctor_id)==r.department_id,axis=1)]
    return d
