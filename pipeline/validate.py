import pandas as pd

REQUIRED = {
 'departments':['department_id','department_name','location'],
 'doctors':['doctor_id','doctor_name','department_id','available_days','shift_start','shift_end','daily_capacity'],
 'appointments':['appointment_id','patient_id','doctor_id','department_id','appointment_date','scheduled_time','actual_start_time','appointment_status','appointment_type','consultation_duration_minutes'],
 'admissions':['admission_id','patient_id','department_id','admission_date','discharge_date','admission_type','bed_id'],
 'bed_capacity':['bed_id','department_id','bed_type','capacity_status']}
BUSINESS_KEYS={'departments':'department_id','doctors':'doctor_id','appointments':'appointment_id','admissions':'admission_id','bed_capacity':'bed_id'}

def assess(data):
    report = {'tables':{}, 'validation_errors':[], 'rejected_records':{}}
    for name, df in data.items():
        missing_cols = sorted(set(REQUIRED[name])-set(df.columns))
        if missing_cols: raise ValueError(f'{name}: missing required columns {missing_cols}')
        key=BUSINESS_KEYS[name]
        dup = int(max(df.duplicated().sum(),df.duplicated(key).sum()))
        report['tables'][name] = {'total_records':int(len(df)), 'duplicate_records':dup,
            'missing_values_by_column':{k:int(v) for k,v in df.isna().sum().items() if v},
            'valid_records':None,'invalid_records':None}
    return report

def parse_dates(series):
    # Mixed-format tolerant parsing, explicitly coercing unparseable input to NaT.
    return pd.to_datetime(series, errors='coerce', format='mixed')

def validation_issues(data):
    """Return rule-level counts; counts may overlap because a row can violate multiple rules."""
    issues=[]
    def add(table, rule, count):
        value=int(count.sum()) if hasattr(count,'sum') else int(count)
        if value:
            issues.append({'table':table,'rule':rule,'records_affected':value})
    for name,df in data.items():
        add(name,'exact_duplicate_rows',df.duplicated().sum())
        add(name,'duplicate_business_keys',df.duplicated(BUSINESS_KEYS[name]).sum())
        for col,count in df.isna().sum().items(): add(name,f'missing:{col}',count)
    a=data['appointments']; d=data['doctors']; deps=data['departments']; beds=data['bed_capacity']; adm=data['admissions']
    add('appointments','invalid_appointment_status',~a.appointment_status.str.strip().str.title().isin({'Completed','Cancelled','No-Show'}))
    add('appointments','invalid_appointment_date',parse_dates(a.appointment_date).isna().sum())
    add('appointments','invalid_scheduled_time',pd.to_datetime(a.scheduled_time,errors='coerce',format='mixed').isna().sum())
    complete=a.appointment_status.str.strip().str.title().eq('Completed')
    add('appointments','invalid_actual_time_for_completed',complete & pd.to_datetime(a.actual_start_time,errors='coerce',format='mixed').isna())
    duration=pd.to_numeric(a.consultation_duration_minutes,errors='coerce')
    add('appointments','impossible_or_missing_duration',~duration.between(1,480))
    add('appointments','unknown_department_id',~a.department_id.isin(set(deps.department_id)))
    add('appointments','unknown_doctor_id',~a.doctor_id.isin(set(d.doctor_id)))
    doctor_department=d.set_index('doctor_id').department_id.to_dict()
    add('appointments','doctor_department_mismatch',a.apply(lambda r: doctor_department.get(r.doctor_id)!=r.department_id,axis=1))
    add('doctors','missing_roster_fields',d[['doctor_id','doctor_name','department_id','available_days','daily_capacity']].isna().any(axis=1))
    add('admissions','invalid_admission_date',parse_dates(adm.admission_date).isna().sum())
    adate=parse_dates(adm.admission_date); ddate=parse_dates(adm.discharge_date)
    add('admissions','discharge_before_admission',ddate.notna() & adate.notna() & ddate.lt(adate))
    add('admissions','unknown_department_id',~adm.department_id.isin(set(deps.department_id)))
    add('admissions','unknown_bed_id',~adm.bed_id.isin(set(beds.bed_id)))
    return issues
