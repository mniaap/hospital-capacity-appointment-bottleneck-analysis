import pandas as pd

def occupancy(admissions, beds, dates=None):
    b=beds.groupby('department_id').bed_id.nunique().rename('total_beds')
    if dates is None:
        lo=pd.to_datetime(admissions.admission_date,errors='coerce').min(); hi=pd.to_datetime(admissions.discharge_date,errors='coerce').max()
        if pd.isna(lo): return pd.DataFrame(columns=['date','department_id','occupied_beds','total_beds','occupancy_pct'])
        dates=pd.date_range(lo,hi if pd.notna(hi) else lo,freq='D')
    rows=[]
    adm=admissions.copy(); adm['admission_date']=pd.to_datetime(adm.admission_date,errors='coerce'); adm['discharge_date']=pd.to_datetime(adm.discharge_date,errors='coerce')
    for day in pd.to_datetime(dates):
        # Half-open stay interval: occupied on admission day, released at start of discharge day.
        active=adm[(adm.admission_date<=day)&(adm.discharge_date.isna() | (adm.discharge_date>day))]
        for dep,total in b.items():
            used=active.loc[active.department_id.eq(dep),'bed_id'].nunique()
            rows.append({'date':day,'department_id':dep,'occupied_beds':used,'total_beds':int(total),'occupancy_pct':used/total*100 if total else 0})
    return pd.DataFrame(rows)
