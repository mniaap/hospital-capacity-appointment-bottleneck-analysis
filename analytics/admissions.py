import pandas as pd

def admission_trends(admissions):
    a=admissions.copy(); a['admission_date']=pd.to_datetime(a.admission_date,errors='coerce'); a['discharge_date']=pd.to_datetime(a.discharge_date,errors='coerce')
    ins=a.dropna(subset=['admission_date']).groupby('admission_date').size().rename('admissions')
    outs=a.dropna(subset=['discharge_date']).groupby('discharge_date').size().rename('discharges')
    out=pd.concat([ins,outs],axis=1).fillna(0).astype(int); out['net_movement']=out.admissions-out.discharges
    los=(a.dropna(subset=['admission_date','discharge_date']).assign(length_of_stay=lambda z:(z.discharge_date-z.admission_date).dt.days))
    los=los[los.length_of_stay>=0]
    return out, float(los.length_of_stay.mean()) if len(los) else None
