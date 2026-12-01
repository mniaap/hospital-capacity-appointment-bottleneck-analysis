import pandas as pd

def appointment_metrics(df):
    x=df.copy()
    for c in ['appointment_date']:
        x[c]=pd.to_datetime(x[c],errors='coerce')
    x['delay_minutes']=pd.NA
    mask=x.appointment_status.eq('Completed') & x.scheduled_time.notna() & x.actual_start_time.notna()
    sched=pd.to_datetime(x.loc[mask,'appointment_date'].dt.strftime('%Y-%m-%d')+' '+x.loc[mask,'scheduled_time'].astype(str),errors='coerce')
    actual=pd.to_datetime(x.loc[mask,'appointment_date'].dt.strftime('%Y-%m-%d')+' '+x.loc[mask,'actual_start_time'].astype(str),errors='coerce')
    x.loc[mask,'delay_minutes']=(actual-sched).dt.total_seconds()/60
    return x

def appointment_summary(df):
    x=appointment_metrics(df); delays=pd.to_numeric(x.delay_minutes,errors='coerce').dropna()
    n=len(x); counts=x.appointment_status.value_counts()
    return {'total_appointments':n,'average_delay_minutes':float(delays.mean()) if len(delays) else None,
      'median_delay_minutes':float(delays.median()) if len(delays) else None,'maximum_delay_minutes':float(delays.max()) if len(delays) else None,
      'delayed_pct':float((delays>0).mean()*100) if len(delays) else None,
      'cancellation_rate':float(counts.get('Cancelled',0)/n*100) if n else 0,
      'no_show_rate':float(counts.get('No-Show',0)/n*100) if n else 0,
      'average_consultation_minutes':float(pd.to_numeric(x.loc[x.appointment_status.eq('Completed'),'consultation_duration_minutes'],errors='coerce').mean()),
      'delays':delays}
