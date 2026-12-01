import pandas as pd

def detect_bottlenecks(department_metrics, delay_threshold=30, occupancy_threshold=85, admission_threshold=None, doctor_metrics=None, utilization_threshold=90, admission_daily=None, department_lookup=None):
    rows=[]
    for _,r in department_metrics.iterrows():
        for metric,col,threshold in [('Average appointment delay','average_delay_minutes',delay_threshold),('Bed occupancy','occupancy_pct',occupancy_threshold)]:
            value=r.get(col)
            if pd.notna(value) and value>threshold:
                severity='Critical' if value>=threshold*1.5 else 'High' if value>=threshold*1.2 else 'Moderate'
                rows.append({'department_name':r.get('department_name','Unknown'),'period':str(r.get('period','selected period')),'metric':metric,'observed_value':float(value),'threshold':float(threshold),'severity':severity,'reason':f'{metric} exceeded configured threshold','affected_doctor':None})
    if doctor_metrics is not None:
        for _,r in doctor_metrics[doctor_metrics.utilization_pct>utilization_threshold].iterrows():
            department=(department_lookup or {}).get(r.department_id,r.department_id)
            rows.append({'department_name':department,'period':'selected period','metric':'Doctor scheduled capacity utilization','observed_value':float(r.utilization_pct),'threshold':float(utilization_threshold),'severity':'Critical' if r.utilization_pct>=150 else 'High','reason':f'{r.doctor_name} exceeds configured capacity utilization threshold','affected_doctor':r.doctor_id})
    if admission_daily is not None and admission_threshold is not None:
        for _,r in admission_daily[admission_daily.admissions>admission_threshold].iterrows():
            value=float(r.admissions); rows.append({'department_name':'All departments','period':str(r.date),'metric':'Daily admissions','observed_value':value,'threshold':float(admission_threshold),'severity':'Critical' if value>=admission_threshold*1.5 else 'High','reason':'Daily admission volume exceeded configured threshold','affected_doctor':None})
    return pd.DataFrame(rows,columns=['department_name','period','metric','observed_value','threshold','severity','reason','affected_doctor'])
