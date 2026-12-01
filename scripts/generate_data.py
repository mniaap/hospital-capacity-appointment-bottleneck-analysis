from pathlib import Path
import argparse
import numpy as np
import pandas as pd
from config.settings import RAW_DIR, SEED

def generate(out_dir=RAW_DIR, seed=SEED, appointment_count=6500, admission_count=1400):
    rng=np.random.default_rng(seed); out=Path(out_dir); out.mkdir(parents=True,exist_ok=True)
    deps=pd.DataFrame([{'department_id':f'D{i:02}','department_name':n,'location':f'Block {chr(65+i)}'} for i,n in enumerate(['Cardiology','Emergency','Orthopedics','Pediatrics','Neurology','General Medicine'])])
    doctors=[]
    for i in range(24):
        dep=deps.iloc[i%len(deps)].department_id
        doctors.append({'doctor_id':f'DR{i+1:03}','doctor_name':f"Dr. {['Aarav','Mira','Kabir','Anaya','Rohan','Ishita'][i%6]} {['Shah','Rao','Mehta','Iyer'][i%4]}",'department_id':dep,'available_days':'Monday|Tuesday|Wednesday|Thursday|Friday|Saturday','shift_start':'09:00','shift_end':'17:00','daily_capacity':24})
    doctors=pd.DataFrame(doctors)
    beds=[]
    for j in range(360):
        dep=deps.iloc[j%len(deps)].department_id
        beds.append({'bed_id':f'B{j+1:04}','department_id':dep,'bed_type':['General','ICU','Observation'][j%3],'capacity_status':'Available'})
    beds=pd.DataFrame(beds)
    dates=pd.date_range('2026-01-01',periods=150,freq='D'); ap=[]
    for i in range(appointment_count):
        doc=doctors.iloc[int(rng.integers(len(doctors)))]; day=dates[int(rng.integers(len(dates)))]; hour=int(rng.choice([8,9,10,11,12,13,14,15,16,17]))
        status=rng.choice(['Completed','Cancelled','No-show'],p=[.78,.14,.08]); sched=f'{hour:02}:{int(rng.choice([0,15,30,45])):02}:00'
        delay=int(rng.normal(18,24)) if status=='Completed' else 0; actual=(pd.Timestamp(f'{day.date()} {sched}')+pd.Timedelta(minutes=delay)).strftime('%H:%M:%S') if status=='Completed' else ''
        ap.append({'appointment_id':f'A{i+1:06}','patient_id':f'P{int(rng.integers(1,3001)):05}','doctor_id':doc.doctor_id,'department_id':doc.department_id,'appointment_date':day.strftime('%Y-%m-%d'),'scheduled_time':sched,'actual_start_time':actual,'appointment_status':status,'appointment_type':rng.choice(['General','Follow-up','Emergency']),'consultation_duration_minutes':int(np.clip(rng.normal(22,8),5,65))})
    appointments=pd.DataFrame(ap)
    admissions=[]
    for i in range(admission_count):
        bed=beds.iloc[int(rng.integers(len(beds)))]; start=dates[int(rng.integers(len(dates)))]; stay=int(np.clip(rng.exponential(4)+1,1,18)); discharge=start+pd.Timedelta(days=stay)
        admissions.append({'admission_id':f'AD{i+1:05}','patient_id':f'P{int(rng.integers(1,3001)):05}','department_id':bed.department_id,'admission_date':start.strftime('%Y-%m-%d'),'discharge_date':discharge.strftime('%Y-%m-%d') if discharge<=dates[-1] else '', 'admission_type':rng.choice(['Emergency','Planned','Transfer']),'bed_id':bed.bed_id})
    admissions=pd.DataFrame(admissions)
    # Intentional, bounded defects: null, exact duplicate, mixed date format, bad FK/status/time/duration.
    appointments['consultation_duration_minutes']=appointments['consultation_duration_minutes'].astype(object)
    appointments.loc[3,'consultation_duration_minutes']=''; appointments.loc[5,'appointment_status']='Waiting'; appointments.loc[7,'department_id']='D99'; appointments.loc[8,'actual_start_time']='29:75:00'; appointments.loc[9,'consultation_duration_minutes']=-12
    appointments.loc[10,'appointment_date']=pd.to_datetime(appointments.loc[10,'appointment_date']).strftime('%m/%d/%Y')
    appointments=pd.concat([appointments,appointments.iloc[[20]]],ignore_index=True)
    admissions.loc[4,'department_id']='D98'; admissions.loc[6,'admission_date']='not-a-date'; admissions=pd.concat([admissions,admissions.iloc[[30]]],ignore_index=True)
    doctors.loc[0,'doctor_name']=''
    for name,df in [('departments',deps),('doctors',doctors),('appointments',appointments),('admissions',admissions),('bed_capacity',beds)]: df.to_csv(out/f'{name}.csv',index=False)
    return {'appointments':len(appointments),'doctors':len(doctors),'departments':len(deps),'admissions':len(admissions),'beds':len(beds)}
if __name__=='__main__':
    p=argparse.ArgumentParser(); p.add_argument('--out',type=Path,default=RAW_DIR); p.add_argument('--seed',type=int,default=SEED); p.add_argument('--appointments',type=int,default=6500); p.add_argument('--admissions',type=int,default=1400); a=p.parse_args(); print(generate(a.out,a.seed,a.appointments,a.admissions))
