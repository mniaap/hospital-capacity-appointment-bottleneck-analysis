import pandas as pd
from database.db import make_engine
from pipeline.load import load_data

def test_load_replaces_rows_on_rerun():
    data={'departments':pd.DataFrame([{'department_id':'D','department_name':'Test','location':'A'}]),'doctors':pd.DataFrame([{'doctor_id':'DR','doctor_name':'Name','department_id':'D','available_days':'Monday','shift_start':'09:00','shift_end':'17:00','daily_capacity':5}]),'appointments':pd.DataFrame([{'appointment_id':'A','patient_id':'P','doctor_id':'DR','department_id':'D','appointment_date':'2026-01-01','scheduled_time':'09:00:00','actual_start_time':'09:05:00','appointment_status':'Completed','appointment_type':'General','consultation_duration_minutes':10}]),'admissions':pd.DataFrame(columns=['admission_id','patient_id','department_id','admission_date','discharge_date','admission_type','bed_id']),'bed_capacity':pd.DataFrame([{'bed_id':'B','department_id':'D','bed_type':'General','capacity_status':'Available'}])}
    daily=pd.DataFrame([{'date':'2026-01-01','department_id':'D','appointment_count':1,'average_delay_minutes':5,'delayed_pct':100,'occupied_beds':0,'total_beds':1,'occupancy_pct':0}]); run={'run_id':'R1','started_at':'x','finished_at':'x','status':'success','processing_mode':'pandas','source_records':4,'valid_records':4,'invalid_records':0,'duplicate_records':0,'message':'ok'}
    eng=make_engine('sqlite://'); load_data(eng,data,daily,run); run['run_id']='R2'; load_data(eng,data,daily,run)
    with eng.connect() as c: assert c.exec_driver_sql('select count(*) from appointments').scalar()==1 and c.exec_driver_sql('select count(*) from pipeline_runs').scalar()==2
