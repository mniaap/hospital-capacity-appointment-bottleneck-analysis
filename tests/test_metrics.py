import pandas as pd
import pytest
from analytics.appointments import appointment_metrics, appointment_summary
from analytics.doctor_utilization import doctor_utilization

def test_delay_sign_and_summary():
    a=pd.DataFrame([{'appointment_date':'2026-01-01','scheduled_time':'09:00:00','actual_start_time':'09:15:00','appointment_status':'Completed','consultation_duration_minutes':20},{'appointment_date':'2026-01-01','scheduled_time':'10:00:00','actual_start_time':'09:50:00','appointment_status':'Completed','consultation_duration_minutes':30},{'appointment_date':'2026-01-01','scheduled_time':'11:00:00','actual_start_time':'','appointment_status':'Cancelled','consultation_duration_minutes':None}])
    x=appointment_metrics(a); assert x.delay_minutes.iloc[:2].tolist()==[15.0,-10.0]
    s=appointment_summary(a); assert s['average_delay_minutes']==2.5 and s['median_delay_minutes']==2.5 and s['delayed_pct']==50 and s['cancellation_rate']==pytest.approx(100/3)

def test_roster_capacity_utilization():
    a=pd.DataFrame([{'doctor_id':'D1','appointment_date':'2026-01-05','appointment_status':'Completed'}]*5)
    d=pd.DataFrame([{'doctor_id':'D1','doctor_name':'A','department_id':'X','available_days':'Monday|Tuesday|Wednesday|Thursday|Friday','daily_capacity':10}])
    result=doctor_utilization(a,d,'2026-01-05','2026-01-09').iloc[0]
    assert result.scheduled_capacity==50 and result.completed_appointments==5 and result.utilization_pct==10
