import pandas as pd
import pytest
from analytics.bottleneck_detection import detect_bottlenecks
from analytics.admissions import admission_trends

def test_bottleneck_threshold_severity():
    x=pd.DataFrame([{'department_name':'A','average_delay_minutes':40,'occupancy_pct':90}])
    flags=detect_bottlenecks(x,30,85)
    assert len(flags)==2 and set(flags.severity)=={'High','Moderate'}

def test_admission_discharge_and_los():
    a=pd.DataFrame([{'admission_date':'2026-01-01','discharge_date':'2026-01-03'}])
    t,los=admission_trends(a); assert t.loc[pd.Timestamp('2026-01-01'),'admissions']==1 and t.loc[pd.Timestamp('2026-01-03'),'discharges']==1 and los==2

def test_department_performance_expected_metrics():
    from analytics.department_analysis import department_performance
    a=pd.DataFrame([
      {'appointment_id':'1','department_id':'D','appointment_date':'2026-01-01','scheduled_time':'09:00:00','actual_start_time':'09:10:00','appointment_status':'Completed'},
      {'appointment_id':'2','department_id':'D','appointment_date':'2026-01-01','scheduled_time':'10:00:00','actual_start_time':'09:50:00','appointment_status':'Completed'},
      {'appointment_id':'3','department_id':'D','appointment_date':'2026-01-01','scheduled_time':'11:00:00','actual_start_time':'','appointment_status':'Cancelled'},
    ])
    d=pd.DataFrame([{'department_id':'D','department_name':'Dept'}])
    result=department_performance(a,d).iloc[0]
    assert result.appointment_count==3 and result.average_delay_minutes==0 and result.delayed_pct==50 and result.cancellation_rate==pytest.approx(100/3)
