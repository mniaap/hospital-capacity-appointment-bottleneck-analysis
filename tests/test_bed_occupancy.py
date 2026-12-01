import pandas as pd
from analytics.bed_occupancy import occupancy

def test_half_open_admission_discharge_convention():
    a=pd.DataFrame([{'department_id':'X','bed_id':'B1','admission_date':'2026-01-01','discharge_date':'2026-01-03'}])
    b=pd.DataFrame([{'department_id':'X','bed_id':'B1'},{'department_id':'X','bed_id':'B2'}])
    x=occupancy(a,b,pd.date_range('2026-01-01','2026-01-03'))
    assert x.occupied_beds.tolist()==[1,1,0]
    assert x.occupancy_pct.tolist()==[50,50,0]
