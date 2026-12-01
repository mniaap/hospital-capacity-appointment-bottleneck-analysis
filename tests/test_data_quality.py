import pandas as pd
from pipeline.validate import parse_dates,assess

def test_mixed_date_parse():
    x=parse_dates(pd.Series(['2026-01-02','01/03/2026','bad']))
    assert x.iloc[0]==pd.Timestamp('2026-01-02') and x.iloc[1]==pd.Timestamp('2026-01-03') and pd.isna(x.iloc[2])

def test_duplicate_and_missing_report():
    data={'departments':pd.DataFrame([{'department_id':'D','department_name':'One','location':None},{'department_id':'D','department_name':'One','location':None}])}
    r=assess(data)['tables']['departments']; assert r['total_records']==2 and r['duplicate_records']==1 and r['missing_values_by_column']=={'location':2}
