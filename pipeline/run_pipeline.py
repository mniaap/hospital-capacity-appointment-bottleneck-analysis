import json, logging, uuid
from datetime import datetime, timezone
from pathlib import Path
import pandas as pd
from config.settings import RAW_DIR, PROCESSED_DIR, REPORT_DIR, DB_URL
from pipeline.extract import extract_all
from pipeline.validate import assess, validation_issues
from pipeline.clean import clean_data
from pipeline.transform import build_daily_metrics
from pipeline.load import load_data
from database.db import make_engine

logging.basicConfig(level=logging.INFO,format='%(asctime)s %(levelname)s %(name)s %(message)s')
def run_pipeline(raw_dir=RAW_DIR, processed_dir=PROCESSED_DIR, report_dir=REPORT_DIR, db_url=DB_URL, mode='pandas'):
    started=datetime.now(timezone.utc); raw=extract_all(raw_dir); report=assess(raw); clean=clean_data(raw)
    for name,df in clean.items():
        original=report['tables'][name]['total_records']; report['tables'][name]['valid_records']=len(df); report['tables'][name]['invalid_records']=max(0,original-len(df)); report['tables'][name]['rejected_records']=max(0,original-len(df))
    daily=build_daily_metrics(clean)
    processed_dir=Path(processed_dir); report_dir=Path(report_dir); processed_dir.mkdir(parents=True,exist_ok=True); report_dir.mkdir(parents=True,exist_ok=True)
    for name,df in clean.items(): df.to_csv(processed_dir/f'{name}.csv',index=False)
    daily.to_csv(processed_dir/'daily_department_metrics.csv',index=False)
    source=sum(v['total_records'] for v in report['tables'].values()); valid=sum(v['valid_records'] for v in report['tables'].values()); duplicates=sum(v['duplicate_records'] for v in report['tables'].values())
    run={'run_id':str(uuid.uuid4()),'started_at':started.isoformat(),'finished_at':datetime.now(timezone.utc).isoformat(),'status':'success','processing_mode':mode,'source_records':source,'valid_records':valid,'invalid_records':source-valid,'duplicate_records':duplicates,'message':'Pipeline completed; invalid rows quarantined by exclusion.'}
    report['validation_errors']=validation_issues(raw)
    report['rejected_records']={name:v['rejected_records'] for name,v in report['tables'].items() if v['rejected_records']}
    report.update({'processing_mode':mode,'summary':run,'cleaning_decisions':['Exact duplicate rows removed; duplicate dimension/business keys keep first.','Unparseable dates/times and invalid status, duration, or foreign keys are excluded.','Incomplete doctor roster records are excluded and appointments referring to them are rejected.','Missing actual start is retained for non-completed rows; completed rows require valid scheduled and actual times.','Admissions require valid date order and an existing department and bed.']})
    (report_dir/'data_quality_report.json').write_text(json.dumps(report,indent=2,default=str))
    load_data(make_engine(db_url),clean,daily,run)
    return report
