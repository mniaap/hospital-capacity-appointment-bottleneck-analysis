import argparse
from pipeline.run_pipeline import run_pipeline
from config.settings import RAW_DIR,PROCESSED_DIR,REPORT_DIR,DB_URL
if __name__=='__main__':
 p=argparse.ArgumentParser(); p.add_argument('--raw',default=str(RAW_DIR)); p.add_argument('--processed',default=str(PROCESSED_DIR)); p.add_argument('--reports',default=str(REPORT_DIR)); p.add_argument('--db',default=DB_URL); a=p.parse_args(); print(run_pipeline(a.raw,a.processed,a.reports,a.db))
