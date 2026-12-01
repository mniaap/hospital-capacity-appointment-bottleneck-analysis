from pathlib import Path
import os

ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = Path(os.getenv('HOSPITAL_RAW_DIR', ROOT / 'data/raw'))
PROCESSED_DIR = Path(os.getenv('HOSPITAL_PROCESSED_DIR', ROOT / 'data/processed'))
REPORT_DIR = Path(os.getenv('HOSPITAL_REPORT_DIR', ROOT / 'data/reports'))
DB_URL = os.getenv('HOSPITAL_DB_URL', f'sqlite:///{ROOT / "data/hospital.db"}')
SEED = 3159
