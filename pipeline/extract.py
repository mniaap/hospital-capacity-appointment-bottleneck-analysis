from pathlib import Path
import logging
import pandas as pd

log = logging.getLogger(__name__)
FILES = ['departments', 'doctors', 'appointments', 'admissions', 'bed_capacity']

def extract_all(raw_dir):
    raw_dir = Path(raw_dir)
    out = {}
    for name in FILES:
        path = raw_dir / f'{name}.csv'
        if not path.exists():
            raise FileNotFoundError(f'Required source file missing: {path}')
        try:
            out[name] = pd.read_csv(path, dtype='string', on_bad_lines='error')
        except Exception as exc:
            raise ValueError(f'Could not parse {path}: {exc}') from exc
        out[name].columns = [str(c).strip().lower() for c in out[name].columns]
        log.info('Extracted %s rows from %s', len(out[name]), path)
    return out
