import pandas as pd
from scripts.generate_data import generate
from pipeline.extract import extract_all
from pipeline.clean import clean_data

def test_generator_reproducibility_and_clean_references(tmp_path):
    one=tmp_path/'one'; two=tmp_path/'two'
    generate(one,seed=3159,appointment_count=60,admission_count=50)
    generate(two,seed=3159,appointment_count=60,admission_count=50)
    assert (one/'appointments.csv').read_bytes()==(two/'appointments.csv').read_bytes()
    clean=clean_data(extract_all(one))
    assert set(clean['appointments'].doctor_id)<=set(clean['doctors'].doctor_id)
    assert set(clean['appointments'].department_id)<=set(clean['departments'].department_id)
    assert set(clean['admissions'].bed_id)<=set(clean['bed_capacity'].bed_id)
    assert set(clean['appointments'].appointment_status)<={'Completed','Cancelled','No-Show'}
    assert clean['appointments'].consultation_duration_minutes.min()>0
