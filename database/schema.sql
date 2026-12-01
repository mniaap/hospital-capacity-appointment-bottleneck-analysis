-- ORM models in database/models.py are the authoritative constrained schema.
-- Relationship overview: doctors/appointments/admissions/beds reference departments;
-- appointments reference doctors; admissions reference beds.
CREATE INDEX IF NOT EXISTS ix_appointments_date_status ON appointments(appointment_date, appointment_status);
CREATE INDEX IF NOT EXISTS ix_admissions_dates ON admissions(admission_date, discharge_date);
