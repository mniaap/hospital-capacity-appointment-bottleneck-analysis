from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from sqlalchemy import String, Integer, Float, ForeignKey, Date, Time, UniqueConstraint
class Base(DeclarativeBase): pass
class Department(Base):
    __tablename__='departments'
    department_id:Mapped[str]=mapped_column(String,primary_key=True); department_name:Mapped[str]=mapped_column(String,nullable=False); location:Mapped[str]=mapped_column(String)
class Doctor(Base):
    __tablename__='doctors'
    doctor_id:Mapped[str]=mapped_column(String,primary_key=True); doctor_name:Mapped[str]=mapped_column(String,nullable=False); department_id:Mapped[str]=mapped_column(ForeignKey('departments.department_id'),index=True); available_days:Mapped[str]=mapped_column(String); shift_start:Mapped[str]=mapped_column(String); shift_end:Mapped[str]=mapped_column(String); daily_capacity:Mapped[int]=mapped_column(Integer)
class Bed(Base):
    __tablename__='bed_capacity'
    bed_id:Mapped[str]=mapped_column(String,primary_key=True); department_id:Mapped[str]=mapped_column(ForeignKey('departments.department_id'),index=True); bed_type:Mapped[str]=mapped_column(String); capacity_status:Mapped[str]=mapped_column(String)
class Appointment(Base):
    __tablename__='appointments'
    appointment_id:Mapped[str]=mapped_column(String,primary_key=True); patient_id:Mapped[str]=mapped_column(String,nullable=False); doctor_id:Mapped[str]=mapped_column(ForeignKey('doctors.doctor_id'),index=True); department_id:Mapped[str]=mapped_column(ForeignKey('departments.department_id'),index=True); appointment_date:Mapped[str]=mapped_column(String,index=True); scheduled_time:Mapped[str]=mapped_column(String); actual_start_time:Mapped[str|None]=mapped_column(String); appointment_status:Mapped[str]=mapped_column(String,index=True); appointment_type:Mapped[str]=mapped_column(String); consultation_duration_minutes:Mapped[int|None]=mapped_column(Integer)
class Admission(Base):
    __tablename__='admissions'
    admission_id:Mapped[str]=mapped_column(String,primary_key=True); patient_id:Mapped[str]=mapped_column(String,nullable=False); department_id:Mapped[str]=mapped_column(ForeignKey('departments.department_id'),index=True); admission_date:Mapped[str]=mapped_column(String,index=True); discharge_date:Mapped[str|None]=mapped_column(String); admission_type:Mapped[str]=mapped_column(String); bed_id:Mapped[str]=mapped_column(ForeignKey('bed_capacity.bed_id'),index=True)
class DailyMetric(Base):
    __tablename__='daily_department_metrics'
    id:Mapped[int]=mapped_column(Integer,primary_key=True,autoincrement=True); date:Mapped[str]=mapped_column(String,index=True); department_id:Mapped[str]=mapped_column(ForeignKey('departments.department_id'),index=True); appointment_count:Mapped[int]=mapped_column(Integer); average_delay_minutes:Mapped[float|None]=mapped_column(Float); delayed_pct:Mapped[float|None]=mapped_column(Float); occupied_beds:Mapped[int]=mapped_column(Integer); total_beds:Mapped[int]=mapped_column(Integer); occupancy_pct:Mapped[float]=mapped_column(Float); __table_args__=(UniqueConstraint('date','department_id',name='uq_daily_dept'),)
class PipelineRun(Base):
    __tablename__='pipeline_runs'
    run_id:Mapped[str]=mapped_column(String,primary_key=True); started_at:Mapped[str]=mapped_column(String); finished_at:Mapped[str]=mapped_column(String); status:Mapped[str]=mapped_column(String); processing_mode:Mapped[str]=mapped_column(String); source_records:Mapped[int]=mapped_column(Integer); valid_records:Mapped[int]=mapped_column(Integer); invalid_records:Mapped[int]=mapped_column(Integer); duplicate_records:Mapped[int]=mapped_column(Integer); message:Mapped[str]=mapped_column(String)
