-- Average completed appointment delay by department (date filter parameters are ISO strings)
SELECT d.department_name, AVG((julianday(a.appointment_date || ' ' || a.actual_start_time) - julianday(a.appointment_date || ' ' || a.scheduled_time))*1440) AS avg_delay_minutes
FROM appointments a JOIN departments d USING(department_id)
WHERE a.appointment_status='Completed' AND a.actual_start_time IS NOT NULL AND a.appointment_date BETWEEN :start_date AND :end_date GROUP BY d.department_name;

-- Highest historical occupancy from daily reconstructed metrics
SELECT d.department_name, MAX(m.occupancy_pct) AS peak_occupancy_pct FROM daily_department_metrics m JOIN departments d USING(department_id) GROUP BY d.department_name ORDER BY peak_occupancy_pct DESC;

-- Doctor slot utilization for an ISO date range. available_days is pipe-delimited weekday text.
WITH RECURSIVE calendar(day) AS (
  SELECT date(:start_date)
  UNION ALL SELECT date(day, '+1 day') FROM calendar WHERE day < date(:end_date)
), capacity AS (
  SELECT d.doctor_id,
    SUM(CASE WHEN
      (strftime('%w', c.day)='0' AND instr('|'||d.available_days||'|','|Sunday|')>0) OR
      (strftime('%w', c.day)='1' AND instr('|'||d.available_days||'|','|Monday|')>0) OR
      (strftime('%w', c.day)='2' AND instr('|'||d.available_days||'|','|Tuesday|')>0) OR
      (strftime('%w', c.day)='3' AND instr('|'||d.available_days||'|','|Wednesday|')>0) OR
      (strftime('%w', c.day)='4' AND instr('|'||d.available_days||'|','|Thursday|')>0) OR
      (strftime('%w', c.day)='5' AND instr('|'||d.available_days||'|','|Friday|')>0) OR
      (strftime('%w', c.day)='6' AND instr('|'||d.available_days||'|','|Saturday|')>0)
    THEN 1 ELSE 0 END) * d.daily_capacity AS scheduled_slots
  FROM doctors d CROSS JOIN calendar c GROUP BY d.doctor_id
), completed AS (
  SELECT doctor_id, COUNT(*) AS completed_visits FROM appointments
  WHERE appointment_status='Completed' AND appointment_date BETWEEN :start_date AND :end_date GROUP BY doctor_id
)
SELECT d.doctor_name, COALESCE(v.completed_visits,0) AS completed_visits, c.scheduled_slots,
  CASE WHEN c.scheduled_slots>0 THEN 100.0*COALESCE(v.completed_visits,0)/c.scheduled_slots ELSE 0 END AS utilization_pct
FROM doctors d JOIN capacity c USING(doctor_id) LEFT JOIN completed v USING(doctor_id);

-- Admission volume by day
SELECT admission_date, COUNT(*) AS admissions FROM admissions WHERE admission_date BETWEEN :start_date AND :end_date GROUP BY admission_date ORDER BY admission_date;

-- Appointment status distribution
SELECT appointment_status, COUNT(*) AS appointments FROM appointments GROUP BY appointment_status;

-- Departments with pressure indicators; configurable parameters
SELECT d.department_name,m.date,m.average_delay_minutes,m.occupancy_pct FROM daily_department_metrics m JOIN departments d USING(department_id) WHERE m.average_delay_minutes>:delay_threshold OR m.occupancy_pct>:occupancy_threshold;
