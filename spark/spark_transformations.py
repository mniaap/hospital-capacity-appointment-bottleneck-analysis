def clean_and_aggregate(spark, raw_dir):
    from pyspark.sql import functions as F, Window
    from pyspark.sql.types import StructType,StructField,StringType,IntegerType
    schemas={
      'departments':StructType([StructField('department_id',StringType()),StructField('department_name',StringType()),StructField('location',StringType())]),
      'doctors':StructType([StructField(c,StringType()) for c in ['doctor_id','doctor_name','department_id','available_days','shift_start','shift_end','daily_capacity']]),
      'appointments':StructType([StructField(c,StringType()) for c in ['appointment_id','patient_id','doctor_id','department_id','appointment_date','scheduled_time','actual_start_time','appointment_status','appointment_type','consultation_duration_minutes']]),
      'admissions':StructType([StructField(c,StringType()) for c in ['admission_id','patient_id','department_id','admission_date','discharge_date','admission_type','bed_id']]),
      'bed_capacity':StructType([StructField(c,StringType()) for c in ['bed_id','department_id','bed_type','capacity_status']])}
    t={k:spark.read.option('header',True).schema(s).csv(f'{raw_dir}/{k}.csv').dropDuplicates() for k,s in schemas.items()}
    deps=t['departments']; docs=t['doctors'].dropDuplicates(['doctor_id']); beds=t['bed_capacity'].dropDuplicates(['bed_id'])
    docs=docs.filter(F.col('doctor_name').isNotNull() & F.col('daily_capacity').cast('int').isNotNull())
    appt_date=F.coalesce(F.to_date(F.try_to_timestamp(F.col('appointment_date'),F.lit('yyyy-MM-dd'))),F.to_date(F.try_to_timestamp(F.col('appointment_date'),F.lit('MM/dd/yyyy'))))
    a=t['appointments'].withColumn('appointment_date',appt_date).withColumn('duration',F.col('consultation_duration_minutes').cast('int')).withColumn('appointment_status',F.initcap(F.trim('appointment_status')))
    a=a.dropDuplicates(['appointment_id']).join(deps.select('department_id'), 'department_id').join(docs.select('doctor_id','department_id').withColumnRenamed('department_id','doctor_department'),'doctor_id').filter((F.col('department_id')==F.col('doctor_department')) & F.col('appointment_status').isin('Completed','Cancelled','No-Show') & F.col('duration').between(1,480) & F.col('appointment_date').isNotNull()).drop('doctor_department')
    a=a.withColumn('scheduled_ts',F.try_to_timestamp(F.concat_ws(' ',F.col('appointment_date').cast('string'),F.col('scheduled_time')))).withColumn('actual_ts',F.try_to_timestamp(F.concat_ws(' ',F.col('appointment_date').cast('string'),F.col('actual_start_time')))).withColumn('delay_minutes',(F.col('actual_ts').cast('long')-F.col('scheduled_ts').cast('long'))/60)
    a=a.filter((F.col('appointment_status')!='Completed') | (F.col('scheduled_ts').isNotNull() & F.col('actual_ts').isNotNull()))
    ad=t['admissions'].dropDuplicates(['admission_id']).withColumn('admission_date',F.coalesce(F.to_date(F.try_to_timestamp(F.col('admission_date'),F.lit('yyyy-MM-dd'))),F.to_date(F.try_to_timestamp(F.col('admission_date'),F.lit('MM/dd/yyyy'))))).withColumn('discharge_date',F.to_date(F.try_to_timestamp(F.col('discharge_date'),F.lit('yyyy-MM-dd')))).join(deps.select('department_id'),'department_id').join(beds.select('bed_id','department_id').withColumnRenamed('department_id','bed_department'),'bed_id').filter((F.col('department_id')==F.col('bed_department')) & F.col('admission_date').isNotNull() & (F.col('discharge_date').isNull() | (F.col('discharge_date')>=F.col('admission_date')))).drop('bed_department')
    completed_delay=F.when(F.col('appointment_status')=='Completed',F.col('delay_minutes'))
    delayed_flag=F.when(F.col('appointment_status')=='Completed',F.when(F.col('delay_minutes')>0,F.lit(1.0)).otherwise(F.lit(0.0)))
    daily=a.groupBy('appointment_date','department_id').agg(F.count('*').alias('appointment_count'),F.avg(completed_delay).alias('average_delay_minutes'),(F.avg(delayed_flag)*100).alias('delayed_pct')).withColumnRenamed('appointment_date','date')
    max_appointment=a.agg(F.max('appointment_date').alias('max_day')).first()['max_day']
    max_discharge=ad.agg(F.max('discharge_date').alias('max_day')).first()['max_day']
    max_day=max(filter(None,[max_appointment,max_discharge]),default=None)
    if max_day is not None:
        stays=ad.withColumn('end_exclusive',F.coalesce('discharge_date',F.date_add(F.lit(max_day),1))).withColumn('date',F.explode(F.sequence('admission_date',F.date_sub('end_exclusive',1))))
        occupied=stays.groupBy('date','department_id').agg(F.countDistinct('bed_id').alias('occupied_beds'))
        inventory=beds.groupBy('department_id').agg(F.countDistinct('bed_id').alias('total_beds'))
        calendar=spark.createDataFrame([(max_day,)],['max_day']).select(F.explode(F.sequence(F.lit(ad.select(F.min('admission_date')).first()[0]),F.lit(max_day))).alias('date')) if ad.count() else spark.createDataFrame([], 'date date')
        grid=calendar.crossJoin(inventory)
        occ=grid.join(occupied,['date','department_id'],'left').fillna({'occupied_beds':0}).withColumn('occupancy_pct',F.col('occupied_beds')/F.col('total_beds')*100)
        daily=daily.join(occ,['date','department_id'],'full').fillna({'appointment_count':0,'occupied_beds':0,'total_beds':0,'occupancy_pct':0,'delayed_pct':0})
    date_bounds=a.agg(F.min('appointment_date').alias('lo'),F.max('appointment_date').alias('hi')).first()
    cap_days=spark.createDataFrame([(date_bounds.lo,date_bounds.hi)],['lo','hi']).select(F.explode(F.sequence('lo','hi')).alias('date')) if date_bounds.lo else spark.createDataFrame([], 'date date')
    availability=docs.withColumn('daily_capacity_int',F.col('daily_capacity').cast('int')).crossJoin(cap_days).filter(F.array_contains(F.split('available_days','\\|'),F.date_format('date','EEEE'))).groupBy('doctor_id','doctor_name','department_id').agg((F.count('*')*F.first('daily_capacity_int')).alias('scheduled_capacity'))
    completed=a.filter(F.col('appointment_status')=='Completed').groupBy('doctor_id').agg(F.count('*').alias('completed_appointments'))
    doctor_metrics=availability.join(completed,'doctor_id','left').fillna({'completed_appointments':0}).withColumn('utilization_pct',F.when(F.col('scheduled_capacity')>0,F.col('completed_appointments')/F.col('scheduled_capacity')*100).otherwise(0))
    appointment_summary=a.agg(
        F.count('*').alias('total_appointments'),
        F.avg(F.when(F.col('appointment_status')=='Completed',F.col('delay_minutes'))).alias('average_delay_minutes'),
        F.percentile_approx(F.when(F.col('appointment_status')=='Completed',F.col('delay_minutes')),0.5).alias('median_delay_minutes'),
        F.max(F.when(F.col('appointment_status')=='Completed',F.col('delay_minutes'))).alias('maximum_delay_minutes'),
        (F.avg(F.when(F.col('appointment_status')=='Completed',F.when(F.col('delay_minutes')>0,1.0).otherwise(0.0)))*100).alias('delayed_pct'),
        (F.sum(F.when(F.col('appointment_status')=='Cancelled',1).otherwise(0))/F.count('*')*100).alias('cancellation_rate'),
        (F.sum(F.when(F.col('appointment_status')=='No-Show',1).otherwise(0))/F.count('*')*100).alias('no_show_rate'),
        F.avg(F.when(F.col('appointment_status')=='Completed',F.col('duration'))).alias('average_consultation_minutes'))
    appointment_status=a.groupBy('appointment_status').agg(F.count('*').alias('appointments'))
    peak_hours=a.groupBy(F.substring('scheduled_time',1,2).alias('hour')).agg(F.count('*').alias('appointments'))
    admission_in=ad.groupBy('admission_date').agg(F.count('*').alias('admissions')).withColumnRenamed('admission_date','date')
    admission_out=ad.filter(F.col('discharge_date').isNotNull()).groupBy('discharge_date').agg(F.count('*').alias('discharges')).withColumnRenamed('discharge_date','date')
    admission_daily=admission_in.join(admission_out,'date','full').fillna({'admissions':0,'discharges':0}).withColumn('net_movement',F.col('admissions')-F.col('discharges'))
    admission_summary=ad.filter(F.col('discharge_date').isNotNull()).agg(F.avg(F.datediff('discharge_date','admission_date')).alias('average_length_of_stay_days'))
    w=Window.partitionBy('doctor_id').orderBy('appointment_date')
    a=a.withColumn('doctor_running_completed',F.sum(F.when(F.col('appointment_status')=='Completed',1).otherwise(0)).over(w))
    return {'appointments':a,'admissions':ad,'doctors':docs,'departments':deps,'bed_capacity':beds,'daily_department_metrics':daily,'doctor_utilization':doctor_metrics,'admission_trends':admission_daily,'admission_summary':admission_summary,'appointment_summary':appointment_summary,'appointment_status_distribution':appointment_status,'peak_appointment_hours':peak_hours}
