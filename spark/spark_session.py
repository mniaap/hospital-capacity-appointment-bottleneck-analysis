def create_spark(app_name='HospitalCapacityPipeline'):
    try:
        from pyspark.sql import SparkSession
        return SparkSession.builder.appName(app_name).master('local[*]').config('spark.sql.session.timeZone','UTC').getOrCreate()
    except Exception as exc:
        raise RuntimeError('PySpark could not start. Install Java 17+ and pyspark, set JAVA_HOME, then retry. Original error: '+str(exc)) from exc
