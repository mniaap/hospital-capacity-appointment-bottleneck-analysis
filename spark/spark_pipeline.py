from pathlib import Path
from spark.spark_session import create_spark
from spark.spark_transformations import clean_and_aggregate

def run(raw_dir='data/raw', output_dir='data/synthetic/spark'):
    spark=create_spark()
    try:
        tables=clean_and_aggregate(spark,raw_dir); output=Path(output_dir); output.mkdir(parents=True,exist_ok=True)
        for name,df in tables.items(): df.write.mode('overwrite').parquet(str(output/name))
        return {k:v.count() for k,v in tables.items()}
    finally: spark.stop()
