import argparse
from spark.spark_pipeline import run
if __name__=='__main__':
 p=argparse.ArgumentParser(); p.add_argument('--raw',default='data/raw'); p.add_argument('--output',default='data/synthetic/spark'); a=p.parse_args(); print(run(a.raw,a.output))
