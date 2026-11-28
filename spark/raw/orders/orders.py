import argparse
import os
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .config("spark.hadoop.fs.s3a.endpoint", os.environ.get("MINIO_ENDPOINT"))
    .config("spark.hadoop.fs.s3a.access.key", os.environ.get("MINIO_ROOT_USER"))
    .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("MINIO_ROOT_PASSWORD"))
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
    .getOrCreate()
)

jdbc = dict(
    url=f"jdbc:postgresql://postgres:5432/{os.environ.get('POSTGRES_DB')}",
    user=os.environ.get("POSTGRES_USER"),
    password=os.environ.get("POSTGRES_PASSWORD"),
    driver="org.postgresql.Driver",
)

parser = argparse.ArgumentParser()
parser.add_argument("--load-date", required=True)
args = parser.parse_args()

load_date = datetime.strptime(args.load_date, "%Y-%m-%d").date()
start_date = load_date - timedelta(days=3)


def sink_has_data(path):
    try:
        return spark.read.parquet(path).limit(1).count() > 0
    except Exception:
        return False


sink_path = "s3a://de-course/raw/orders"

if sink_has_data(sink_path):
    where = f"""
    WHERE order_created_at >= '{start_date}'::timestamp
      AND order_created_at < '{load_date}'::timestamp
    """
else:
    where = ""

query = f"""
    SELECT order_id,
           customer_id,
           order_created_at,
           status,
           total_amount
    FROM public.orders
    {where}
"""

df = spark.read.format("jdbc").option("query", query).options(**jdbc).load()

df = df.withColumn("order_created_dt", F.to_date("order_created_at"))

# partitionOverwriteMode=dynamic нужен, чтобы overwrite перезаписал только партиции
# из окна загрузки. Без него overwrite удалил бы все старые партиции вне окна.
df.write.format("parquet").mode("overwrite").partitionBy("order_created_dt").save(sink_path)

spark.stop()
