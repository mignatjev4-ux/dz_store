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


sink_path = "s3a://de-course/raw/payments"

if sink_has_data(sink_path):
    where = f"""
    WHERE (paid_at >= '{start_date}'::timestamp
           AND paid_at < '{load_date}'::timestamp)
       OR paid_at IS NULL
    """
else:
    where = ""

query = f"""
    SELECT payment_id,
           order_id,
           paid_at,
           payment_status,
           amount
    FROM public.payments
    {where}
"""

df = spark.read.format("jdbc").option("query", query).options(**jdbc).load()

# Строки с paid_at IS NULL получат paid_dt = NULL и попадут в партицию __HIVE_DEFAULT_PARTITION__.
df = df.withColumn("paid_dt", F.to_date("paid_at"))

# partitionOverwriteMode=dynamic нужен по той же причине, что и в orders: перезаписываются только
# партиции окна и партиция с pending-платежами, остальные партиции остаются без изменений.
df.write.format("parquet").mode("overwrite").partitionBy("paid_dt").save(sink_path)

spark.stop()
