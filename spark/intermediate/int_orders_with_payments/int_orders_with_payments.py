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

parser = argparse.ArgumentParser()
parser.add_argument("--load-date", required=True)
args = parser.parse_args()

load_date = datetime.strptime(args.load_date, "%Y-%m-%d").date()
start_date = load_date - timedelta(days=3)

stg_orders_path = "s3a://de-course/staging/stg_orders"
stg_payments_path = "s3a://de-course/staging/stg_payments"
sink_path = "s3a://de-course/intermediate/int_orders_with_payments"

df_orders = (
    spark.read.parquet(stg_orders_path)
    .filter((F.col("order_date") >= start_date) & (F.col("order_date") < load_date))
)

df_payments = (
    spark.read.parquet(stg_payments_path)
    .filter(
        ((F.col("paid_dt") >= start_date) & (F.col("paid_dt") < load_date))
        | F.col("paid_dt").isNull()
    )
)

is_success = (F.col("payment_status") == "success") & (~F.col("is_refund"))

df_order_payments = df_payments.groupBy("order_id").agg(
    F.count(F.when(is_success, 1)).alias("successful_payments_count"),
    F.coalesce(F.sum(F.when(is_success, F.col("amount"))), F.lit(0)).alias("paid_amount"),
    F.coalesce(-F.sum(F.when(F.col("is_refund"), F.col("amount"))), F.lit(0)).alias("refunded_amount"),
    F.min(F.when(is_success, F.col("paid_at"))).alias("first_paid_at"),
    F.count(F.when(F.col("payment_status") == "success", 1)).alias("success_operations_count"),
    F.count(F.when(F.col("payment_status") == "failed", 1)).alias("failed_operations_count"),
    F.count(F.when(F.col("payment_status") == "pending", 1)).alias("pending_operations_count"),
)

successful_payments_count = F.coalesce(F.col("p.successful_payments_count"), F.lit(0))
paid_amount = F.coalesce(F.col("p.paid_amount"), F.lit(0))
refunded_amount = F.coalesce(F.col("p.refunded_amount"), F.lit(0))

df_int = (
    df_orders.alias("o")
    .join(df_order_payments.alias("p"), on=F.col("p.order_id") == F.col("o.order_id"), how="left")
    .select(
        F.col("o.order_id"),
        F.col("o.customer_id"),
        F.col("o.ordered_at"),
        F.col("o.order_date"),
        F.col("o.order_status"),
        F.col("o.order_amount"),
        F.col("o.is_test_order"),
        successful_payments_count.alias("successful_payments_count"),
        paid_amount.alias("paid_amount"),
        refunded_amount.alias("refunded_amount"),
        (paid_amount - refunded_amount).alias("net_paid_amount"),
        F.col("p.first_paid_at"),
        ((F.col("o.order_status") == "paid") & (successful_payments_count > 0)).alias("is_confirmed"),
        F.coalesce(F.col("p.success_operations_count"), F.lit(0)).alias("success_operations_count"),
        F.coalesce(F.col("p.failed_operations_count"), F.lit(0)).alias("failed_operations_count"),
        F.coalesce(F.col("p.pending_operations_count"), F.lit(0)).alias("pending_operations_count"),
    )
)

df_int.write.format("parquet").mode("overwrite").partitionBy("order_date").save(sink_path)

spark.stop()
