import os

from pyspark.sql import SparkSession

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

sink_path = "s3a://de-course/raw/customers"

query = """
    SELECT customer_id,
           registered_at,
           city,
           acquisition_channel
    FROM public.customers
"""

df = spark.read.format("jdbc").option("query", query).options(**jdbc).load()

# where не нужен: справочник маленький, поэтому каждый раз загружаем его целиком.
# partitionBy не нужен: таблица каждый раз перезаписывается полностью, делить ее на партиции незачем.
# Условие про изменения за 3 дня здесь не применяется: мы не берем окно, а перечитываем всю таблицу,
# поэтому любые изменения в любых строках попадут в приемник.
# sink_has_data не нужен: нет выбора между полной и инкрементной загрузкой, загрузка всегда полная.
df.write.format("parquet").mode("overwrite").save(sink_path)

spark.stop()
