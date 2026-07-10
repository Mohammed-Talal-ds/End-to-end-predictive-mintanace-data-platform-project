from config import get_spark_session

from postgres.reader import PostgresReader

from bronze.kafka.reader import KafkaReader
from bronze.kafka.parser import KafkaParser
from bronze.kafka.settings import KAFKA_CHECKPOINT_DIR

from pyspark.sql.functions import lit


spark = get_spark_session()

print("=" * 70)
print("BRONZE INGESTION TEST")
print("=" * 70)



# ---------------------------------------------------------
# Bronze Iceberg
# ---------------------------------------------------------

bronze_df = spark.table(
    "pm_catalog.bronze.telemetry"
)

bronze_rows = bronze_df.count()

print(f"Bronze Iceberg rows : {bronze_rows}")

print()

bronze_df.groupBy(
    "source_system"
).count().show()


from pyspark.sql.functions import col

df = spark.table("pm_catalog.bronze.telemetry")

duplicates = (
    df.groupBy("machineID", "datetime")
      .count()
      .filter(col("count") > 1)
)

print("Duplicate business keys:", duplicates.count())

duplicates.orderBy(col("count").desc()).show(20, False)

spark.stop()