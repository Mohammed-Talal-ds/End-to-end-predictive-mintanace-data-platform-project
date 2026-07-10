from config import get_spark_session

from postgres.reader import PostgresReader

spark = get_spark_session()

reader = PostgresReader(spark)

df = reader.read_incremental(
    table_name="telemetry",
    timestamp_column="datetime",
    last_loaded_timestamp="2020-01-05 00:00:00"
)

print(df.count())

df.show(5)

spark.stop()