from config import get_spark_session

spark = get_spark_session()

print("=" * 70)
print("Gold Tables")
print("=" * 70)

spark.sql(
    "SHOW TABLES IN pm_catalog.gold"
).show(truncate=False)

tables = [

    "maintenance_summary",

    "failure_summary",

    "model_statistics",
    "component_statistics",
    "machine_health",
    "sensor_statistics",
    "daily_statistics"

]

for table in tables:

    print("=" * 70)

    print(table)

    df = spark.table(
        f"pm_catalog.gold.{table}"
    )

    print("Rows :", df.count())

    df.printSchema()

    df.show(
        truncate=False
    )

spark.stop()