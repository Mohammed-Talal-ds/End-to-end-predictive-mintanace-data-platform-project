from config import get_spark_session

spark = get_spark_session()

print("=" * 60)

print("Silver Tables")

spark.sql(
    "SHOW TABLES IN pm_catalog.silver"
).show()

print("=" * 60)

print("Row Count")

df = spark.table(
    "pm_catalog.silver.predictive_maintenance"
)

print(df.count())

print("=" * 60)

print("Schema")

df.printSchema()

print("=" * 60)

print("Sample")

df.show(
    10,
    truncate=False,
)

print("=" * 60)
print("Maintenance Component Counts")

(
    df.groupBy("failure_type")
    .count()
    .orderBy("count", ascending=False) # Optional: sorts from highest to lowest
    .show(truncate=False)
)

# print("=" * 60)

# print("Quarantine")

# spark.table(
#     "pm_catalog.silver.quarantine"
# ).show(
#     10,
#     truncate=False,
# )

spark.stop()