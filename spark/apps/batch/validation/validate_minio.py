from config import get_spark_session

spark = get_spark_session()

df = spark.range(10)

df.write.mode("overwrite").parquet(
    "s3a://warehouse/test_parquet"
)

print("Finished")

spark.stop()