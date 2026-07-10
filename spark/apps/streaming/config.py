from pyspark.sql import SparkSession


def get_spark_session():

    spark = (
        SparkSession.builder \
        .appName("PredictiveMaintenanceStreaming") \
        .master("spark://spark-master:7077") \
        .config("spark.sql.shuffle.partitions", "4") \
        .config("spark.sql.session.timeZone", "UTC") \
        .config("spark.streaming.stopGracefullyOnShutdown", "true") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        # We will add additional configs here later
        # MinIO
        # PostgreSQL
        # ClickHouse
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark