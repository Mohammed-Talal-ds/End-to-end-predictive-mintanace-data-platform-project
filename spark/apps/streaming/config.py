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
        .config("spark.driver.extraClassPath", "/opt/spark/jars/*")
        .config("spark.executor.extraClassPath", "/opt/spark/jars/*")\
        .config(
            "spark.sql.catalog.pm_catalog",
            "org.apache.iceberg.spark.SparkCatalog"
        )\
        .config(
            "spark.sql.catalog.pm_catalog.type",
            "hadoop"
        )\
        .config(
            "spark.sql.catalog.pm_catalog.warehouse",
            "s3a://warehouse/iceberg/"
        )\

        .config(
            "spark.hadoop.fs.s3a.endpoint",
            "http://minio:9000"
        )\
        .config(
            "spark.hadoop.fs.s3a.access.key",
            "minioadmin"
        )\
        .config(
            "spark.hadoop.fs.s3a.secret.key",
            "minioadmin123"
        )\
        .config(
            "spark.hadoop.fs.s3a.path.style.access",
            "true"
        )\
        .config(
            "spark.hadoop.fs.s3a.connection.ssl.enabled",
            "false"
        )\
        .config(
            "spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem"
        )\
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark