from pyspark.sql import SparkSession
import os

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")

POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")

POSTGRES_DB = os.getenv("POSTGRES_DB", "predictive_maintenance")

POSTGRES_USER = os.getenv("POSTGRES_USER", "admin")

POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "admin")

POSTGRES_URL = (
    f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
)


LOAD_STRATEGY = {
    "machines": "FULL",
    "telemetry": "INCREMENTAL",
    "maint": "INCREMENTAL",
    "failures": "INCREMENTAL",
}

TIMESTAMP_COLUMNS = {
    "telemetry": "datetime",
    "maint": "datetime",
    "failures": "datetime",
}
def get_spark_session():
    spark = (
        SparkSession.builder
        .appName("PredictiveMaintenanceBatch")
        .master("spark://spark-master:7077")

        # Spark
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")

        # Force Spark to load the JARs we baked into the Docker image
        .config("spark.driver.extraClassPath", "/opt/spark/jars/*")
        .config("spark.executor.extraClassPath", "/opt/spark/jars/*")

        # ============================
        # Iceberg Catalog
        # ============================
        .config("spark.sql.catalog.pm_catalog", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.pm_catalog.type", "hadoop")
        .config("spark.sql.catalog.pm_catalog.warehouse", "s3a://warehouse/iceberg/")

        # ============================
        # MinIO Configuration
        # ============================
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin123")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")

        # Hadoop FileSystem
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")

        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark