from config import get_spark_session

from silver.silver_pipeline import SilverPipeline


spark = get_spark_session()

pipeline = SilverPipeline(
    spark
)

pipeline.run()

spark.stop()