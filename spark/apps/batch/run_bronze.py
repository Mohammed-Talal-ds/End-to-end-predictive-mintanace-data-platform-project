from config import get_spark_session
from bronze.bronze_pipeline import BronzePipeline

spark = get_spark_session()

pipeline = BronzePipeline(spark)

pipeline.run()

spark.stop()