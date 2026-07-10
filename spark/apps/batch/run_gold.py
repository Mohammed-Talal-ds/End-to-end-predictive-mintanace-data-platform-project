from config import get_spark_session

from gold.gold_pipeline import GoldPipeline
from gold.clickhouse.loader import GoldLoader

spark = get_spark_session()

pipeline = GoldPipeline(spark)

pipeline.run()
loader = GoldLoader(spark)

loader.run()

spark.stop()
