from config import get_spark_session

spark = get_spark_session()

spark.sql("""
INSERT INTO pm_catalog.bronze.test_table
VALUES
(1,'Mohammed'),
(2,'Spark'),
(3,'Iceberg')
""")

spark.sql("""
SELECT *
FROM pm_catalog.bronze.test_table
""").show()

spark.stop()