from airflow import DAG
from airflow.operators.bash import BashOperator

from datetime import datetime, timedelta


default_args = {

    "owner": "mohammed",

    "retries": 2,

    "retry_delay": timedelta(minutes=5),


    "email": ["mmoedsh@gmail.com"],

    "email_on_failure": False,

    "email_on_retry": False,

}


with DAG(

    dag_id="predictive_maintenance_pipeline",

    description="Daily Predictive Maintenance Batch Pipeline",

    start_date=datetime(2026, 1, 1),

    schedule="@daily",

    catchup=False,

    default_args=default_args,

    tags=[
        "predictive-maintenance",
        "batch",
        "iceberg",
        "spark",
    ],

) as dag:

    bronze = BashOperator(

        task_id="bronze_pipeline",

        bash_command="""
docker exec spark-master \
/opt/spark/bin/spark-submit \
--conf spark.jars.ivy=/tmp/.ivy2 \
--packages \
org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,\
org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.4.3,\
org.apache.hadoop:hadoop-aws:3.3.4,\
org.postgresql:postgresql:42.6.0 \
/opt/spark/apps/batch/run_bronze.py
""",

    )

    silver = BashOperator(

        task_id="silver_pipeline",

        bash_command="""
docker exec spark-master \
/opt/spark/bin/spark-submit \
--conf spark.jars.ivy=/tmp/.ivy2 \
--packages \
org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,\
org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.4.3,\
org.apache.hadoop:hadoop-aws:3.3.4,\
org.postgresql:postgresql:42.6.0 \
/opt/spark/apps/batch/run_silver.py
""",

    )

    gold = BashOperator(

        task_id="gold_pipeline",

        bash_command="""
docker exec spark-master \
/opt/spark/bin/spark-submit \
--conf spark.jars.ivy=/tmp/.ivy2 \
--packages \
org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,\
org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.4.3,\
org.apache.hadoop:hadoop-aws:3.3.4,\
org.postgresql:postgresql:42.6.0 \
/opt/spark/apps/batch/run_gold.py
""",

    )

    bronze >> silver >> gold