from config import get_spark_session
from postgres.reader import PostgresReader


def main():

    spark = get_spark_session()

    reader = PostgresReader(spark)

    tables = [
        "machines",
        "telemetry",
        "maint",
        "failures"
    ]

    for table in tables:

        print("=" * 60)
        print(f"Reading table: {table}")

        df = reader.read_table(table)

        df.printSchema()

        df.show(5, truncate=False)

        print(f"Row Count: {df.count()}")

    spark.stop()


if __name__ == "__main__":
    main()