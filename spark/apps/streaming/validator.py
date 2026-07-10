from pyspark.sql import DataFrame
from pyspark.sql.functions import col


REQUIRED_COLUMNS = [

    "timestamp",
    "machine_id",
    "volt",
    "rotate",
    "pressure",
    "vibration"

]


def validate_stream(df: DataFrame):

    valid = df

    for column in REQUIRED_COLUMNS:
        valid = valid.filter(col(column).isNotNull())

    valid = (

        valid

        .filter(col("volt") >= 0)

        .filter(col("rotate") >= 0)

        .filter(col("pressure") >= 0)

        .filter(col("vibration") >= 0)

    )

    return valid