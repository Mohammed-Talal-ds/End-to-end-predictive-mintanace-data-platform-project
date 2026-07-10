from pyspark.sql.types import (
    StructType,
    StructField,
    TimestampType,
    IntegerType,
    DoubleType
)

telemetry_schema = StructType([

    StructField(
        "timestamp",
        TimestampType(),
        False
    ),

    StructField(
        "machine_id",
        IntegerType(),
        False
    ),

    StructField(
        "volt",
        DoubleType(),
        False
    ),

    StructField(
        "rotate",
        DoubleType(),
        False
    ),

    StructField(
        "pressure",
        DoubleType(),
        False
    ),

    StructField(
        "vibration",
        DoubleType(),
        False
    )

])