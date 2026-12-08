from pyspark.sql.types import StructType, StructField, StringType, ArrayType, MapType,IntegerType


dim_contest_schema = StructType(
    [
        StructField("contest_id", StringType(), True),
        StructField("contest_title", StringType(), True),
        StructField("start_time", StringType(), True),
        StructField(
            "questions",
            ArrayType(MapType(StringType(), IntegerType(), True)),
            True,
        ),
    ]
)