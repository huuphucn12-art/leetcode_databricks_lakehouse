from pyspark.sql.types import StructType, StructField, StringType, ArrayType, MapType,IntegerType
from src.config import GOLD_DIR, CATALOG_NAME, GOLD_SCHEMA

path_dim_contest = f"{GOLD_DIR}dim_contest"


def init_gold_dim_contest(spark):
    try:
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
        dim_contest = spark.createDataFrame(data=[], schema=dim_contest_schema)
        dim_contest.write.format("delta").mode("overwrite").save(path_dim_contest)
        spark.sql(
            f"CREATE OR REPLACE VIEW {CATALOG_NAME}.{GOLD_SCHEMA}.dim_contest AS SELECT * FROM delta.`{path_dim_contest}`"
        )
        print("   --- Create dim contest successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create dim contest")
        print(str(e).split("JVM stacktrace:")[0])
