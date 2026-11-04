from pyspark.sql.types import StructType,StructField,LongType,IntegerType,DateType,StringType,DoubleType
from src.config import GOLD_DIR, CATALOG_NAME, GOLD_SCHEMA

path_dim_submission = f"{GOLD_DIR}dim_submission"


def init_gold_dim_submission(spark):
    try:
        dim_submission_schema = StructType(
            [
                StructField("sub_id", LongType(), True),
                StructField("question_id", IntegerType(), True),
                StructField("sub_date", DateType(), True),
                StructField("timestamp", StringType(), True),
                StructField("status_display", StringType(), True),
                StructField("language", StringType(), True),
                StructField("runtime_ms", IntegerType(), True),
                StructField("memory_mb", DoubleType(), True),
            ]
        )
        dim_submission = spark.createDataFrame(data=[], schema=dim_submission_schema)
        dim_submission.write.format("delta").save(path_dim_submission)
        spark.sql(
            f"CREATE OR REPLACE VIEW {CATALOG_NAME}.{GOLD_SCHEMA}.dim_submission AS SELECT * FROM delta.`{path_dim_submission}`"
        )
        print("   --- Create dim submission successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create dim submission")
        print(str(e).split("JVM stacktrace:")[0])

