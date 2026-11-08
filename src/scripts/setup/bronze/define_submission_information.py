from pyspark.sql.types import StructType, StructField, StringType
from src.utility.config import BRONZE_DIR

path_bronze_submission = f"{BRONZE_DIR}submission"


def init_bronze_submission_information(spark):
    try:
        submission_schema = StructType(
            [
                StructField("id", StringType(), True),
                StructField("titleSlug", StringType(), True),
                StructField("timestamp", StringType(), True),
                StructField("statusDisplay", StringType(), True),
                StructField("lang", StringType(), True),
                StructField("runtime", StringType(), True),
                StructField("memory", StringType(), True),
            ]
        )
        df_submission = spark.createDataFrame(data=[], schema=submission_schema)
        df_submission.write.format("delta").save(path_bronze_submission)
        spark.sql(
            f"ALTER TABLE delta.`{path_bronze_submission}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
        print("   --- Create bronze submission information successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create bronze submission information")
        print(str(e).split("JVM stacktrace:")[0])
