from pyspark.sql.types import (
    StructType,
    StructField,
    LongType,
    IntegerType,
    DateType,
    StringType,
)
from src.config import GOLD_DIR, CATALOG_NAME

path_fact_submission = f"{GOLD_DIR}fact_submission"


def init_gold_fact_submission(spark):
    try:
        # Define schema
        fact_submission_schema = StructType(
            [
                StructField("sub_id", LongType(), True),
                StructField("question_id", IntegerType(), True),
                StructField("sub_date", DateType(), True),
                StructField("timestamp", StringType(), True),
                StructField("status_display", StringType(), True),
                StructField("language", StringType(), True),
                StructField("runtime", StringType(), True),
                StructField("memory", StringType(), True),
                StructField("code", StringType(), True),
            ]
        )

        # Create Dataframe
        fact_submission = spark.createDataFrame(data=[], schema=fact_submission_schema)

        # Write Dataframe
        fact_submission.write.format("delta").save(path_fact_submission)

        # Create View
        spark.sql(
            f"CREATE OR REPLACE VIEW {CATALOG_NAME}.gold.fact_submission AS SELECT * FROM delta.`{path_fact_submission}`"
        )
        print("   --- Create fact submission successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create fact submission")
        print(e)
