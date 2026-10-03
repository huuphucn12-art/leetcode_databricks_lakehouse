from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    DateType,
    BooleanType,
)
from src.config import GOLD_DIR, CATALOG_NAME

path_dim_daily = f"{GOLD_DIR}dim_daily"


def init_gold_dim_daily(spark):
    try:
        # Define schema
        dim_daily_schema = StructType(
            [
                StructField("question_id", IntegerType(), True),
                StructField("question_title", StringType(), True),
                StructField("date", DateType(), True),
                StructField("difficulty", StringType(), True),
                StructField("is_daily", BooleanType(), False),
            ]
        )

        # Create Dataframe
        dim_daily = spark.createDataFrame(data=[], schema=dim_daily_schema)

        # Write Dataframe
        dim_daily.write.format("delta").mode("overwrite").save(path_dim_daily)

        # Create View
        spark.sql(
            f"CREATE OR REPLACE VIEW {CATALOG_NAME}.gold.dim_daily AS SELECT * FROM delta.`{path_dim_daily}`"
        )
        print("   --- Create dim daily successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create dim daily")
        print(e)
