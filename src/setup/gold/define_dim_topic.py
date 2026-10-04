from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    ArrayType,
)
from src.config import GOLD_DIR, CATALOG_NAME, GOLD_SCHEMA

path_dim_topic = f"{GOLD_DIR}dim_topic"


def init_gold_dim_topic(spark):
    try:
        # Define schema
        dim_topic_schema = StructType(
            [
                StructField("question_id", IntegerType(), True),
                StructField("topic_tag", ArrayType(StringType()), True),
            ]
        )

        # Create Dataframe
        dim_topic = spark.createDataFrame(data=[], schema=dim_topic_schema)

        # Write Dataframe
        dim_topic.write.format("delta").mode("overwrite").save(path_dim_topic)

        # Create View
        spark.sql(
            f"CREATE OR REPLACE VIEW {CATALOG_NAME}.{GOLD_SCHEMA}.dim_topic AS SELECT * FROM delta.`{path_dim_topic}`"
        )
        print("   --- Create dim topic successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create dim topic")
        print(str(e).split("JVM stacktrace:")[0])
