from pyspark.sql.types import StructType, StructField, IntegerType, StringType, LongType
from src.config import GOLD_DIR, CATALOG_NAME

path_dim_question = f"{GOLD_DIR}dim_question"


def init_gold_dim_question(spark):
    try:
        # Define schema
        dim_question_schema = StructType(
            [
                StructField("question_id", IntegerType(), True),
                StructField("question_frontend_id", IntegerType(), True),
                StructField("question_title", StringType(), True),
                StructField("category_title", StringType(), True),
                StructField("difficulty", StringType(), True),
                StructField("likes", LongType(), True),
                StructField("dislikes", LongType(), True),
                StructField("total_accepted", LongType(), True),
                StructField("total_submitted", LongType(), True),
            ]
        )

        # Create Dataframe
        dim_question = spark.createDataFrame(data=[], schema=dim_question_schema)

        # Write Dataframe
        dim_question.write.format("delta").mode("append").save(path_dim_question)

        # Create View
        spark.sql(
            f"CREATE OR REPLACE VIEW {CATALOG_NAME}.gold.dim_question AS SELECT * FROM delta.`{path_dim_question}`"
        )
        print("   --- Create dim question successfully ---")
    except Exception as e:
        print("      !!! Error: Get error while create dim question")
        print(e)
