from src.utility.config import SILVER_DIR,GOLD_DIR
from delta.tables import DeltaTable

path_silver_quest_infor = f"{SILVER_DIR}quest_infor"
path_gold_dim_question = f"{GOLD_DIR}dim_question"


def extract_quest_infor_data_from_silver(spark):
    delta_quest_infor = DeltaTable.forPath(spark, path_silver_quest_infor)
    version_latest = delta_quest_infor.history(1).select("version").collect()[0][0]

    df = (
        spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", version_latest)
        .load(path_silver_quest_infor)
    )
    return df


def aggregate_dim_question_data(df_silver_quest_infor):
    df_dim_question = df_silver_quest_infor.select(
        "question_id",
        "question_frontend_id",
        "question_title",
        "question_title_slug",
        "category_title",
        "difficulty",
    )
    return df_dim_question


def load_dim_question_data_into_gold(spark, df_dim_question):
    try:
        delta_gold_quest_infor = DeltaTable.forPath(spark, path_gold_dim_question)
        (
            delta_gold_quest_infor.alias("target")
            .merge(
                source=df_dim_question.alias("source"),
                condition="target.question_id = source.question_id",
            )
            .whenNotMatchedInsert(
                values={
                    "question_id": "source.question_id",
                    "question_frontend_id": "source.question_frontend_id",
                    "question_title": "source.question_title",
                    "question_title_slug": "source.question_title_slug",
                    "category_title": "source.category_title",
                    "difficulty": "source.difficulty",
                }
            )
            .execute()
        )
        return True
    except Exception as e:
        print(e)
        return False


def process_stg_question_information(spark):
    print("   --- Extract Question Information data from Silver layer ---")
    df_silver_quest_infor = extract_quest_infor_data_from_silver(spark)

    print("   --- Aggregate Question Information data ---")
    df_update_quest_infor = aggregate_dim_question_data(df_silver_quest_infor)

    print("   --- Full load Question Information data into Gold layer ---")
    is_write = load_dim_question_data_into_gold(spark, df_update_quest_infor)

    if is_write:
        print(
            " ===== Successfully load Question Information data into Gold layer =====\n"
        )
    else:
        print(
            "       !!! Get error while merging Question Information data into Gold layer"
        )
