from src.config import SILVER_DIR, GOLD_DIR

path_silver_quest_infor = f"{SILVER_DIR}quest_infor"
path_gold_dim_question = f"{GOLD_DIR}dim_question"

def extract_quest_infor_data_from_silver(spark):
    df_silver_quest_infor=spark.read.format("delta")\
                                .load(path_silver_quest_infor)
    return df_silver_quest_infor

def aggregate_dim_question_data(df_silver_quest_infor):
    df_dim_question=df_silver_quest_infor.select("question_id",
                                                "question_frontend_id",
                                                "question_title",
                                                "category_title",
                                                "difficulty")
    return df_dim_question

def load_dim_question_data_into_gold(df_dim_question):
    try:
        df_dim_question.write.format("delta").mode("overwrite")\
                            .save(path_gold_dim_question)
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
    is_write = load_dim_question_data_into_gold(df_update_quest_infor)

    if is_write:
        print(
            " ===== Successfully load Question Information data into Gold layer =====\n"
        )
    else:
        print(
            "       !!! Get error while merging Question Information data into Gold layer"
        )
