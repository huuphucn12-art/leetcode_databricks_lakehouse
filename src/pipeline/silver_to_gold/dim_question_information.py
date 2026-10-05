from src.config import SILVER_DIR, GOLD_DIR

path_silver = f"{SILVER_DIR}quest_infor"
path_gold = f"{GOLD_DIR}dim_question"

def extract_data_from_silver(spark):
    df_silver_quest_infor=spark.read.format("delta")\
                                .load(f"{SILVER_DIR}quest_infor")
    return df_silver_quest_infor

def aggregate_data(df_silver_quest_infor):
    df_dim_question=df_silver_quest_infor.select("question_id",
                                                "question_frontend_id",
                                                "question_title",
                                                "category_title",
                                                "difficulty")
    return df_dim_question

def load_data_to_gold(df_dim_question):
    try:
        df_dim_question.write.format("delta").mode("overwrite")\
                            .save(path_gold)
        return True
    except:
        return False

def stg_question_information(spark):
    print("   --- Extract Question Information data from Silver layer ---")
    df_silver_quest_infor = extract_data_from_silver(spark)

    print("   --- Aggregate Question Information data ---")
    df_update_quest_info = aggregate_data(df_silver_quest_infor)

    print("   --- Full load Question Information data into Gold layer ---")
    is_write = load_data_to_gold(df_update_quest_info)

    if is_write:
        print(
            " ===== Successfully load Question Information data to the Gold layer =====\n"
        )
    else:
        print(
            "       !!! Get error while merging Question Information data to the Gold layer"
        )
