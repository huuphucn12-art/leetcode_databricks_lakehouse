from delta.tables import DeltaTable


def extract_quest_infor_data_from_silver(spark, path_silver):
    delta_quest_infor = DeltaTable.forPath(spark, path_silver)
    version_latest = delta_quest_infor.history(1).select("version").collect()[0][0]

    df = (
        spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", version_latest)
        .load(path_silver)
    )
    return df


def aggregate_dim_question_data(df_silver_quest_infor):
    df_final = df_silver_quest_infor.select(
        "question_id",
        "question_frontend_id",
        "question_title",
        "question_title_slug",
        "category_title",
        "difficulty",
    )
    return df_final


def load_dim_question_data_into_gold(spark, df_agg_quest_infor, path_gold):
    try:
        delta_gold_quest_infor = DeltaTable.forPath(spark, path_gold)
        (
            delta_gold_quest_infor.alias("target")
            .merge(
                source=df_agg_quest_infor.alias("source"),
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
    except:
        return False


def process_stg_question_information(spark, path_silver, path_gold):
    print("   --- Extract Question Information data from Silver layer ---")
    df_silver_quest_infor = extract_quest_infor_data_from_silver(spark, path_silver)

    print("   --- Aggregate Question Information data ---")
    df_agg_quest_infor = aggregate_dim_question_data(df_silver_quest_infor)

    print("   --- Full load Question Information data into Gold layer ---")
    is_write = load_dim_question_data_into_gold(spark, df_agg_quest_infor, path_gold)

    if is_write:
        print(" ===== Successfully load Question Information data into Gold layer =====\n")
    else:
        print(" !!! Get error while merging Question Information data into Gold layer\n")

