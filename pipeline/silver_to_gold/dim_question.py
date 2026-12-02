from utility.stg_runner import StgRunner


def aggregate_data(runner: StgRunner):
    df_silver_quest_infor = runner.extract_data_from_silver("question_information")

    df_aggregate = df_silver_quest_infor.select(
        "question_id",
        "question_frontend_id",
        "question_title",
        "question_title_slug",
        "category_title",
        "difficulty",
    )
    return df_aggregate


def process_stg_question_information(runner: StgRunner):
    runner.logger.info(f"Starting process {runner.dataset_name}")

    print(f"   --- Aggregate {runner.dataset_name} data ---")
    df_aggregate = aggregate_data(runner)

    print(f"   --- Incremental load {runner.dataset_name} data into Gold layer ---")
    status = runner.load_data_into_gold(df_aggregate, key="question_id", mode="merge")

    runner.logger.info(f"Summary: numOutputRows={runner.get_num_ouput_rows(status)}\n")