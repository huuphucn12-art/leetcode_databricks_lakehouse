from utility.stg_runner import StgRunner


def aggregate_data(runner: StgRunner):
    df_contest = runner.extract_data_from_silver("contest")


    df_aggregate = df_contest.select(
        "contest_id", "contest_title", "start_time", "questions"
    )
    return df_aggregate


def process_stg_contest_information(runner: StgRunner):
    runner.logger.info(f"Starting process {runner.dataset_name}")

    print(f"   --- Aggregate {runner.dataset_name} data ---")
    df_aggregate = aggregate_data(runner)

    print(f"   --- Incremental load {runner.dataset_name} data into Gold layer ---")
    status = runner.load_data_into_gold(df_aggregate, key="contest_id", mode="merge")

    runner.logger.info(f"Summary: numOutputRows={runner.get_num_ouput_rows(status)}\n")