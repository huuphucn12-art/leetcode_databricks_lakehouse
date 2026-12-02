from utility.stg_runner import StgRunner


def aggregate_data(runner: StgRunner):
    df_quest_daily = runner.extract_data_from_silver("question_daily")

    df_aggregate = df_quest_daily.select("question_id","date")
    return df_aggregate 

def process_stg_question_daily(runner: StgRunner):
    runner.logger.info(f"Starting process {runner.dataset_name}")

    print(f"   --- Aggregate {runner.dataset_name} data ---")
    df_aggregate = aggregate_data(runner)

    print(f"   --- Incremental load {runner.dataset_name} data into Gold layer ---")
    status = runner.load_data_into_gold(df_aggregate, key="date", mode="merge")

    runner.logger.info(f"Summary: numOutputRows={runner.get_num_ouput_rows(status)}\n")