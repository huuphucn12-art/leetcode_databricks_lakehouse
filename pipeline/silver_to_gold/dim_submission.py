from utility.stg_runner import StgRunner


def aggregate_data(runner: StgRunner):
    dim_question_path = runner.get_dir(runner.args.catalog, runner.args.gold, runner.args.storage, "dim_question")
    df_dim_question = runner.spark.read.format("delta").load(dim_question_path)

    df_silver_submission = runner.extract_data_from_silver("submission")

    df_aggregate = df_silver_submission.alias("s").join(df_dim_question.alias("q"),"question_title_slug","left")\
                            .select("s.sub_id", "q.question_id", 
                                   "s.sub_date", "s.timestamp",
                                   "s.status_display", "s.language",
                                   "s.runtime_ms", "s.memory_mb")

    return df_aggregate


def process_stg_submission_information(runner):
    runner.logger.info(f"Starting process {runner.dataset_name}")

    print(f"   --- Aggregate {runner.dataset_name} data ---")
    df_aggregate = aggregate_data(runner)

    print(f"   --- Incremental load {runner.dataset_name} data into Gold layer ---")
    status = runner.load_data_into_gold(df_aggregate, key="sub_id", mode="merge")

    runner.logger.info(f"Summary: numOutputRows={runner.get_num_ouput_rows(status)}\n")