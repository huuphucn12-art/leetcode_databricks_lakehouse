from utility.stg_runner import StgRunner
from pyspark.sql.functions import col, explode

def aggregate_data(runner : StgRunner):
    df_quest_topic = runner.extract_data_from_silver("question_topic")
    df_aggregate = df_quest_topic.withColumn("topic_tag",explode(col("topic_tag"))).select("question_id","topic_tag")
    return df_aggregate


def process_stg_question_topic(runner: StgRunner):
    runner.logger.info(f"Starting process {runner.dataset_name}")

    print(f"   --- Aggregate {runner.dataset_name} data ---")
    df_aggregate = aggregate_data(runner)

    print(f"   --- Incremental load {runner.dataset_name} data into Gold layer ---")
    status = runner.load_data_into_gold(df_aggregate, key="", mode="write")

    runner.logger.info(f"Summary: numOutputRows={runner.get_num_ouput_rows(status)}\n")