import time
from databricks.sdk.runtime import spark
from databricks.sdk import WorkspaceClient
from databricks import sql

from utility.args import *
from utility.logs import *
from utility.times import is_valid_weekend
from utility.stg_runner import StgRunner

from .dim_contest import process_stg_contest_information
from .dim_daily import process_stg_question_daily
from .dim_question import process_stg_question_information
from .dim_submission import process_stg_submission_information
from .dim_topic import process_stg_question_topic
from .mart_sub_contest import process_stg_mart_sub_contest
from .mart_sub_daily import process_stg_mart_sub_daily
from .mart_sub_diff import process_stg_mart_sub_diff
from .mart_sub_topic import process_stg_mart_sub_topic

def get_connection(args):
    w = WorkspaceClient()
    warehouses = list(w.warehouses.list())

    db_host = w.config.host
    db_http_path = warehouses[0].odbc_params.path
    db_token = w.config.authenticate()["Authorization"].split(" ")[1]

    connection = sql.connect(
        server_hostname=db_host,
        http_path=db_http_path,
        access_token=db_token,
        catalog = args.catalog,
        schema = args.gold,
    )
    return connection

def main():
    args = parse_args()
    logger = get_logger("aggregate_data")
    connection = get_connection(args)
    
    workflow_started = time.perf_counter()
    dim_datasets = (
        ("dim_question", process_stg_question_information, "weekly"),
        ("dim_topic", process_stg_question_topic, "weekly"),
        ("dim_contest", process_stg_contest_information, "weekly"),
        ("dim_daily", process_stg_question_daily, "daily"),
        ("dim_submission", process_stg_submission_information, "daily"),
    )

    mart_datasets = (
        ("mart_submission_contest", process_stg_mart_sub_contest),
        ("mart_submission_topic", process_stg_mart_sub_topic),
        ("mart_submission_difficulty", process_stg_mart_sub_diff),
        ("mart_submission_daily", process_stg_mart_sub_daily)
    )

    logger.info("Starting silver to gold workflow\n")

    for dataset_name, process_silver_to_gold_dataset, frequency in dim_datasets:
        runner = StgRunner(spark, logger, args, dataset_name)
        if frequency == "weekly" and not is_valid_weekend():
            continue
        process_silver_to_gold_dataset(runner)

    for dataset_name, process_silver_to_gold_dataset in mart_datasets:
        process_silver_to_gold_dataset(connection,logger)


    logger.info(
        f"Silver to Gold workflow finished: duration_seconds={time.perf_counter() - workflow_started:.2f}\n"
    )


if __name__ == "__main__":
    main()
