import time
from utility.args import parse_args
from utility.logs import get_logger
from utility.connection import get_connection_for_pipeline

from .mart_sub_contest import process_stg_mart_sub_contest
from .mart_sub_daily import process_stg_mart_sub_daily
from .mart_sub_diff import process_stg_mart_sub_diff
from .mart_sub_topic import process_stg_mart_sub_topic


def main():
    args = parse_args()
    logger = get_logger("aggregate_data")
    connection = get_connection_for_pipeline(args)
    
    workflow_started = time.perf_counter()

    mart_datasets = [
        ("mart_submission_contest", process_stg_mart_sub_contest),
        ("mart_submission_topic", process_stg_mart_sub_topic),
        ("mart_submission_difficulty", process_stg_mart_sub_diff),
        ("mart_submission_daily", process_stg_mart_sub_daily)
    ]

    logger.info("Starting silver to gold workflow\n")

    for dataset_name, processing in mart_datasets:
        processing(connection,logger)

    logger.info(
        f"Silver to Gold workflow finished: duration_seconds={time.perf_counter() - workflow_started:.2f}\n"
    )


if __name__ == "__main__":
    main()
