import time
from databricks.sdk.runtime import spark

from utility.args import *
from utility.logs import *
from utility.times import is_valid_weekend
from utility.bts_runner import BtsRunner

from .api_contest_information import process_bts_contest_information
from .api_question_daily import process_bts_daily_question
from .api_question_information import process_bts_question_information
from .api_question_topic import process_bts_question_topic
from .api_submission_information import process_bts_submission_information


def main():
    args = parse_args()
    logger = get_logger("transform_data")
    
    workflow_started = time.perf_counter()
    datasets = (
        ("question_information", process_bts_question_information, "weekly"),
        ("question_topic", process_bts_question_topic, "weekly"),
        ("contest", process_bts_contest_information, "weekly"),
        ("question_daily", process_bts_daily_question, "daily"),
        ("submission", process_bts_submission_information, "daily"),
    )

    logger.info("Starting bronze to silver workflow\n")

    for dataset_name, process_bronze_to_silver_dataset, frequency in datasets:
        runner = BtsRunner(spark, logger, args, dataset_name)
        if frequency == "weekly" and not is_valid_weekend():
            continue
        process_bronze_to_silver_dataset(runner)

    logger.info(
        f"Bronze to Silver workflow finished: datasets={len(datasets)}, duration_seconds={time.perf_counter() - workflow_started:.2f}\n"
    )


if __name__ == "__main__":
    main()
