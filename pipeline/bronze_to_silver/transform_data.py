import time
from utility.args import parse_args
from utility.logs import get_logger, get_path
from utility.times import is_valid_weekend

from .api_contest_information import process_bts_contest_information
from .api_question_daily import process_bts_daily_question
from .api_question_information import process_bts_question_information
from .api_question_topic import process_bts_question_topic
from .api_submission_information import process_bts_submission_information


def main():
    args = parse_args()
    logger = get_logger("transform_data")
    bronze_storage_path = get_path(args.catalog, args.bronze, args.storage)
    silver_storage_path = get_path(args.catalog, args.silver, args.storage)
    silver_quarantine_path = get_path(args.catalog, args.silver, args.quarantine)

    workflow_started = time.perf_counter()
    datasets = (
        ("question_information", process_bts_question_information, "weekly"),
        ("question_topic", process_bts_question_topic, "weekly"),
        ("contest", process_bts_contest_information, "weekly"),
        ("question_daily", process_bts_daily_question, "daily"),
        ("submission", process_bts_submission_information, "daily"),
    )

    logger.info("Starting bronze to silver workflow\n")

    for dataset_name, processing, frequency in datasets:
        if frequency == "weekly" and not is_valid_weekend():
            continue
        paths = {
            "bronze_storage_data_path": f"{bronze_storage_path}/{dataset_name}",
            "silver_storage_data_path": f"{silver_storage_path}/{dataset_name}",
            "silver_quarantine_data_path": f"{silver_quarantine_path}/{dataset_name}",
        }
        processing(paths, logger)

    logger.info(
        f"Bronze to Silver workflow finished: datasets={len(datasets)}, duration_seconds={time.perf_counter() - workflow_started:.2f}\n"
    )