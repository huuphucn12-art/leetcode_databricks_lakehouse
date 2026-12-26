import time
from utility.args import parse_args
from utility.logs import get_logger,get_path
from utility.times import is_valid_weekend

from .utils import create_leetcode_session, get_fetching_type
from .api_contest_information import process_rtb_contest_information
from .api_question_daily import process_rtb_daily_question
from .api_question_information import process_rtb_question_information
from .api_question_topic import process_rtb_question_topic
from .api_submission_information import process_rtb_submission_information


def main():
    args = parse_args()
    logger = get_logger("load_data")
    storage_path = get_path(args.catalog, args.bronze, args.storage)
    session = create_leetcode_session(args.catalog, args.bronze)
    workflow_started = time.perf_counter()

    datasets = [
        ("question_information", process_rtb_question_information, "weekly"),
        ("question_topic", process_rtb_question_topic, "weekly"),
        ("contest", process_rtb_contest_information, "weekly"),
        ("question_daily", process_rtb_daily_question, "daily"),
        ("submission", process_rtb_submission_information, "daily"),
    ]

    logger.info("Starting Raw_to_bronze Workflow\n")

    for dataset_name, processing, frequency in datasets:
        if frequency == "weekly" and not is_valid_weekend():
            continue
        storage_data_path = f"{storage_path}/{dataset_name}"
        mode = get_fetching_type(frequency, storage_data_path)
        processing(storage_data_path, logger, session, mode)

    logger.info(
        f"Raw to Bronze workflow finished: datasets={len(datasets)}, duration_seconds={time.perf_counter() - workflow_started:.2f}\n"
    )
