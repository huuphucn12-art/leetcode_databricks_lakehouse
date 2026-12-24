from utility.args import parse_args
from utility.logs import get_logger

from .quarantine_summary import process_stg_quarantine_summary
from .quarantine_details import process_stg_quarantine_detail


def get_path(catalog: str, schema: str, volume: str) -> str:
    return f"/Volumes/{catalog}/{schema}/{volume}"


def main():
    args = parse_args()
    logger = get_logger("quarantine_data")

    bronze_storage_path = get_path(args.catalog, args.bronze, args.storage)
    silver_storage_path = get_path(args.catalog, args.silver, args.storage)
    silver_quarantine_path = get_path(args.catalog, args.silver, args.quarantine)
    gold_quarantine_path = get_path(args.catalog, args.gold, args.quarantine)

    datasets = [
        ("submission","daily"),
        ("contest","weekly"),
        ("question_information","weekly"),
        ("question_topic","weekly"),
        ("question_daily","daily"),
    ]
    paths = [
        bronze_storage_path,
        silver_storage_path,
        silver_quarantine_path,
        gold_quarantine_path,
    ]


    logger.info("Starting process quarantine data\n")

    num_summary = process_stg_quarantine_summary(datasets, paths)
    num_detail = process_stg_quarantine_detail(datasets,paths)

    logger.info(f"Quarantine process finished: summary = {num_summary} | detail = {num_detail}")
