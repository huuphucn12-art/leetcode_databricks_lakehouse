from databricks.sdk.runtime import spark

from utility.args import parse_args
from utility.logs import get_logger, get_path

from .schema_contest import contest_schema
from .schema_question_daily import question_daily_schema
from .schema_question_information import question_information_schema
from .schema_question_topic import question_topic_schema
from .schema_submission import submission_schema


def init_dataframe_in_bronze_layer(logger, dataset_name, dataset_schema, path) -> None:
    try:
        df = spark.createDataFrame(data=[], schema=dataset_schema)
        df.write.format("delta").mode("append").option("mergeSchema", "true").save(path)
        spark.sql(
            f"ALTER TABLE delta.`{path}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
        spark.sql(f"ALTER TABLE delta.`{path}` CLUSTER BY AUTO;")
        logger.info(f"Created bronze dataset {dataset_name} successfully\n")
    except Exception as e:
        raise Exception(
            f"Failed to create bronze dataset {dataset_name} at {path}\n{e}"
        )


def main() -> None:
    args = parse_args()
    logger = get_logger("init_bronze")
    storage_path = get_path(args.catalog, args.bronze, args.storage)

    datasets = [
        ("question_information", question_information_schema),
        ("question_topic", question_topic_schema),
        ("contest", contest_schema),
        ("question_daily", question_daily_schema),
        ("submission", submission_schema),
    ]

    logger.info(
        f"Starting bronze initialization: catalog={args.catalog}, schema={args.bronze}\n"
    )
    for dataset_name, dataframe_schema in datasets:
        storage_data_path = f"{storage_path}/{dataset_name}"
        init_dataframe_in_bronze_layer(
            logger, dataset_name, dataframe_schema, storage_data_path
        )

    logger.info(f"Bronze initialization completed")
