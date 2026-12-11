import sys
from databricks.sdk.runtime import spark, dbutils
from pathlib import Path

from utility.args import *
from utility.logs import *

from .schema_contest import contest_schema
from .schema_question_daily import question_daily_schema
from .schema_question_information import question_information_schema
from .schema_question_topic import question_topic_schema
from .schema_submission import submission_schema

def get_dir(catalog: str, schema: str, volume: str) -> str:
    return Path(f"/Volumes/{catalog}/{schema}/{volume}")


def init_dataframe_in_silver_layer(
    spark, logger, dataset_name, schema, storage_path, quarantine_path,key
) -> None: 
    try:
        logger.info(f"Creating silver dataset {dataset_name}")

        df = spark.createDataFrame(data=[], schema=schema)
        df.write.format("delta").mode("append").save(storage_path)
        spark.sql(
            f"ALTER TABLE delta.`{storage_path}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
        spark.sql(
            f"ALTER TABLE delta.`{storage_path}` CLUSTER BY ({key});"
        )
        dbutils.fs.mkdirs(quarantine_path)

        logger.info(f"Created bronze dataset {dataset_name} successfully\n")
    except Exception as e:
        logger.error(f"Failed to create silver dataset {dataset_name} at {storage_path}")
        logger.error(e)
        sys.exit()


def main():
    args = parse_args()
    logger = get_logger("init_silver")
    storage_path = get_dir(args.catalog, args.silver, args.storage)
    quarantine_path = get_dir(args.catalog, args.silver, args.quarantine)

    datasets = (
        ("question_information", question_information_schema,"question_id"),
        ("question_topic", question_topic_schema,"question_id"),
        ("contest", contest_schema,"contest_title_slug"),
        ("question_daily", question_daily_schema, "date"),
        ("submission", submission_schema,"sub_id"),
    )

    logger.info(
        f"Starting silver initialization: catalog={args.catalog}, schema={args.silver}\n"
    )

    for dataset_name, dataset_schema, key in datasets:
        storage_data_path = (storage_path / dataset_name).as_posix()
        quarantine_data_path = (quarantine_path / dataset_name).as_posix()
        init_dataframe_in_silver_layer(
            spark, logger, dataset_name, dataset_schema, storage_data_path, quarantine_data_path, key
        )

    logger.info(f"Silver initialization completed: datasets={len(datasets)}")


if __name__ == "__main__":
    main()
