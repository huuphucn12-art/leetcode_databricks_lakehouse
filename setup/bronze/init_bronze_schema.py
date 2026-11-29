import logging

from databricks.sdk.runtime import spark
from pyspark.sql.types import StructType
from utils import *
from .schema_contest_information import contest_schema
from .schema_question_daily import quest_daily_schema
from .schema_question_information import quest_infor_schema
from .schema_question_topic import quest_topic_schema
from .schema_submission_information import submission_schema


def init_dataframe_in_bronze_layer(
    spark,
    catalog: str,
    bronze_schema: str,
    volume: str,
    name: str,
    dataframe_schema: StructType,
    logger: logging.Logger,
) -> None:
    landing = get_landing(catalog, bronze_schema, volume)
    path = str(landing / name)
    logger.info(f"Creating bronze dataset {name} at {path}")

    try:
        dataframe = spark.createDataFrame(data=[], schema=dataframe_schema)
        dataframe.write.format("delta").mode("append").save(path)
        spark.sql(
            f"ALTER TABLE delta.`{path}` "
            "SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )
    except Exception:
        logger.error(f"Failed to create bronze dataset {name} at {path}")
        raise

    logger.info(f"Created bronze dataset {name} successfully")


def main() -> None:
    args = parse_args()
    logger = get_logger(__name__)
    datasets = (
        ("quest_infor", quest_infor_schema),
        ("quest_topic", quest_topic_schema),
        ("contest", contest_schema),
        ("quest_daily", quest_daily_schema),
        ("submission", submission_schema),
    )

    logger.info(
        f"Starting bronze initialization: catalog={args.catalog}, schema={args.bronze}, volume={args.volume}"
    )
    for name, dataframe_schema in datasets:
        init_dataframe_in_bronze_layer(
            spark=spark,
            catalog=args.catalog,
            bronze_schema=args.bronze,
            volume=args.volume,
            name=name,
            dataframe_schema=dataframe_schema,
            logger=logger,
        )
    logger.info(f"Bronze initialization completed: datasets={len(datasets)}")


if __name__ == "__main__":
    main()
