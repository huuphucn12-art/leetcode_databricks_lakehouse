import pytest
from samples.landing_file import get_folder_landing


FOLDER_CASES = [
    ("bronze", "contest"),
    ("bronze", "quest_daily"),
    ("bronze", "quest_topic"),
    ("bronze", "quest_infor"),
    ("bronze", "submission"),
    ("silver", "contest"),
    ("silver", "quest_daily"),
    ("silver", "quest_topic"),
    ("silver", "quest_infor"),
    ("silver", "submission"),
    ("gold", "dim_contest"),
    ("gold", "dim_submission"),
    ("gold", "dim_topic"),
    ("gold", "dim_daily"),
    ("gold", "dim_question"),
]


@pytest.mark.parametrize(("schema_name", "folder_name"), FOLDER_CASES)
def test_folder_landing_file(schema_name, folder_name, catalog, bronze, silver, gold, volume):
    schemas = {"bronze": bronze, "silver": silver, "gold": gold}
    result, message = get_folder_landing(
        catalog, schemas[schema_name], volume, folder_name
    )
    assert result, message
