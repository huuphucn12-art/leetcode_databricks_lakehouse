import pytest
from samples.landing_file import get_folder_landing


FOLDER_LANDING_CASES = [
    ("bronze", "contest"),
    ("bronze", "question_daily"),
    ("bronze", "question_topic"),
    ("bronze", "question_information"),
    ("bronze", "submission"),
    ("silver", "contest"),
    ("silver", "question_daily"),
    ("silver", "question_topic"),
    ("silver", "question_information"),
    ("silver", "submission"),
    ("gold", "dim_contest"),
    ("gold", "dim_submission"),
    ("gold", "dim_topic"),
    ("gold", "dim_daily"),
    ("gold", "dim_question"),
]
FOLDER_QUARANTINE_CASES = [
    ("silver", "contest"),
    ("silver", "question_daily"),
    ("silver", "question_topic"),
    ("silver", "question_information"),
    ("silver", "submission")
]


@pytest.mark.parametrize(("schema_name", "folder_name"), FOLDER_LANDING_CASES)
def test_folder_landing_file(schema_name, folder_name, catalog, bronze, silver, gold, storage):
    schemas = {"bronze": bronze, "silver": silver, "gold": gold}
    result, message = get_folder_landing(
        catalog, schemas[schema_name], storage, folder_name
    )
    assert result, message


@pytest.mark.parametrize(("schema_name", "folder_name"), FOLDER_QUARANTINE_CASES)
def test_folder_quarantine_file(schema_name, folder_name, catalog, quarantine):
    result, message = get_folder_landing(
        catalog, schema_name, quarantine, folder_name
    )
    assert result, message