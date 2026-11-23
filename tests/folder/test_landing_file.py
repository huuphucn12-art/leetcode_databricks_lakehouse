import pytest
from tests.folder.landing_file import *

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

@pytest.mark.parametrize(("schema","folder_name"),FOLDER_CASES)
def test_folder_landing_file(schema, folder_name):
    result, message = get_folder_landing(schema,folder_name)
    assert result, message
