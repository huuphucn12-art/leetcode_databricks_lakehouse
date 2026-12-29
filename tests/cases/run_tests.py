import argparse
import sys
import pytest
from pathlib import Path
from secret_manager.create_update_leetcode_cookies import process_secrets_in_catalog

sys.dont_write_bytecode = True


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", type=str, required=True)
    parser.add_argument("--bronze", type=str, required=True)
    parser.add_argument("--silver", type=str, required=True)
    parser.add_argument("--gold", type=str, required=True)
    parser.add_argument("--storage", type=str, required=True)
    parser.add_argument("--quarantine", type=str, required=True)

    args = parser.parse_args()

    test_dir = Path(__file__).resolve().parent
    exit_code = pytest.main(
        [
            str(test_dir),
            "-v",
            "-p",
            "no:cacheprovider",
            "--catalog",
            args.catalog,
            "--bronze",
            args.bronze,
            "--silver",
            args.silver,
            "--gold",
            args.gold,
            "--storage",
            args.storage,
            "--quarantine",
            args.quarantine,
        ]
    )
    if exit_code != 0:
        process_secrets_in_catalog() # Update secrets 
        sys.exit(exit_code)


if __name__ == "__main__":
    main()
