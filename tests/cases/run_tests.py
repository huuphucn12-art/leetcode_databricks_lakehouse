import argparse
import sys
import pytest
from pathlib import Path

sys.dont_write_bytecode = True


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", type=str, required=True)
    parser.add_argument("--bronze", type=str, required=True)
    parser.add_argument("--silver", type=str, required=True)
    parser.add_argument("--gold", type=str, required=True)
    parser.add_argument("--volume", type=str, required=True)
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
            "--volume",
            args.volume,
        ]
    )
    if exit_code != 0:
        sys.exit(exit_code)


if __name__ == "__main__":
    main()
