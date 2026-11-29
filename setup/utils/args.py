import argparse
from pathlib import Path


def get_landing(catalog: str, schema: str, volume: str) -> str:
    return Path(f"/Volumes/{catalog}/{schema}/{volume}")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", type=str, required=True)
    parser.add_argument("--bronze", type=str, required=True)
    parser.add_argument("--silver", type=str, required= True)
    parser.add_argument("--gold", type=str, required=True)
    parser.add_argument("--volume", type=str, required=True)
    return parser.parse_args()

