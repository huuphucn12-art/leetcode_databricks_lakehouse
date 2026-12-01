import argparse

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", type=str, required=True)
    parser.add_argument("--bronze", type=str, required=True)
    parser.add_argument("--silver", type=str, required=True)
    parser.add_argument("--gold", type=str, required=True)
    parser.add_argument("--storage", type=str, required=True)
    parser.add_argument("--quarantine", type=str, required=True)
    return parser.parse_args()
