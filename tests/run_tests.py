import sys
import pytest
sys.dont_write_bytecode = True

def main():
    test_dir = sys.argv[1] if len(sys.argv) > 1 else "."
    exit_code = pytest.main([test_dir, "-v", "-p", "no:cacheprovider"])
    if exit_code != 0:
        sys.exit(exit_code)
if __name__ == "__main__":
    main()
