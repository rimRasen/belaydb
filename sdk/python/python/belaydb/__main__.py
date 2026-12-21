"""The ``belaydb`` command, also as ``python -m belaydb``."""

import sys

from belaydb import _native


def main() -> int:
    return _native.cli_main(["belaydb", *sys.argv[1:]])


if __name__ == "__main__":
    sys.exit(main())
