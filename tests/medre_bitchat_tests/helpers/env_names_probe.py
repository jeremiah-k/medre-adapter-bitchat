"""Probe subprocess: writes the sorted names of its environment.

Only the names reach the file, never any value.
"""

from __future__ import annotations

import os
import sys


def main() -> None:
    with open(sys.argv[1], "w", encoding="utf-8") as handle:
        handle.write("\n".join(sorted(os.environ)) + "\n")


if __name__ == "__main__":
    main()
