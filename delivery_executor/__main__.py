"""Allow ``python -m delivery_executor`` (same as ``-m delivery_executor.cli``)."""

import sys

from .cli import main

if __name__ == "__main__":
    sys.exit(main())
