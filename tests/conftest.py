"""Make the src-layout package importable when it is not installed.

The CI job installs the package with `pip install -e .`, but running the
suite straight from a fresh checkout should work too.
"""

import sys
from pathlib import Path

SRC = Path(__file__).resolve().parent.parent / "src"

if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))
