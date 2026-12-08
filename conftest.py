"""Pytest bootstrap: make the src-layout package importable without an editable install.

The project documents ``PYTHONPATH=src python3 -m unittest``; this conftest keeps
plain ``pytest`` runs working from the repository root as well.
"""

from __future__ import annotations

import sys
from pathlib import Path

SRC = Path(__file__).resolve().parent / "src"
if SRC.is_dir() and str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))
