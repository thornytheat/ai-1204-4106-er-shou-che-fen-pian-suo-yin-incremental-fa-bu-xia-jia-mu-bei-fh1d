"""Pytest bootstrap: make the src/ layout importable without an editable install.

The project is zero-third-party-dependency and documents ``PYTHONPATH=src`` for unittest; this
conftest keeps ``pytest`` working from the repository root under the same condition.
"""

from __future__ import annotations

import sys
from pathlib import Path

SRC_DIR = Path(__file__).resolve().parent / "src"
if SRC_DIR.is_dir() and str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))
