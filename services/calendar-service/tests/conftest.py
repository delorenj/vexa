import sys
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [
    str(REPO_ROOT / "services" / "calendar-service"),
    str(REPO_ROOT / "services" / "meeting-api"),
    str(REPO_ROOT / "libs" / "admin-models"),
]
