import json
from pathlib import Path


def set_commit_times(root: Path, timestamp: str) -> None:
    """Set the preparation and publication times of all commits in a test table."""
    log = root / "_timeseries_log"
    for version in range(1, int((log / "CURRENT").read_text()) + 1):
        path = log / f"{version:010}.json"
        commit = json.loads(path.read_text())
        commit["timestamp"] = timestamp
        path.write_text(json.dumps(commit))
        if version > 1:
            (log / f"{version:010}.published").write_text(timestamp)
