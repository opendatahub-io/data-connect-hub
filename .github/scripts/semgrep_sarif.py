"""Honor Semgrep's inline suppressions when uploading to GitHub code scanning."""

import json
import sys
from pathlib import Path


def filter_inline_suppressions(report):
    """Remove only active in-source suppressions; retain all other report data."""
    removed = 0
    for run in report["runs"]:
        kept = []
        for result in run["results"]:
            suppressed = any(
                suppression.get("kind") == "inSource"
                and suppression.get("status") in (None, "accepted")
                for suppression in result.get("suppressions", [])
            )
            if suppressed:
                removed += 1
            else:
                kept.append(result)
        run["results"] = kept
    return removed


if __name__ == "__main__":
    source, destination = map(Path, sys.argv[1:])
    report = json.loads(source.read_text())
    removed = filter_inline_suppressions(report)
    destination.write_text(json.dumps(report) + "\n")
    print(f"Omitted {removed} inline-suppressed results from GitHub SARIF upload")
