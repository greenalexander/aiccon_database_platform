"""Write a summary of a dbt run to the GitHub Actions job summary.

Reads dbt's target/run_results.json and writes Markdown: the target and
duration, a table of node counts by type and status, and one row for each
node that did not succeed (warnings included). Inside a workflow run it
appends to the file named by GITHUB_STEP_SUMMARY, which GitHub shows on the
run's summary page; anywhere else it prints to the terminal.

Usage:
    python .github/scripts/dbt_summary.py [path/to/run_results.json]

Always exits 0: the dbt step itself is what fails the run.
"""

import json
import os
import sys
from collections import Counter
from pathlib import Path

DEFAULT_PATH = Path("dbt/target/run_results.json")
SUCCEEDED = {"success", "pass"}          # models and seeds; tests
STATUS_ORDER = ["success", "pass", "warn", "fail", "error", "skipped"]
MAX_MESSAGE = 300


def node_parts(unique_id: str) -> tuple[str, str]:
    """Return (type, name) from a unique_id such as model.aiccon.fact_labour
    or test.aiccon.not_null_fact_labour_value.3f2a1b (tests end in a hash)."""
    parts = unique_id.split(".")
    node_type = parts[0]
    name = parts[2] if len(parts) > 2 else unique_id
    return node_type, name


def cell(text) -> str:
    """Make a value safe for one Markdown table cell."""
    if text is None:
        return ""
    text = " ".join(str(text).split())   # newlines and runs of spaces
    if len(text) > MAX_MESSAGE:
        text = text[:MAX_MESSAGE] + "..."
    return text.replace("|", "\\|")


def summarise(data: dict) -> list[str]:
    results = data.get("results", [])
    target = (data.get("args") or {}).get("target") or "default"
    elapsed = data.get("elapsed_time")
    duration = f" in {elapsed:.0f} s" if isinstance(elapsed, (int, float)) else ""
    lines = [f"Target `{target}`: {len(results)} nodes{duration}.", ""]

    counts = Counter((node_parts(r["unique_id"])[0], r["status"]) for r in results)
    types = sorted({t for t, _ in counts})
    present = {s for _, s in counts}
    statuses = [s for s in STATUS_ORDER if s in present] + sorted(present - set(STATUS_ORDER))

    if types:
        lines.append("| Type | " + " | ".join(statuses) + " |")
        lines.append("|---" * (len(statuses) + 1) + "|")
        for t in types:
            row = [str(counts.get((t, s), "")) for s in statuses]
            lines.append(f"| {t} | " + " | ".join(row) + " |")
        lines.append("")

    problems = [r for r in results if r["status"] not in SUCCEEDED]
    if not problems:
        lines.append("Every node succeeded.")
        return lines

    # Causes before consequences: errors and failures, then the nodes they
    # skipped, then warnings.
    severity = {"error": 0, "fail": 1, "skipped": 2, "warn": 3}
    problems.sort(key=lambda r: (severity.get(r["status"], 4), r["unique_id"]))
    lines += [
        f"### {len(problems)} nodes did not succeed",
        "",
        "| Node | Type | Status | Failing rows | Message |",
        "|---|---|---|---|---|",
    ]
    for r in problems:
        node_type, name = node_parts(r["unique_id"])
        lines.append(
            f"| `{cell(name)}` | {node_type} | {r['status']} "
            f"| {cell(r.get('failures'))} | {cell(r.get('message'))} |"
        )
    return lines


def main(argv: list[str]) -> int:
    path = Path(argv[1]) if len(argv) > 1 else DEFAULT_PATH
    lines = ["## dbt build", ""]
    if path.exists():
        lines += summarise(json.loads(path.read_text(encoding="utf-8")))
    else:
        lines.append(
            f"No `{path}` found: dbt stopped before running any node, for "
            "example on a connection or compilation error. See the step's log."
        )
    text = "\n".join(lines) + "\n"

    summary_file = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary_file:
        with open(summary_file, "a", encoding="utf-8") as f:
            f.write(text)
    else:
        print(text)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
