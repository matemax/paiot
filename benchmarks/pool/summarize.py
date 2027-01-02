"""Summarize experimental JSONL with medians and observed ranges."""

import argparse
from collections import defaultdict
import json
from pathlib import Path
from statistics import median

def grouped(path, columns):
    """Read the JSONL file and group its rows by the requested columns."""
    groups = defaultdict(list)
    for line in path.read_text().splitlines():
        row = json.loads(line)
        if row.get("experiment") == "wakeup_probe":
            row["probe"] = "queued" if "p50_next_job_us" in row else "sparse"
        groups[tuple(row.get(col) for col in columns)].append(row)
    return groups


def table(groups, group_labels, columns):
    """Print a Markdown table of group labels and numeric summaries."""
    headers = [*group_labels, "n", *(label for _, label in columns)]
    print("| " + " | ".join(headers) + " |")
    print("| " + " | ".join("---" for _ in headers) + " |")
    for group, rows in sorted(groups.items(), key=lambda item: tuple(map(str, item[0]))):
        cells = [str(x) for x in group] + [str(len(rows))]
        for name, _ in columns:
            values = [row[name] for row in rows if name in row]
            if values:
                cells.append(f"{median(values):.1f} [{min(values):.1f}–{max(values):.1f}]")
            else:
                cells.append("—")
        print("| " + " | ".join(cells) + " |")
    print()


def main(directory):
    """Read JSONL from directory and print the available benchmark tables."""
    for suite in ("screen", "confirm"):
        path = directory / f"{suite}.jsonl"
        if path.exists() and path.stat().st_size:
            print(f"## {suite}\n")
            table(grouped(path, ("workload", "workers", "variant")), ("Load", "Workers", "Build"),
                  (("items_s", "Calls/s"), ("cpu_us_item", "CPU µs/call"),
                   ("p50_start_us", "Start p50 µs"), ("p99_start_us", "Start p99 µs"),
                   ("p99_us", "Delivery p99 µs"), ("workers_used", "Workers used")))
    path = directory / "diagnostics.jsonl"
    if path.exists() and path.stat().st_size:
        print("## diagnostics\n")
        groups = grouped(path, ("experiment", "variant", "workers", "explicit_context", "probe"))
        for experiment in ("wakeup_probe", "callback_registration"):
            table({key[1:]: rows for key, rows in groups.items() if key[0] == experiment},
                  ("Build", "Workers", "Explicit context", "Probe"),
                  (("asleep_before_run", "Sleeping"), ("workers_used", "Used"),
                   ("voluntary_switches_item", "Voluntary switches/call"),
                   ("cpu_us_item", "CPU µs/call"), ("p50_start_us", "Start p50 µs"),
                   ("p99_start_us", "Start p99 µs"), ("p50_next_job_us", "Next job p50 µs"),
                   ("p99_next_job_us", "Next job p99 µs"),
                   ("registration_cpu_ns", "Registration CPU ns/call")))
    path = directory / "grouped.jsonl"
    if path.exists() and path.stat().st_size:
        print("## grouped\n")
        table(grouped(path, ("group_size", "workers")), ("Calls per job", "Workers"),
              (("items_s", "Calls/s"), ("cpu_us_item", "CPU µs/call"),
               ("voluntary_switches_item", "Voluntary switches/call")))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", nargs="?", type=Path, default=Path.cwd())
    main(parser.parse_args().directory)
