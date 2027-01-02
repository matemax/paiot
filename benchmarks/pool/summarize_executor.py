"""Print per-case medians and ranges for one or more run_matrix JSONL files."""
import argparse
from collections import defaultdict
import json
from pathlib import Path
from statistics import median

COLUMNS = ("items_s", "cpu_pct_one_core", "cpu_us_item", "p99_start_us", "p99_us", "drain_cpu_us_task")


def describe(rows, column):
    """Return the median and range of a numeric column across the supplied rows."""
    values = [row[column] for row in rows if row.get(column) is not None]
    if not values:
        return "—"
    return f"{median(values):.1f} [{min(values):.1f}–{max(values):.1f}]"


def summarize(files):
    """Read the JSONL files and print a Markdown summary for every case."""
    groups = defaultdict(list)
    for path in files:
        for line in path.read_text().splitlines():
            row = json.loads(line)
            key = row["workload"], row["loop"], row["workers"], row["variant"]
            groups[key].append(row)

    labels = [
        "Workload", "Loop", "Workers", "Variant", "Runs", "Tasks/s",
        "CPU % of one core", "CPU µs/task", "Submit p99 µs", "Delivery p99 µs", "Drain CPU µs/task",
    ]
    print("| " + " | ".join(labels) + " |")
    print("| " + " | ".join("---" for _ in labels) + " |")
    for key, rows in sorted(groups.items()):
        cells = [*map(str, key), str(len(rows)), *(describe(rows, column) for column in COLUMNS)]
        print("| " + " | ".join(cells) + " |")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("files", nargs="+", type=Path)
    summarize(parser.parse_args().files)
