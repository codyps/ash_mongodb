"""Compare two benchmark directories, optionally failing on MongoDB regressions."""
import argparse
import csv
from pathlib import Path


def read(root, suite):
    with (root / f"{suite}.csv").open() as file:
        results = {}
        for row in csv.DictReader(file):
            key = (row["operation"], row.get("adapter", "MongoDB"))
            if key in results:
                raise ValueError(f"duplicate {suite} {key}")
            if key[1] == "MongoDB" and any(int(row.get(k, 0)) for k in ("errors", "missing_increments")):
                raise ValueError(f"incorrect MongoDB results for {key}")
            results[key] = row
        if not results:
            raise ValueError(f"empty {suite}")
        return results


def compare(before, after, threshold):
    failed = False
    print("suite,operation,adapter,metric,before,after,change_pct")
    for suite in ("serial", "native", "clients"):
        old, new = read(before, suite), read(after, suite)
        if old.keys() != new.keys():
            raise ValueError(f"workloads differ for {suite}")
        for key, previous in old.items():
            current = new[key]
            for field in ("samples", "clients", "rows", "array_width"):
                if previous.get(field) != current.get(field):
                    raise ValueError(f"different {field} for {key}")
            metrics = ["p50_us", "p95_us"]
            if suite == "clients":
                metrics.append("effective_ops_per_second")
            for metric in metrics:
                a, b = int(previous[metric]), int(current[metric])
                change = 100 * (b - a) / a
                print(suite, *key, metric, a, b, f"{change:+.1f}", sep=",")
                regression = -change if metric == "effective_ops_per_second" else change
                if key[1] == "MongoDB" and threshold is not None and regression > threshold:
                    failed = True
    return int(failed)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    parser.add_argument("--fail-above", type=float, help="maximum MongoDB regression percent")
    args = parser.parse_args()
    raise SystemExit(compare(args.before, args.after, args.fail_above))
