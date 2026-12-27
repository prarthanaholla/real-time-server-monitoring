"""Compare network and disk alert rules by injecting faults into the dataset.

The dataset has no record of real incidents, so this adds known ones: for a while,
one server's network or disk readings are pushed to around 0.8-2 times the limit.
Each rule is then scored on how many faults it catches and how often it flags
windows in the original data.
"""
import argparse

import numpy as np
import pandas as pd

from monitoring_pipeline import config
from monitoring_pipeline.producer import load_dataset

READING_SECONDS = 5
READINGS = config.WINDOW_SECONDS // READING_SECONDS
STEP = config.SLIDE_SECONDS // READING_SECONDS


def high_counts(high):
    """Count high readings in each full window. `high` is time x server."""
    windows = np.lib.stride_tricks.sliding_window_view(high, READINGS, axis=0)[::STEP]
    return windows.sum(axis=-1)


def inject(values, limit, readings, count, rng):
    """Return a copy with `count` faults, at most one per server and time slot."""
    values = values.copy()
    slot = readings + 2 * READINGS  # keeps faults from sharing a window
    times, servers = values.shape
    slots = rng.choice((times // slot) * servers, size=count, replace=False)
    faults = []
    for number in slots:
        row, server = divmod(number, servers)
        start = row * slot + READINGS + rng.integers(0, STEP)
        values[start:start + readings, server] = limit * rng.uniform(0.8, 2.0, readings)
        faults.append((start, server))
    return values, faults


def caught(counts, faults, readings, needed):
    """Share of faults with an alert in a window that overlaps the fault."""
    hits = 0
    for start, server in faults:
        first = max(0, -(-(start - READINGS + 1) // STEP))
        last = (start + readings - 1) // STEP
        hits += (counts[first:last + 1, server] >= needed).any()
    return hits / len(faults)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--faults", type=int, default=200, help="faults per test (default: 200)")
    parser.add_argument("--seed", type=int, default=1)
    args = parser.parse_args()
    df, limits = load_dataset(config.DATASET_PATH), config.load_thresholds()
    metrics = {"net_in": limits["net_in_threshold"], "disk_io": limits["disk_io_threshold"]}
    grids = {m: df.pivot(index="ts", columns="server_id", values=m).to_numpy() for m in metrics}
    original = {m: high_counts(grids[m] > metrics[m]) for m in metrics}

    durations = (15, 30, 60)
    rows = []
    for needed in range(1, READINGS):
        flagged = (original["net_in"] >= needed) | (original["disk_io"] >= needed)
        row = {"high readings needed": f"{needed} of {READINGS}",
               "windows flagged": f"{flagged.mean():.1%}"}
        for seconds in durations:
            readings, scores = seconds // READING_SECONDS, []
            for metric, limit in metrics.items():
                rng = np.random.default_rng(args.seed)
                values, faults = inject(grids[metric], limit, readings, args.faults, rng)
                scores.append(caught(high_counts(values > limit), faults, readings, needed))
            row[f"{seconds}s faults caught"] = f"{np.mean(scores):.0%}"
        rows.append(row)
    print(pd.DataFrame(rows).to_string(index=False))
    print("\n'1 of 6' is the old rule: alert on the highest reading in the window.")


if __name__ == "__main__":
    main()
