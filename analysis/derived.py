#!/usr/bin/env python3
"""Indicators derived from the run summaries: Table A2 and figures quoted in the text.

    python3 analysis/derived.py                # writes data/tables/tableA2_derived.csv

Everything here follows from data/ec2-runs.csv and data/laptop-runs.csv, apart
from the median lateness of dead work, which analysis/per_message.py writes to
data/tables/lateness_ec2.csv. The script prints, in the order of the paper:

  Section 5.1  the 76.4% ceiling of an ideal scheduler and the gap to it
  Section 5.5  the reserve k0 at which the worst case meets the deadline and
               the split of the 0.16 s under reject-publish
  Section 5.7  rank correlation between the testbeds, and K3 and K7, the two
               configurations run on the laptop alone
  Table A2     on-time range over runs, gap to the ceiling, share of
               non-delivery known to the producer, lateness, handler time

Standard library only.
"""

import csv
import statistics as st
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"

ARMS = [
    ("R1", "R-C1-unbounded"), ("R2", "R-C2-maxlen-drophead"),
    ("R3", "R-C3-reject-publish"), ("R4", "R-C4-ttl"), ("R5", "R-C5-combined"),
    ("K1", "K-C1-long-retention"), ("K2", "K-C2-short-retention"),
    ("K4", "K-C4-consumer-deadline"), ("K6", "K-C6-retention-below-D"),
    ("R9", "R-C9-wide-headroom"), ("R11", "R-C11-reject-correct"),
    ("R12", "R-C12-maxlen-correct-wide"),
]
LAPTOP_ONLY = {"K3": "K-C3-lag-backpressure", "K7": "K-C7-retention-bytes"}

LAM, MU, MU_D, D = 1000.0, 2000.0, 400.0, 60.0     # messages/s and seconds
SLOW_S, PUBLISH_S = 360, 660                       # long slowdown


def load(name):
    return list(csv.DictReader(open(DATA / name)))


def pick(rows, config, scenario="A", factor=5.0):
    return [r for r in rows if r["config"] == config and r["scenario"] == scenario
            and float(r["factor"]) == factor]


def share(r, col):
    return 100 * float(r[col]) / float(r["produced"])


def known_to_producer(r):
    """Share of the messages not completed on time that the producer knows of:
    refused by the broker, refused by its own lag check, or shed while blocked."""
    told = float(r["nacked"]) + float(r["rejected_local_bp"]) + float(r["shed"])
    return 100 * told / (float(r["produced"]) - float(r["processed_useful"]))


def ranks(values):
    order = sorted(range(len(values)), key=lambda i: values[i])
    out, i = [0.0] * len(values), 0
    while i < len(order):
        j = i
        while j + 1 < len(order) and values[order[j + 1]] == values[order[i]]:
            j += 1
        for k in range(i, j + 1):
            out[order[k]] = (i + j) / 2 + 1          # average rank for ties
        i = j + 1
    return out


def spearman(a, b):
    ra, rb = ranks(a), ranks(b)
    ma, mb = st.mean(ra), st.mean(rb)
    cov = sum((x - ma) * (y - mb) for x, y in zip(ra, rb))
    return cov / (sum((x - ma) ** 2 for x in ra) * sum((y - mb) ** 2 for y in rb)) ** 0.5


def main():
    ec2, laptop = load("ec2-runs.csv"), load("laptop-runs.csv")

    # Section 5.1. Messages of the first five minutes of the slowdown must
    # complete before it ends; the slowed consumer serves MU_D * SLOW_S by then.
    must_finish = LAM * (SLOW_S - D)
    can_serve = MU_D * SLOW_S
    attempts = LAM * PUBLISH_S
    ceiling = 100 * (attempts - (must_finish - can_serve)) / attempts
    print("Section 5.1")
    print(f"  arrive in the first {SLOW_S - D:.0f} s of the slowdown {must_finish:,.0f}, "
          f"served by its end {can_serve:,.0f}, late under any policy {must_finish - can_serve:,.0f}")
    print(f"  ceiling {ceiling:.1f}% on time, {100 - ceiling:.1f}% late")

    lateness = {r["arm"]: r["median_lateness_s"] for r in load("tables/lateness_ec2.csv")}
    out = [["arm", "on_time_min_pct", "on_time_max_pct", "gap_to_ceiling_points",
            "gap_largest_run_points", "non_delivery_known_to_producer_pct",
            "median_lateness_s", "dead_work_handler_s"]]
    for arm, cfg in ARMS:
        rows = pick(ec2, cfg)
        on = [share(r, "processed_useful") for r in rows]
        out.append([arm, f"{min(on):.2f}", f"{max(on):.2f}", f"{ceiling - st.median(on):.1f}",
                    f"{ceiling - min(on):.1f}", f"{st.median(known_to_producer(r) for r in rows):.0f}",
                    lateness.get(arm, ""),
                    f"{st.median(float(r['dead_work_handler_seconds']) for r in rows):.0f}"])
    path = DATA / "tables" / "tableA2_derived.csv"
    with open(path, "w", newline="") as fh:
        csv.writer(fh).writerows(out)
    print("\nTable A2")
    for row in out:
        print("  " + " ".join(f"{c:>12s}" for c in row[:1]) + " " + " ".join(f"{c:>9s}" for c in row[1:]))

    # Section 5.5
    slack = {(r["arm"], r["testbed"]): float(r["worst_slack_median_s"]) for r in load("tables/table5_slack.csv")}
    s = 100 / MU_D                                    # slowed service time, 0.25 s
    fit = [r for r in load("tables/service_and_fill_ec2.csv") if r["used_in_fit"] == "1"]
    rate = st.median(float(r["fill_rate_per_s"]) for r in fit)
    print("\nSection 5.5")
    for bed in ("ec2", "laptop"):
        print(f"  k0 on {bed}: drop-head {1 - slack[('R12', bed)] / s:.2f}, "
              f"reject-publish {1 - slack[('R11', bed)] / s:.2f}")
    k0 = 1 - slack[("R11", "ec2")] / s
    shortfall = 24000 / rate - 24000 / MU_D
    print(f"  reject-publish reserve {k0 * s:.2f} s = {shortfall:.2f} s from a rate of {rate:.1f}/s, "
          f"{100 * (1 - rate / MU_D):.2f}% below nominal, plus {k0 * s - shortfall:.2f} s of spread")
    print(f"  a 1% error in the rate moves the reject-publish worst case by {0.01 * D:.1f} s; "
          f"under drop-head the same shortfall moves it by {1000 * (200 / rate - 200 / MU_D):.0f} ms")
    print(f"  slack per message between R3 and R11: 1/{300 / (slack[('R11', 'ec2')] - slack[('R3', 'ec2')]):.0f} s")

    # Section 5.7
    print("\nSection 5.7, Spearman rank correlation over the twelve shared configurations")
    for label, fn in (("useful loss", lambda r: float(r["useful_loss_ratio"])),
                      ("on-time share", lambda r: share(r, "processed_useful")),
                      ("dead work", lambda r: float(r["dead_work_ratio"]))):
        a = [st.median(fn(r) for r in pick(laptop, cfg)) for _, cfg in ARMS]
        b = [st.median(fn(r) for r in pick(ec2, cfg)) for _, cfg in ARMS]
        print(f"  {label:14s} {spearman(a, b):.2f}")

    def lap(cfg, col):
        return st.median(share(r, col) for r in pick(laptop, cfg))

    print("  laptop only: K7 useful loss %.2f%% against R2 %.2f%%; K3 refused %.2f%% against R3 %.2f%%" % (
        lap(LAPTOP_ONLY["K7"], "lost_useful"), lap("R-C2-maxlen-drophead", "lost_useful"),
        lap(LAPTOP_ONLY["K3"], "rejected_local_bp"), lap("R-C3-reject-publish", "nacked")))
    print("\nwrote", path)


if __name__ == "__main__":
    main()
