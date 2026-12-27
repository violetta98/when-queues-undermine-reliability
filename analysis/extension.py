#!/usr/bin/env python3
"""Section 5.8 of the paper: the arms of versions 1.2, 1.3 and 1.4.

Blocks run on EC2 after the main matrix: three-node clusters (RabbitMQ
quorum queues, Kafka RF 3), the same clusters with a 450 MiB RabbitMQ memory
watermark and with one node killed and restarted during the slowdown, a
prefetch of 4 x workers, and variable arrivals (version 1.2); the drop-head
limit sized from Equation 5 with a margin, and R-C5 and R-C11 under a tenfold
slowdown they were not sized for (version 1.3); R-C13 at tenfold and under
swings of the arrival rate with a 330 s period, the limit sized by the lowest
rate, and a TTL of 58 s added to the drop-head limit (version 1.4).
For each configuration this prints and writes the medians over its replicates
and, for the prefetch arms, the worst case predicted by Equation 5.

    python3 analysis/extension.py                      # runs-ext/, work-ext/
    python3 analysis/extension.py --runs DIR --work DIR

Output: data/tables/table_rev12.csv and, for the RabbitMQ cluster arms,
data/tables/table_rev12_cluster_nodes.csv (peak disk and memory per node).
"""

import argparse
import csv
import gzip
import json
import statistics as st
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "data" / "tables"

ARMS = [
    "R-C1-quorum-cluster", "R-C5-quorum-cluster",
    "K-C1-rf3-cluster", "K-C4-rf3-cluster",
    "R-C1-quorum-cluster-mem", "R-C5-quorum-cluster-mem",
    "R-C5-quorum-cluster-kill", "K-C4-rf3-cluster-kill",
    "R-C11-prefetch4", "R-C11-prefetch4-eq4", "R-C12-prefetch4",
    "R-C2-variable", "R-C5-variable", "R-C11-variable", "R-C12-variable",
    "R-C13-maxlen-eq5", "R-C13-variable", "R-C5-overload", "R-C11-overload",
    "R-C13-overload", "R-C13-slowswing", "R-C13-lmin-slowswing",
    "R-C14-ttl-drop", "R-C14-slowswing",
]

# Equation 5 with the constants of Sect. 5.5: arrival rate, measured slowed
# service rate at the fivefold slowdown, deadline. L and P come from each
# run's manifest; for another slowdown factor the measured rate is scaled.
LAMBDA, MU_D, D = 1000.0, 399.0, 60.0


def eq5_worst_time(manifest):
    qa = manifest.get("queue_args") or {}
    L = qa.get("x-max-length")
    if L is None:
        return None
    P = manifest["workload"].get("prefetch", 2 * manifest["workload"]["workers"])
    mu_d = MU_D * 5.0 / float(manifest.get("slowdown_factor", 5.0))
    if qa.get("x-overflow") == "reject-publish":
        return (L + P) / mu_d
    return L / LAMBDA + P / mu_d


def worst_slack(path):
    """Minimum slack to the deadline at completion of a processed message on the
    main queue, in s. Messages the consumer's deadline check discarded also get
    a completion time, but they were not processed, so they are left out."""
    worst, n = None, 0
    with gzip.open(path, "rt") as fh:
        for r in csv.DictReader(fh):
            if r["queue"] != "main" or r["t_done_ns"] in ("", "-1", "0"):
                continue
            if not r["final_state"].startswith("processed"):
                continue
            s = (int(r["deadline_ns"]) - int(r["t_done_ns"])) / 1e9
            n += 1
            worst = s if worst is None or s < worst else worst
    return worst, n


def node_peaks(path):
    """Per node: peak disk use above its start value, peak memory, alarm seconds."""
    out = {}
    with open(path) as fh:
        for r in csv.DictReader(fh):
            n = out.setdefault(r["node"], {"free0": None, "disk": 0.0, "mem": 0.0,
                                           "disk_alarm_s": 0, "mem_alarm_s": 0})
            free, mem = int(r["disk_free"]), int(r["mem_used"])
            if free >= 0:
                n["free0"] = free if n["free0"] is None else n["free0"]
                n["disk"] = max(n["disk"], (n["free0"] - free) / 2 ** 20)
            n["mem"] = max(n["mem"], mem / 2 ** 20)
            n["disk_alarm_s"] += int(r["disk_alarm"] == "1")
            n["mem_alarm_s"] += int(r["mem_alarm"] == "1")
    return out


def med(v):
    v = [x for x in v if x is not None]
    return st.median(v) if v else None


def rng(v):
    v = [x for x in v if x is not None]
    return (min(v), max(v)) if v else (None, None)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs", default=str(ROOT / "runs-ext"))
    ap.add_argument("--work", default=str(ROOT / "work-ext"))
    args = ap.parse_args()
    runs, work = Path(args.runs), Path(args.work)

    rows = [["config", "runs", "on_time_pct", "useful_loss_pct", "useful_loss_min",
             "useful_loss_max", "dead_work_pct", "refused_pct", "shed_pct",
             "consumer_discard_pct", "purges", "time_to_alarm_s", "alarm_seconds", "nbr_confirm_p99_baseline_ms",
             "nbr_confirm_p99_slow_ms", "worst_slack_s", "worst_slack_min_s", "worst_slack_max_s",
             "eq5_worst_slack_s", "backlog_at_slow_end"]]
    disk_rows = [["run_id", "node", "peak_disk_use_mib", "peak_memory_mib",
                  "disk_alarm_samples", "memory_alarm_samples"]]
    for arm in ARMS:
        ids = sorted(p.name for p in work.glob(f"{arm}_f*_s360_A_r*")
                     if (p / "summary.json").exists())
        if not ids:
            continue
        S, slacks, pred = [], [], None
        for rid in ids:
            s = json.loads((work / rid / "summary.json").read_text())
            m = json.loads((work / rid / "manifest.json").read_text())
            S.append(s)
            msg = runs / f"{rid}.messages.csv.gz"
            slacks.append(worst_slack(msg)[0] if msg.exists() else None)
            t = eq5_worst_time(m)
            # Only the limits sized from Equations 4 and 5 (R-C11, R-C12, R-C13)
            # are predictions of Equation 5; R-C2 and R-C5 use mu_d * D and a TTL,
            # R-C14 adds a TTL, and R-C13-lmin is sized by the lowest rate, for
            # which Equation 5 at the mean rate is not the prediction.
            if (t is not None and arm.startswith(("R-C11", "R-C12", "R-C13"))
                    and arm != "R-C13-lmin-slowswing"):
                pred = D - t
            nodes = work / rid / "cluster_nodes.csv"
            if nodes.exists():
                for node, p in sorted(node_peaks(nodes).items()):
                    disk_rows.append([rid, node, f"{p['disk']:.0f}", f"{p['mem']:.0f}",
                                      p["disk_alarm_s"], p["mem_alarm_s"]])

        def r(key):
            return [100 * x["ratios"].get(key, 0.0) for x in S]

        ul = r("useful_loss")
        rows.append([
            arm, len(S), f"{med(r('processed_useful')):.2f}", f"{med(ul):.2f}",
            f"{min(ul):.2f}", f"{max(ul):.2f}", f"{med(r('dead_work')):.2f}",
            f"{med(r('nacked')):.2f}", f"{med(r('shed')):.2f}",
            f"{med(r('consumer_expired')):.2f}",
            med([x.get("purges") or 0 for x in S]),
            med([x.get("time_to_alarm_s") for x in S]),
            med([x.get("alarm_seconds_total") or 0 for x in S]),
            med([x["neighbour"]["confirm_latency"]["baseline"]["p99_ms"]
                 for x in S if x.get("neighbour")]),
            med([x["neighbour"]["confirm_latency"]["slow"]["p99_ms"]
                 for x in S if x.get("neighbour")]),
            f"{med(slacks):+.3f}" if med(slacks) is not None else "",
            f"{rng(slacks)[0]:+.3f}" if rng(slacks)[0] is not None else "",
            f"{rng(slacks)[1]:+.3f}" if rng(slacks)[1] is not None else "",
            f"{pred:+.3f}" if pred is not None else "",
            med([x.get("backlog_at_slow_end") for x in S]),
        ])

    OUT.mkdir(parents=True, exist_ok=True)
    with (OUT / "table_rev12.csv").open("w", newline="") as fh:
        csv.writer(fh).writerows(rows)
    if len(disk_rows) > 1:
        with (OUT / "table_rev12_cluster_nodes.csv").open("w", newline="") as fh:
            csv.writer(fh).writerows(disk_rows)
    w = [max(len(str(c)) for c in col) for col in zip(*rows)]
    for row in rows:
        print("  ".join(str(c).rjust(n) for c, n in zip(row, w)))
    for row in disk_rows:
        print("  ".join(str(c) for c in row))


if __name__ == "__main__":
    main()
