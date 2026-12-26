#!/usr/bin/env python3
"""Extract the series behind Figures 3, 5 and 6 into data/figdata.json.

    python3 analysis/figdata.py                # reads runs-aws/, writes data/figdata.json

The per-message records are 1.2 GB, so the three figures that need them are
drawn from a small extract that is committed with the repository:

  backlog   queue depth per second, operator purges and alarm onsets for
            replicate 1 of R1, R2, R12 and R4 (Figure 3)
  kafka     log start, end and committed offsets of partition 0 for replicate 1
            of K2 (Figure 5)
  slack     cumulative share of deliveries by slack to the deadline, pooled
            over the three runs of R3, R11 and R12, on a 2 ms grid from
            -0.9 s to +0.45 s; queue under test only (Figure 6)

Needs numpy and pandas (requirements.txt).
"""

import argparse
import csv
import io
import json
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent


def timeline(runs, run_id):
    lines = (runs / f"{run_id}.timeline.csv").read_text().split("\n")
    events = [json.loads(l.split("EVENTS_JSON:", 1)[1]) for l in lines if l.startswith("# EVENTS_JSON:")][0]
    rows = list(csv.DictReader(io.StringIO("\n".join(l for l in lines if l and not l.startswith("#")))))
    return rows, events


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs", type=Path, default=ROOT / "runs-aws")
    ap.add_argument("--out", type=Path, default=ROOT / "data" / "figdata.json")
    args = ap.parse_args()
    out = {}

    backlog = {}
    for cfg in ["R-C1-unbounded", "R-C2-maxlen-drophead", "R-C12-maxlen-correct-wide", "R-C4-ttl"]:
        rows, events = timeline(args.runs, cfg + "_f5_s360_A_r1")
        xs, ys = [], []
        for r in rows:
            depth = r.get("queue_depth")
            if depth in (None, "") or float(depth) < 0:
                continue
            xs.append(round(float(r["elapsed_s"]), 3))
            ys.append(int(float(depth)))
        backlog[cfg] = {
            "x": xs, "y": ys,
            "purge": [[round(e["elapsed_s"], 3), e.get("depth_before", 0)]
                      for e in events if e.get("event") == "operator.purge"],
            "alarm_on": [round(e["elapsed_s"], 3) for e in events if e.get("event") == "broker.alarm_on"],
        }
    out["backlog"] = backlog

    rows, _ = timeline(args.runs, "K-C2-short-retention_f5_s360_A_r1")
    pts = [(float(r["elapsed_s"]), r.get("kafka_log_start_p0"), r.get("kafka_end_p0"), r.get("kafka_committed_p0"))
           for r in rows]
    pts = [p for p in pts if p[1] not in (None, "") and p[2] not in (None, "")]
    out["kafka"] = {
        "x": [round(p[0], 3) for p in pts],
        "start": [int(float(p[1])) for p in pts],
        "end": [int(float(p[2])) for p in pts],
        "com": [int(float(p[3])) if p[3] not in (None, "") else -1 for p in pts],
    }

    grid = np.round(np.arange(-0.9, 0.4505, 0.002), 3)
    slack = {}
    for cfg in ["R-C3-reject-publish", "R-C11-reject-correct", "R-C12-maxlen-correct-wide"]:
        vals = []
        for path in sorted(args.runs.glob(f"{cfg}_f5_s360_A_r*.messages.csv.gz")):
            df = pd.read_csv(path, usecols=["queue", "deadline_ns", "t_done_ns"])
            m = df[(df["queue"] == "main") & df["t_done_ns"].notna() & (df["t_done_ns"] > 0)]
            vals.append(((m["deadline_ns"] - m["t_done_ns"]) / 1e9).to_numpy())
        v = np.sort(np.concatenate(vals))
        slack[cfg] = {"n": int(len(v)),
                      "cdf": [round(float(np.searchsorted(v, g, side="left") / len(v) * 100), 4) for g in grid]}
    out["slack"] = {"grid": [float(g) for g in grid], "cfg": slack}

    args.out.write_text(json.dumps(out, separators=(",", ":")))
    print("wrote", args.out, {k: v["n"] for k, v in slack.items()})


if __name__ == "__main__":
    main()
