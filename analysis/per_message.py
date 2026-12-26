#!/usr/bin/env python3
"""Per-message quantities behind Section 5.5, Table A1 and Table A2.

    python3 analysis/per_message.py                      # EC2, reads runs-aws/
    python3 analysis/per_message.py --runs runs-aws --only R-C3

For every EC2 run the script reads <run_id>.messages.csv.gz, keeps the queue
under test ("main") and derives

  * the median service time during the slowdown and before it;
  * the completion rate during the slowdown;
  * the fill-phase regression: time from creation to pickup by a worker against
    the number of messages ahead, for messages created 62-95 s into the run.
    Its slope is the measured slowed service rate used in Equation 5, its
    intercept and residual show that nothing else delays a message;
  * the worst-case slack of a delivery and the lateness of dead work.

Two tables are written:

  data/tables/service_and_fill_ec2.csv   one row per run
  data/tables/lateness_ec2.csv           one row per configuration, long slowdown,
                                         lateness pooled over the three runs

and the figures quoted in Section 5.5 are printed as medians over the runs
marked used_in_fit: RabbitMQ with a fivefold slowdown except R2. The limit of
R2 is reached 40 s into the slowdown and messages dropped at the head never
reach a worker, so its fit would describe the survivors only. Kafka fetches in
batches, which the fit does not model. That leaves 27 runs; the fill columns
of the other rows are kept for completeness and are not used anywhere.

Reading 48 runs takes several minutes. Results are cached per run in
--cache (default .per_message_cache/), so an interrupted call can be repeated.

Needs numpy and pandas (requirements.txt).
"""

import argparse
import csv
import json
import statistics as st
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
TABLES = ROOT / "data" / "tables"

ARMS = [
    ("R1", "R-C1-unbounded"), ("R2", "R-C2-maxlen-drophead"),
    ("R3", "R-C3-reject-publish"), ("R4", "R-C4-ttl"), ("R5", "R-C5-combined"),
    ("R9", "R-C9-wide-headroom"), ("R11", "R-C11-reject-correct"),
    ("R12", "R-C12-maxlen-correct-wide"), ("K1", "K-C1-long-retention"),
    ("K2", "K-C2-short-retention"), ("K4", "K-C4-consumer-deadline"),
    ("K6", "K-C6-retention-below-D"),
]
TO_PAPER = {v: k for k, v in ARMS}
COLS = ["queue", "t_create_ns", "publish_outcome", "deadline_ns", "t_receive_ns",
        "t_done_ns", "consume_outcome", "service_ms"]
FIT_FROM, FIT_TO = 62.0, 95.0      # seconds since the first message was created


def analyse(path):
    """All per-run quantities; returns (dict, array of lateness in seconds)."""
    df = pd.read_csv(path, usecols=COLS, low_memory=False)
    m = df[df["queue"] == "main"]
    t0 = m["t_create_ns"].min()

    def el(s):
        return (s - t0) / 1e9

    run_id = path.name.replace(".messages.csv.gz", "")
    slow_end = 420 if "_A_" in run_id else 150
    d = m[m["consume_outcome"] == "done"]
    slack = (d["deadline_ns"] - d["t_done_ns"]) / 1e9
    late = -slack[slack < 0].to_numpy()
    tr, td = el(d["t_receive_ns"]), el(d["t_done_ns"])
    in_slow = (tr > 80) & (tr < slow_end - 10)
    before = (tr > 10) & (tr < 50)

    # fill phase: messages ahead = confirmed before this one minus picked up before it
    created = np.sort(el(m.loc[m["publish_outcome"] == "confirmed", "t_create_ns"]).to_numpy())
    picked = np.sort(tr.to_numpy())
    w = pd.DataFrame({"tc": el(d["t_create_ns"]), "tr": tr})
    w = w[(w["tc"] > FIT_FROM) & (w["tc"] < FIT_TO)]
    ahead = (np.searchsorted(created, w["tc"].to_numpy(), side="left")
             - np.searchsorted(picked, w["tc"].to_numpy(), side="left"))
    y = (w["tr"] - w["tc"]).to_numpy()
    design = np.vstack([ahead, np.ones(len(ahead))]).T
    (slope, intercept), *_ = np.linalg.lstsq(design, y, rcond=None)
    rmse = float(np.sqrt(((design @ np.array([slope, intercept]) - y) ** 2).mean()))

    res = {
        "run_id": run_id,
        "attempts": int(len(m)),
        "deliveries": int(len(d)),
        "slow_service_median_ms": float(d.loc[in_slow, "service_ms"].median()),
        "normal_service_median_ms": float(d.loc[before, "service_ms"].median()),
        "slow_completion_rate_per_s": float(((td > 80) & (td < slow_end - 10)).sum() / (slow_end - 90)),
        "fill_n": int(len(w)),
        "fill_rate_per_s": float(1 / slope),
        "fill_intercept_s": float(intercept),
        "fill_rmse_s": rmse,
        "worst_slack_s": float(slack.min()),
        "late_n": int(len(late)),
        "late_median_s": float(np.median(late)) if len(late) else None,
    }
    return res, late


def decode(run_id):
    cfg, rest = run_id.split("_f", 1)
    factor = rest.split("_", 1)[0]
    scenario = "A" if "_A_" in run_id else "B"
    return cfg, int(factor), scenario


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs", type=Path, default=ROOT / "runs-aws")
    ap.add_argument("--cache", type=Path, default=ROOT / ".per_message_cache")
    ap.add_argument("--only", default="", help="process only run ids starting with this prefix")
    args = ap.parse_args()

    files = sorted(args.runs.glob("*.messages.csv.gz"))
    if not files:
        raise SystemExit(f"no *.messages.csv.gz under {args.runs} - see README, 'Getting the data'")
    args.cache.mkdir(parents=True, exist_ok=True)
    for path in files:
        run_id = path.name.replace(".messages.csv.gz", "")
        out = args.cache / f"{run_id}.json"
        if out.exists() or not run_id.startswith(args.only):
            continue
        res, late = analyse(path)
        np.save(args.cache / f"{run_id}.late.npy", late)
        out.write_text(json.dumps(res))
        print("done", run_id, flush=True)

    missing = [p.name for p in files
               if not (args.cache / p.name.replace(".messages.csv.gz", ".json")).exists()]
    if missing:
        raise SystemExit(f"{len(missing)} runs not processed yet; repeat without --only to finish")

    runs = [json.loads((args.cache / p.name.replace(".messages.csv.gz", ".json")).read_text())
            for p in files]
    TABLES.mkdir(parents=True, exist_ok=True)
    head = ["run_id", "arm", "scenario", "factor", "attempts", "deliveries",
            "slow_service_median_ms", "normal_service_median_ms", "slow_completion_rate_per_s",
            "fill_n", "fill_rate_per_s", "fill_intercept_s", "fill_rmse_s", "used_in_fit",
            "worst_slack_s", "late_n", "late_median_s"]
    fmt = {"slow_service_median_ms": "%.3f", "normal_service_median_ms": "%.3f",
           "slow_completion_rate_per_s": "%.2f", "fill_rate_per_s": "%.2f",
           "fill_intercept_s": "%.4f", "fill_rmse_s": "%.4f", "worst_slack_s": "%.3f",
           "late_median_s": "%.3f"}
    with open(TABLES / "service_and_fill_ec2.csv", "w", newline="") as fh:
        wr = csv.writer(fh)
        wr.writerow(head)
        for r in runs:
            cfg, factor, scenario = decode(r["run_id"])
            arm = TO_PAPER[cfg]
            r.update(arm=arm, scenario=scenario, factor=factor,
                     used_in_fit=int(arm.startswith("R") and factor == 5 and arm != "R2"))
            wr.writerow(["" if r[k] is None else (fmt[k] % r[k] if k in fmt else r[k]) for k in head])

    with open(TABLES / "lateness_ec2.csv", "w", newline="") as fh:
        wr = csv.writer(fh)
        wr.writerow(["arm", "late_deliveries", "median_lateness_s"])
        for paper, cfg in ARMS:
            ids = [r["run_id"] for r in runs if decode(r["run_id"]) == (cfg, 5, "A")]
            late = np.concatenate([np.load(args.cache / f"{i}.late.npy") for i in ids])
            wr.writerow([paper, len(late), "%.2f" % np.median(late) if len(late) else ""])

    fit = [r for r in runs if r["used_in_fit"]]
    kafka = [r for r in runs if r["arm"] == "K1"]
    long_rabbit = [r for r in runs if r["arm"].startswith("R") and r["factor"] == 5 and r["scenario"] == "A"]

    def med(rows, key):
        return st.median(r[key] for r in rows)

    print(f"\nSection 5.5, medians over {len(fit)} RabbitMQ runs (fivefold slowdown, R2 left out)")
    print(f"  slowed service time        {med(fit, 'slow_service_median_ms'):.1f} ms  (nominal 250)")
    print(f"  rate from the fill phase   {med(fit, 'fill_rate_per_s'):.1f} /s    (nominal 400)")
    print(f"  intercept                  {med(fit, 'fill_intercept_s'):.3f} s")
    print(f"  root-mean-square residual  {med(fit, 'fill_rmse_s'):.2f} s")
    print("Rates used by analysis/fluid_model.py")
    print(f"  RabbitMQ  slowed {med(long_rabbit, 'slow_completion_rate_per_s'):.2f} /s, "
          f"normal service {med(long_rabbit, 'normal_service_median_ms'):.2f} ms")
    print(f"  Kafka K1  slowed {med(kafka, 'slow_completion_rate_per_s'):.1f} /s, "
          f"normal service {med(kafka, 'normal_service_median_ms'):.2f} ms")
    print("wrote", TABLES / "service_and_fill_ec2.csv", "and", TABLES / "lateness_ec2.csv")


if __name__ == "__main__":
    main()
