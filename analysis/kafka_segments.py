#!/usr/bin/env python3
"""Size of the steps in which Kafka retention removes records (Section 5.4).

    python3 analysis/kafka_segments.py                 # reads work-aws/
    python3 analysis/kafka_segments.py --work work-aws

Retention deletes whole segments, so the log start offset of a partition moves
in jumps. The probe samples it once per second into work-aws/<run_id>/kafka_probe.csv.
For K2 (segment.ms 30 s) and K6 (segment.ms 15 s) the script lists every jump
of the log start offset of the topic under test and prints the median jump in
records per partition. At 1000 messages/s over six partitions a segment of
15 s holds about 2,500 records and one of 30 s about 5,000.

Standard library only.
"""

import argparse
import csv
import statistics as st
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ARMS = {"K2": "K-C2-short-retention", "K6": "K-C6-retention-below-D"}


def steps(path):
    last, out = {}, []
    with open(path) as fh:
        for r in csv.DictReader(fh):
            if r["topic"] != "main":
                continue
            part, start = r["partition"], int(r["log_start_offset"])
            if part in last and start > last[part]:
                out.append(start - last[part])
            last[part] = start
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--work", type=Path, default=ROOT / "work-aws")
    args = ap.parse_args()
    for arm, cfg in ARMS.items():
        per_run = defaultdict(list)
        for path in sorted(args.work.glob(f"{cfg}_f5_s360_A_r*/kafka_probe.csv")):
            per_run[path.parent.name] = steps(path)
        if not per_run:
            raise SystemExit(f"no kafka_probe.csv for {cfg} under {args.work} - see README, 'Getting the data'")
        pooled = [s for v in per_run.values() for s in v]
        print(f"{arm}: {len(pooled)} jumps in {len(per_run)} runs, median {st.median(pooled):,.0f} records, "
              f"per run {[int(st.median(v)) for v in per_run.values()]}")


if __name__ == "__main__":
    main()
