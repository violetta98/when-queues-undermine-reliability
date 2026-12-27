# Changelog

## 1.4.1 — wording

- `README.md`, `CITATION.cff`: no longer describe the manuscript as under review.

## 1.4 — drop-head under a stronger slowdown and slow swings, TTL plus drop-head

Adds 15 EC2 runs (Section 5.8 and Table 8 of the manuscript). All earlier runs
and tables are unchanged.

Added

- `R-C13-overload`: R13's drop-head limit (58,000) under a tenfold slowdown.
  Measured: 65.14% on time, no dead work, worst slack +0.997 s (Equation 5:
  +0.997 s); a drop-head limit does not depend on the consumer's rate.
- `R-C13-slowswing`, `R-C13-lmin-slowswing`: drop-head limits of 58,000 and
  29,750 = λ_min(D − P/μ_d) under arrivals swinging ±50% with a 330 s period.
  Measured: 58,000 had 9.68% dead work and a worst slack of −41.42 s; 29,750
  had none and +2.78 s.
- `R-C14-ttl-drop`, `R-C14-slowswing`: a 58 s TTL on top of the 58,000
  drop-head limit, at constant arrivals and under the same swings. Measured:
  76.01% and 73.82% on time, no dead work, worst slack +1.50 s in both.
- `orchestrator/matrix.py`: plans `dropten` and `swing`, with a per-arm
  slowdown factor (`plan_mixed`).
- `verification/verify-ec2-rev14.txt`: the verifier on the 15 runs (15 of 15
  pass). `RUNLOG-ec2-rev14.md`: hosts and timings.

Changed

- `analysis/extension.py`: the new arms; no Equation 5 prediction for the
  limit sized by the lowest rate or for the TTL arms.
- `analysis/make_figures.py`: "neighbour" in Figures 1 and 4, as in the
  manuscript; Figures 1 and 4 rebuilt, the others unchanged.

## 1.3 — drop-head limit from Equation 5, tenfold slowdown

Adds 12 EC2 runs (Section 5.8 and Table 8 of the manuscript). All earlier runs
and tables are unchanged except the worst-slack column of the K-C4 cluster rows.

Added

- `R-C13-maxlen-eq5`, `R-C13-variable`: a drop-head limit sized directly from
  Equation 5, λ(D − P/μ_d) less 1.5 s of margin (58,000), with 120 MiB of disk
  headroom, at constant and variable arrivals. Measured: 76.01% and 76.07% on
  time, no dead work, worst slack +1.494 s against +1.499 s predicted.
- `R-C5-overload`, `R-C11-overload`: R5 and R11 with the limits sized for a
  fivefold slowdown (24,000 and 23,700), run at tenfold. Measured: R11 10.65%
  dead work, worst slack −59.66 s (−59.80 s predicted); R5 no dead work.
- `orchestrator/matrix.py`: plans `dropmargin` and `overload` (factor 10).
- `verification/verify-ec2-rev13.txt`: the verifier on the 12 runs (12 of 12
  pass). `RUNLOG-ec2-rev13.md`: hosts and timings.

Changed

- `analysis/extension.py`: worst slack counts processed messages only. Records
  discarded by K4's consumer deadline check also carry a completion time and
  had made K-C4 look up to 35 s late; processed K4 messages are at most one
  service time (0.25 s) late. Equation 5 predictions use the measured slowed
  rate scaled by the slowdown factor; the new arms are included.

## 1.2 — replication, node failure, prefetch and variable arrivals

Adds 45 EC2 runs (Section 5.8 and Table 8 of the manuscript). The 48 EC2 and
51 laptop runs of 1.0 and 1.1 are unchanged, and so are `data/ec2-runs.csv`,
`data/laptop-runs.csv` and every table they produce.

Added

- Cluster arms `R-C1-quorum-cluster`, `R-C5-quorum-cluster` (three RabbitMQ
  nodes, quorum queues, 64 MiB write-ahead log, 2 GiB disk headroom per node)
  and `K-C1-rf3-cluster`, `K-C4-rf3-cluster` (three KRaft brokers,
  replication factor 3, `min.insync.replicas` = 2, `acks=all`).
- Memory arms `R-C1-quorum-cluster-mem`, `R-C5-quorum-cluster-mem`: the
  RabbitMQ cluster with a 450 MiB memory watermark, so that the unbounded
  backlog reaches a resource limit.
- Node-failure arms `R-C5-quorum-cluster-kill`, `K-C4-rf3-cluster-kill`: one
  node is killed 180 s into the run (120 s into the slowdown) and restarted
  at 300 s; `node.kill` and `node.start` are logged in `events.jsonl`.
- Prefetch arms `R-C11-prefetch4`, `R-C11-prefetch4-eq4`, `R-C12-prefetch4`
  (prefetch 400 at 100 workers; the `eq4` limit is Equation 4 recomputed for
  the new prefetch).
- Variable-arrival arms `R-C2-variable`, `R-C5-variable`, `R-C11-variable`,
  `R-C12-variable`: non-homogeneous Poisson arrivals at
  1000(1 + 0.5 sin(2πt/60)) msg/s, seeded by the repetition number.
- `harness/produce.go`: `--profile const|nhpp:PERIOD:AMP:SEED`, with
  `harness/pacer_test.go`; comma-separated broker lists for clusters.
- `orchestrator/`: multi-node RabbitMQ and Kafka start-up, per-node data
  directories (`QLAB_DATA_DIRS`), per-node disk and memory samples
  (`cluster_nodes.csv`), prefetch and arrival profile in the manifest,
  a per-arm memory watermark (`mem_watermark`) and node kill/restart
  (`node_kill`); `matrix.py` plans `cluster`, `cluster-mem`, `cluster-kill`,
  `prefetch` and `variable`.
- `analysis/extension.py` → `data/tables/table_rev12.csv` (Table 8) and
  `table_rev12_cluster_nodes.csv`.
- `RUNLOG-ec2-rev12.md`: hosts, instance types and timings of the new runs.
- `verification/verify-ec2-rev12.txt`: the independent verifier on all 45
  runs (45 of 45 pass).

Changed

- `analysis/postrun.py`: case descriptions of the new arms.
- `analysis/verify.py`: under a variable profile the expected row count is the
  producer's logged total, checked to be within 1% of the mean, and the
  warm-up rate check is skipped.
- `cloud/launch.sh`: `PLAN` and `QLAB_DATA_DIRS`; local datasets are left out
  of the upload.
- README and CITATION.cff: new manuscript title, Table 8 and 9 sources, the
  extension archives of the Zenodo dataset.

## 1.1 — revision of the manuscript

Analysis only. No run was added or changed, and `data/ec2-runs.csv`,
`data/laptop-runs.csv` and the run-level tables (`table3`–`table6` CSVs) are
byte-identical to 1.0.

Added

- `analysis/per_message.py`: slowed service time, completion rate and the
  fill-phase regression per run; lateness of dead work per configuration.
- `analysis/fluid_model.py`: cohort simulation of the fluid model and the two
  closed forms of Equation 5, compared with the measurements (Table A1).
- `analysis/derived.py`: Table A2 and the figures quoted in Sections 5.1, 5.5
  and 5.7 — the 76.4% ceiling, k0, the split of the 0.16 s under
  reject-publish, rank correlations between the testbeds, K3 and K7.
- `analysis/kafka_segments.py`: size of the steps of Kafka retention (Section 5.4).
- `analysis/figdata.py`, `analysis/make_figures.py` and `data/figdata.json`:
  Figures 1–6 and A1 in one style, redrawn without the 1.2 GB dataset.
- `data/tables/`: `tableA1_model_check.csv`, `tableA2_derived.csv`,
  `service_and_fill_ec2.csv`, `lateness_ec2.csv`.

Changed

- `figures/`: the files are now `Figure_1_harness` … `Figure_A1_drain`; the
  `fig1_backlog` … `fig6_slack` files of 1.0 are removed. The data behind the
  figures is unchanged.
- README: the 0.16 s under reject-publish is explained; K3 and K7 are reported
  in the paper; the table of sources lists Tables A1, A2, Equation 5 and the
  numbers quoted in the text.
- Table numbers in the READMEs and the data dictionary follow the submitted
  manuscript, which adds a positioning table as Table 1, so Tables 3–7 of the
  earlier draft are Tables 4–8. CSV file names are unchanged. The manuscript
  title in `README.md` and `CITATION.cff` is updated, and `venv/` is ignored.
- `harness/produce.go`: removed an unused `os` import that stopped
  `go build` and `go vet`; the compiled harness behaves as before.
- `requirements.txt`: numpy and pandas for the two scripts that read the
  per-message records.

The Zenodo dataset of per-message records is unchanged.
