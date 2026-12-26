# Changelog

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
