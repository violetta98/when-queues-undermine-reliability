# Run log: EC2 runs of version 1.2 (Section 5.8)

All runs used the plans of `orchestrator/matrix.py`, started by
`PLAN=<plan> QLAB_DATA_DIRS=<dirs> ./run_all.sh` on fresh instances
(`cloud/launch.sh`). Times are UTC, 26 December 2026. Every run finished
`[ok]`, its accounting balanced, and `analysis/verify.py` passed all 45
(`verification/verify-ec2-rev12.txt`).

| Plan | Instance | Region | Runs | Started | Finished |
|---|---|---|---|---|---|
| `cluster` | m6i.8xlarge | us-east-1 | 12 | 16:50 | 19:40 |
| `cluster-mem` | m6i.8xlarge (same) | us-east-1 | 6 | 19:40 | 21:17 |
| `prefetch` | m6i.4xlarge | us-west-2 | 9 | 16:50 | 18:49 |
| `cluster-kill` | m6i.4xlarge (same) | us-west-2 | 6 | 18:49 | 20:12 |
| `variable` | m6i.4xlarge | eu-north-1 | 12 | 16:50 | 19:28 |

Configurations, three repetitions each (`_r1`–`_r3`):

- `cluster`: `R-C1-quorum-cluster`, `R-C5-quorum-cluster`, `K-C1-rf3-cluster`,
  `K-C4-rf3-cluster`.
- `cluster-mem`: `R-C1-quorum-cluster-mem`, `R-C5-quorum-cluster-mem`
  (RabbitMQ memory watermark 450 MiB).
- `cluster-kill`: `R-C5-quorum-cluster-kill` (node `qlab-rmq2`),
  `K-C4-rf3-cluster-kill` (broker `qlab-kafka3`); killed at 180 s, restarted
  at 300 s.
- `prefetch`: `R-C11-prefetch4`, `R-C11-prefetch4-eq4`, `R-C12-prefetch4`.
- `variable`: `R-C2-variable`, `R-C5-variable`, `R-C11-variable`,
  `R-C12-variable`.

Medians per configuration are in `data/tables/table_rev12.csv`; per-node peaks
of the RabbitMQ clusters in `data/tables/table_rev12_cluster_nodes.csv`.
The Kafka neighbour's baseline p99 in the K4 cluster arms (163–199 ms) is a
start-up transient of the first seconds (median 6 ms); the paper uses the slow
phase only.
