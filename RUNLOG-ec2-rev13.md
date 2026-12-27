# Run log: EC2 runs of version 1.3 (Section 5.8)

Started with `PLAN=<plan> ./run_all.sh` through `cloud/launch.sh` on fresh
m6i.4xlarge instances with one 100 GiB gp3 data volume at `/data`. Times are
UTC. Every run finished `[ok]` and `analysis/verify.py` passed all 12
(`verification/verify-ec2-rev13.txt`).

| Plan | Region | Runs | Started | Finished |
|---|---|---|---|---|
| `dropmargin` | us-west-2 | 6 | 26 Dec 23:02 | 27 Dec 00:21 |
| `overload` (factor 10) | eu-north-1 | 6 | 26 Dec 23:02 | 27 Dec 00:20 |

Configurations, three repetitions each:

- `dropmargin`: `R-C13-maxlen-eq5`, `R-C13-variable` (`_f5_s360_A_r1`–`r3`).
- `overload`: `R-C5-overload`, `R-C11-overload` (`_f10_s360_A_r1`–`r3`).

Medians are in `data/tables/table_rev12.csv` together with the rows of
version 1.2.
