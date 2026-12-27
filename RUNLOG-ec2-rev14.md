# Run log: EC2 runs of version 1.4 (Section 5.8)

Started with `PLAN=<plan> ./run_all.sh` through `cloud/launch.sh` on fresh
m6i.4xlarge instances with one 100 GiB gp3 data volume at `/data`. Times are
UTC. Every run finished `[ok]` and `analysis/verify.py` passed all 15
(`verification/verify-ec2-rev14.txt`).

| Plan | Region | Runs | Started | Finished |
|---|---|---|---|---|
| `dropten` | us-west-2 | 6 | 27 Dec 10:16 | 27 Dec 11:35 |
| `swing` | eu-north-1 | 9 | 27 Dec 10:16 | 27 Dec 12:15 |

Configurations, three repetitions each:

- `dropten`: `R-C13-overload` (`_f10_s360_A_r1`–`r3`), `R-C14-ttl-drop`
  (`_f5_s360_A_r1`–`r3`).
- `swing`: `R-C13-slowswing`, `R-C13-lmin-slowswing`, `R-C14-slowswing`
  (`_f5_s360_A_r1`–`r3`), arrivals 1000(1 + 0.5 sin(2πt/330)) per second.

The swing period is 330 s rather than a round 300 s so that the 660 s
publishing window holds exactly two cycles and the mean rate stays 1000/s,
which the verifier checks to within 1%.

Medians are in `data/tables/table_rev12.csv` together with the rows of
versions 1.2 and 1.3.
