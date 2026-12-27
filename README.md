# When Queues Undermine Reliability — experiment artifact

[![DOI](https://zenodo.org/badge/DOI/10.5281/zenodo.23867134.svg)](https://doi.org/10.5281/zenodo.23867134)

Code, configurations and data behind *Bounding Message Queues in
Service-Oriented Software: A Deadline-Aware Empirical Study of RabbitMQ and
Kafka* (manuscript under review; earlier working title *When Queues Undermine
Reliability*).

Table and section numbers below follow the submitted manuscript. The CSV files
in `data/tables/` keep the names of version 1.0, so `table3_outcomes.csv` holds
Table 4 of the manuscript, `table4_removal_moment.csv` Table 5,
`table5_slack.csv` Table 6 and `table6_short_slowdown.csv` Table 7.

The experiment asks what a message queue is worth when the consumer does not
fail but slows down for minutes. A producer publishes 1000 messages/s of 1 KiB,
each carrying a 60 s deadline; the consumer's capacity is cut fivefold for six
minutes. Twelve bounding configurations were run three times each on an
EC2 instance, with a short-slowdown scenario and a tenfold slowdown
on top — 48 runs. The same configurations were run earlier on a laptop, 51 runs
in total. Every one of the 27.9 million publish attempts ends in exactly one of
ten accounted states. Version 1.2 adds 45 EC2 runs (Section 5.8 of the
manuscript): R1, R5, K1 and K4 on three-node clusters (RabbitMQ quorum queues,
Kafka replication factor 3), R1 and R5 on the cluster with a 450 MiB memory
watermark, R5 and K4 with one node killed and restarted during the slowdown,
R11 and R12 at prefetch 400, and R2, R5, R11 and R12 under variable Poisson
arrivals. Version 1.3 adds 12 more: R13, a drop-head limit sized from
Equation 5 with a margin (58,000), at constant and variable arrivals, and R5
and R11, sized for a fivefold slowdown, under a tenfold one. Version 1.4 adds
15: R13 under a tenfold slowdown, drop-head limits of 58,000 and 29,750 under
arrivals that swing with a 330 s period, and a 58 s TTL on top of the 58,000
drop-head limit (R14), at constant arrivals and under the swings.

Every table and figure in the paper can be rebuilt from what is here plus the
Zenodo dataset this points at. Some figures quoted in the running text come from
the per-run working files, which are in the dataset too.

## The experiments

Every message carries its creation time and a deadline 60 s later inside its own
body, so neither broker knows about the deadline — only the consumer does, and
only after delivery. The consumer runs 100 workers at 50 ms per message, so it can
drain 2000 messages/s, twice the arrival rate. The slowdown raises the handler
to 250 ms, cutting capacity to 400/s, and the backlog then grows by 600
messages every second. A second, healthy queue sits on the same broker, never
bounded and never slowed, to show what the backlog does to a neighbour.

| Scenario | Phases | Runs |
|---|---|---|
| Long slowdown | warm-up 60 s, slow 60–420 s, publishing stops at 660 s, run ends at 720 s | 12 configurations × 3 |
| Short peak | warm-up 60 s, slow 60–150 s, publishing stops at 240 s, ends at 300 s | R1, R2, R3 × 3 |
| Tenfold slowdown | same phases as the long slowdown, handler at 500 ms | R1 × 3 |

The short peak is 90 s, ten per cent below `T* = D / (1 − μd/λ)` = 100 s — the
duration at which waiting first reaches the deadline. Below it nothing can
expire, so anything a bound removes there was still useful.

### The twelve configurations

| ID | Broker | What is bounded | Directory |
|---|---|---|---|
| R1 | RabbitMQ | nothing | `R-C1-unbounded` |
| R2 | RabbitMQ | `x-max-length` = 24,000, drop-head | `R-C2-maxlen-drophead` |
| R3 | RabbitMQ | `x-max-length` = 24,000, reject-publish | `R-C3-reject-publish` |
| R4 | RabbitMQ | `x-message-ttl` = 54 s | `R-C4-ttl` |
| R5 | RabbitMQ | TTL 54 s + `x-max-length` 24,000 with reject-publish + a deadline check in the consumer | `R-C5-combined` |
| R9 | RabbitMQ | nothing, twice the disk headroom | `R-C9-wide-headroom` |
| R11 | RabbitMQ | `x-max-length` = 23,700, reject-publish | `R-C11-reject-correct` |
| R12 | RabbitMQ | `x-max-length` = 59,750, drop-head | `R-C12-maxlen-correct-wide` |
| K1 | Kafka | retention 7 days | `K-C1-long-retention` |
| K2 | Kafka | `retention.ms` = 120 s, longer than the deadline | `K-C2-short-retention` |
| K4 | Kafka | retention 7 days, consumer discards expired messages | `K-C4-consumer-deadline` |
| K6 | Kafka | `retention.ms` = 30 s, shorter than the deadline | `K-C6-retention-below-D` |

24,000 is the length limit the usual rule gives, μd·D. 23,700 and 59,750 are
what the model implies for the two overflow policies; R11 and R12 exist to
test whether those hold. The laptop set has two more, `K-C3-lag-backpressure`
and `K-C7-retention-bytes`, reported in Section 5.7 of the paper.
R6, R7, R8, R10 and K5 were specified and never run, and no data for them
exists anywhere: `R-C6-quorum-unbounded` (a quorum queue), `R-C7-maxlen-from-mu`
(a limit sized from μ rather than μd), `R-C8-more-consumers` (the "add more
workers" remedy the motivating incident applied), `R-C10-maxlen-correct`
(superseded by R12, the same limit with twice the disk headroom) and
`K-C5-combined`. `orchestrator/configs.py` keeps them with a note on each,
because they mark what the experiment does not cover.

### What is measured

Every publish attempt ends in exactly one of ten states, and they sum to the
number of attempts — that identity is the verification the artifact rests on.
Two of them do the work. **Useful loss** is a message the broker removed while
it could still have met its deadline; **dead work** is a message
processed after its deadline, so the effort was wasted. Alongside them: the
on-time share, the publish-confirm latency of the neighbour queue, the time to
the first disk alarm, the number of operator purges and the drain time.

`DATA_DICTIONARY.md` defines every state and every column, with the units.

## What the runs show

Numbers are medians over three EC2 runs, as shares of publish attempts. All of
them are in `data/tables/`.

Unbounded, the two brokers failed in opposite ways. RabbitMQ (R1) raised a disk
alarm 81 s into the slowdown and blocked publishing on the whole node — including
the producer of an unrelated queue, whose publish-confirm p99 went from 0.8 ms to
9.8 s. Getting out of it took manual purges. Kafka (K1) never touched the
neighbour and worked through the entire backlog, but 64.28% of what it finished
was already past its deadline, and no error was raised in application code; the
only signal was consumer lag.

Every bound lost something; they differ in what, and in who hears about it. The
length limit (R2) destroyed 29.14% of messages that could still have made their
deadline. The age bound (R4) destroyed 18.65%. Refusal (R3, R5, R11) loses a
comparable share — 29.15%, 27.25%, 29.19% of publishes — but the producer is
told, and can retry or shed deliberately.

When a bound fires depends on how finely it is applied, not on what it bounds.
R5 bounds age with a TTL *and* caps volume, and its removal moment is spread by
less than the 1 s resolution of our check. K6 bounds the same quantity, age, but
Kafka deletes whole segments, so removal lands anywhere in an 11 s window. The
TTL alone is not enough for this: R4 has the same TTL without a volume cap, a
third of its removals come from purges instead, and its spread is 31 s.

R4 also spoils the obvious story about neighbours. It has a TTL configured and
still hurt the queue beside it, because an age bound does not cap volume — it can
hold λ·TTL = 54,000 messages, and the alarm fired at depths of 45,840–48,333. A
neighbour suffers when volume is uncapped *and* the broker defends itself by
blocking publishers node-wide. Kafka's backlog was entirely uncapped at 218,150
records and its neighbour felt nothing.

Under drop-head the usual way of sizing a length limit, `μd·D` = 24,000, met
every deadline but threw away messages with 36 of their 60 seconds unused. The correction the model
implies, 59,750, removes 18.6% fewer — and pushes the worst completion 0.26 s
*past* the deadline, dropping on-time delivery from 70.86% to 60.50%. Measured by
on-time delivery the common rule is the better of the two: wasteful, but safe.

How much reserve a limit needs depends on the overflow policy. Under
reject-publish one service time is enough — R11 at 23,700 stayed inside the
deadline — while under drop-head the same subtraction is not, and zero slack
needs about two. The drop-head reserve is the time a message spends inside the
consumer, prefetch divided by the slowed service rate. The 0.16 s under
reject-publish comes from the service rate itself: a slowed handler took
250.6 ms instead of 250, so the queue drained at 399.0 messages/s instead of
400, and over 24,000 queued messages that is 0.15 s. Both worst cases follow
from two closed forms, Equation 5 of the paper, within 0.02 s
(`data/tables/tableA1_model_check.csv`).

What worked was bounding age and volume together. R5 combines a TTL, a length
limit with producer refusal, and a deadline check in the consumer: 1.89% useful
loss against R2's 29.14%, no dead work, neighbour untouched, and 27.25% of
publishes refused where the producer can see them.

## What is where

```
analysis/        scripts that turn runs into the paper's tables and figures
  analyze.py       per-run metrics -> runs.csv
  paper_tables.py  runs -> data/tables/*.csv (Tables 4-7)
  per_message.py   per-message records -> service times, fill-phase regression,
                   lateness (Section 5.5, Table A2)
  fluid_model.py   cohort simulation of the fluid model and Equation 5 (Table A1)
  derived.py       run summaries -> Table A2 and the figures quoted in
                   Sections 5.1, 5.5 and 5.7
  kafka_segments.py  Kafka probe -> size of the retention steps (Section 5.4)
  figdata.py       per-message records -> data/figdata.json
  make_figures.py  -> figures/Figure_*.png,svg,pdf (Figures 1-6 and A1)
  report.py        earlier versions of Figures 2-6, same sources
  verify.py        independent re-derivation, writes the verification logs
harness/         Go load generator, consumer, neighbour queue and probes
orchestrator/    run matrix, broker configuration, container lifecycle
cloud/           EC2 bootstrap, run sync, two-testbed comparison
env/             environment snapshots for both testbeds
data/
  ec2-runs.csv     one row per run, 48 rows, all metrics
  laptop-runs.csv  one row per run, 51 rows
  figdata.json     series behind Figures 3, 5 and 6, written by figdata.py
  tables/          Tables 4-7, A1 and A2 as CSV, with the per-run service
                   times and regressions they rest on
verification/    verify.py output for both testbeds
figures/         the figures as they appear in the paper
```

The per-message records are not in git — they are 2.6 GB compressed. They live
in the Zenodo dataset (see *Getting the data*) and unpack into `runs-aws/` and
`runs/` next to the directories above, together with `work-aws/` and `work/`.

## Getting the data

Tables 4, 7, A1 and A2 and all figures rebuild from `data/` alone, because the
per-message extracts they need are committed. Tables 5 and 6 and the extracts
themselves need the per-message records, archived at Zenodo under
[10.5281/zenodo.23866087](https://doi.org/10.5281/zenodo.23866087) (CC BY 4.0).

The record holds four archives. `ec2-runs.zip` (1.2 GB) is enough for every
table and figure except the laptop rows of Table 6, which need
`laptop-runs.zip` (1.3 GB). The two `work` archives are a few megabytes each
and hold the broker logs, the one-second metric samples and the orchestrator
events — the only source for the alarm episode counts, the queue depth at each
operator purge and the Kafka offsets behind Figure 5.

```
# from the repository root
mkdir -p dataset && cd dataset
base=https://zenodo.org/records/23866088/files
for f in ec2-runs.zip ec2-work.zip laptop-runs.zip laptop-work.zip SHA256SUMS; do
  curl -L -O "$base/$f?download=1"
done
unzip -q '*.zip'
sha256sum -c SHA256SUMS            # 1713 files
cd ..
python3 tools/unpack_dataset.py dataset
```

The 72 runs of Section 5.8 are in further archives of the same Zenodo record,
in the latest version of the concept DOI above: the 45 of version 1.2 in
`ec2-ext-runs.zip` and `ec2-ext-work.zip`, the 12 of version 1.3 in
`ec2-ext2-runs.zip` and `ec2-ext2-work.zip`, the 15 of version 1.4 in
`ec2-ext3-runs.zip` and `ec2-ext3-work.zip`, all with the same layout. Table 8
rebuilds from them with

```
mkdir -p ext && for z in dataset/ec2-ext*-*.zip; do unzip -q "$z" -d ext; done
python3 analysis/extension.py --runs ext/runs --work ext/work
QLAB_RUNS=ext/runs QLAB_WORK=ext/work python3 analysis/verify.py
```

`unpack_dataset.py` hardlinks the files into `runs-aws/`, `runs/`, `work-aws/`
and `work/`, the flat layout the analysis scripts read, so nothing is stored
twice. Pass `--copy` if the dataset sits on another filesystem.

Each run is two files. `<run_id>.timeline.csv` has a commented provenance
header and one row per second. `<run_id>.messages.csv.gz` has one row per
publish attempt, for both the queue under test and the neighbour queue — the
`queue` column separates them, and every per-message statistic in the paper is
computed over `main` only.

## Reproducing the paper

```
pip install -r requirements.txt
python3 analysis/paper_tables.py --print       # Tables 4-7
python3 analysis/fluid_model.py                # Table A1
python3 analysis/derived.py                    # Table A2, Sections 5.1, 5.5, 5.7
python3 analysis/extension.py --runs ext/runs --work ext/work   # Table 8
python3 analysis/make_figures.py               # Figures 1-6 and A1 -> figures/
QLAB_RUNS=runs-aws QLAB_WORK=work-aws python3 analysis/verify.py
```

Those four read `data/` only. Three more go back to the dataset and refresh the
extracts that the commands above read:

```
python3 analysis/per_message.py                # needs runs-aws/, a few minutes
python3 analysis/figdata.py                    # needs runs-aws/
python3 analysis/kafka_segments.py             # needs work-aws/
```

`QLAB_RUNS`, `QLAB_WORK` and `QLAB_OUT` select the testbed; they default to the
laptop set (`runs/`, `work/`), so the EC2 numbers need them set as above.

### Where each table and figure comes from

| In the paper | Data | Command |
|---|---|---|
| Table 1 (positioning against prior work) | — | literature, nothing to recompute |
| Table 2 (classes of bounds) | — | conceptual, nothing to recompute |
| Table 3 (configurations) | `orchestrator/configs.py` | — |
| Table 4 (long slowdown) | `data/ec2-runs.csv` | `analysis/paper_tables.py` → `data/tables/table3_outcomes.csv` |
| Table 5 (moment of removal) | per-message records, EC2 | `analysis/paper_tables.py` → `table4_removal_moment.csv` |
| Table 6 (worst-case slack) | per-message records, both testbeds | `analysis/paper_tables.py` → `table5_slack.csv` |
| Table 7 (short slowdown) | `data/ec2-runs.csv`, scenario B | `analysis/paper_tables.py` → `table6_short_slowdown.csv` |
| Table 8 (replication, node failure, prefetch, variable arrivals, sizing from Eq. 5, tenfold slowdown, slow swings, TTL plus drop-head) | 72 EC2 runs of versions 1.2–1.4 (Zenodo) | `analysis/extension.py` → `data/tables/table_rev12.csv`, `table_rev12_cluster_nodes.csv` |
| Table 9 (rules) | — | derived from Sections 5.2–5.8 |
| Table A1 (model against measurement) | `data/ec2-runs.csv`, `data/tables/` | `analysis/fluid_model.py` → `tableA1_model_check.csv` |
| Table A2 (derived indicators) | `data/ec2-runs.csv`, `lateness_ec2.csv` | `analysis/derived.py` → `tableA2_derived.csv` |
| Equation 5 (worst-case time in system) | `service_and_fill_ec2.csv`, `table5_slack.csv` | `analysis/fluid_model.py`, last four rows of Table A1 |
| Figure 1 (harness) | — | `make_figures.py` → `figures/Figure_1_harness.png` |
| Figure 2 (fate of every attempt) | `data/ec2-runs.csv` | `make_figures.py` → `figures/Figure_2_outcomes.png` |
| Figure 3 (backlog over time) | `data/figdata.json` | `make_figures.py` → `figures/Figure_3_backlog.png` |
| Figure 4 (neighbour p99) | `data/ec2-runs.csv` | `make_figures.py` → `figures/Figure_4_neighbor.png` |
| Figure 5 (Kafka offsets) | `data/figdata.json` | `make_figures.py` → `figures/Figure_5_kafka_offsets.png` |
| Figure 6 (slack CDF) | `data/figdata.json` | `make_figures.py` → `figures/Figure_6_slack.png` |
| Drain-time plot (artifact only, cited in Sect. 5.1) | `data/ec2-runs.csv` | `make_figures.py` → `figures/Figure_A1_drain.png` |

Numbers quoted in the running text and not printed in a table:

| In the paper | Data | Command |
|---|---|---|
| 5.1: ceiling of 76.4% on time, gap to it | workload constants, `data/ec2-runs.csv` | `analysis/derived.py` |
| 5.4: retention steps of 2,501 and 5,001 records | `work-aws/<run_id>/kafka_probe.csv` | `analysis/kafka_segments.py` |
| 5.5: 250.6 ms, 399.0/s, intercept, residual | per-message records, EC2 | `analysis/per_message.py` → `service_and_fill_ec2.csv` |
| 5.5: k0, the split of 0.16 s, sensitivity | `table5_slack.csv`, `service_and_fill_ec2.csv` | `analysis/derived.py` |
| 5.5: share of non-delivery known to the producer | `data/ec2-runs.csv` | `analysis/derived.py` |
| 5.7: rank correlations, K3 and K7 | both `*-runs.csv` | `analysis/derived.py` |
| 5.7: the 48 comparisons | both `*-runs.csv` | `cloud/compare_testbeds.py` |

`data/figdata.json` is written by `analysis/figdata.py` from the per-message
records and committed, so the figures can be redrawn without the dataset.
`analysis/report.py` still draws the earlier versions of Figures 2–6.

`figures/Figure_A1_drain.*` is kept in the artifact rather than the paper. It is the check behind the statement that the fluid model predicts drain
time without a systematic bias: measured against predicted, all EC2 runs, median
ratio 1.04.

Figure 6 counts deliveries of the queue under test only, in `figdata.py` as in
`report.py`. An earlier version of `fig_slack` did not filter on the `queue`
column, which pulled the neighbour
queue into the denominator and moved the plateaus from 22.4/22.3/20.9% down to
17.5/17.4/16.5%. The filter is in place and commented; if you regenerate the
figure and see the lower numbers, you are running the old code.

## The two testbeds

**EC2** (primary, `runs-aws/` + `work-aws/`). An m6i.4xlarge instance: Intel
Xeon Platinum 8375C at 2.90 GHz, 16 vCPU, 61.8 GiB, Ubuntu 24.04.5 LTS, kernel
7.0.0-1014-aws, Docker 29.1.3, overlayfs, cgroups v2. Broker data on a separate
100 GiB gp3 volume (ext4) mounted at `/var/lib/docker`; provisioned IOPS and
throughput were not recorded, and the gp3 defaults are 3000 IOPS and 125 MiB/s.
Writing 200 MiB into the harness output directory did not change the free space
the broker saw, which is the property the 60 MiB alarm headroom depends on.

**Laptop** (second testbed, `runs/` + `work/`). An Intel Core i9-9880H machine,
16 GiB RAM, NVMe SSD, macOS 14.1.1, with the brokers inside Docker Desktop's
Linux VM: Docker Engine 24.0.6, 12 vCPU and 7.8 GiB given to the VM, shared with
the host OS, no CPU pinning.

On both testbeds the brokers, the load generator and the neighbour queue share
one machine. Brokers: RabbitMQ 4.3.6 on Erlang/OTP 27.3.4.19 with 4 CPUs and
1 GiB; Kafka 4.3.1 in KRaft mode with 4 CPUs, 2 GiB, a 512 MiB heap, six
partitions, replication factor 1 and `acks=all`. Images pinned by digest in
every run manifest. The harness is Go 1.26.0 with amqp091-go v1.16.0 and
franz-go v1.22.2 (kadm v1.19.0), the Kafka producer running a 5 ms linger.

The laptop ran first; the EC2 set was collected afterwards and is the one the
paper reports. The broker's data **must** sit on a filesystem the harness does
not write to: the harness produces 24–34 MiB of compressed CSV per run, and the
RabbitMQ arms are given 60 MiB of disk headroom, 120 MiB for R9 and R12. The first EC2 attempt put
both on the same volume, the alarm latched on at 107 s and never cleared, and
the producer shed 55% of its publishes. Those runs are not in the dataset.

Portability is checked by `cloud/compare_testbeds.py`, with the tolerance fixed
in the script before the runs: ±3 pp for useful loss, ±5 pp for dead work and
on-time share, ±1 for the number of operator purges. Twelve shared
configurations by four quantities is 48 comparisons, all in the long-slowdown
scenario; 47 are inside tolerance.

```
python3 cloud/compare_testbeds.py data/laptop-runs.csv data/ec2-runs.csv
```

## Running the experiment

One run, with Docker available:

```
python3 orchestrator/matrix.py --plan correct --dry-run   # see what would run
python3 orchestrator/matrix.py --plan correct             # R11 and R12, 3 each
```

The plans are in `orchestrator/matrix.py`: `paper` is the full 48-run EC2
matrix, `correct` the two length-limit arms, `core` the original laptop set.
A long-slowdown run takes about 13 minutes. `cloud/bootstrap.sh` prepares a
fresh Ubuntu instance, including the separate Docker volume.

## What is not here

Pilot runs and one replaced R3 attempt are excluded. In that attempt 3,415
messages (0.52%) were confirmed and never delivered, with no error, no alarm and
no purge; the broker log, the orchestrator events, the consumer telemetry and
the conservation check were all examined and none explained it. The attempt was
replaced and the replacement lost nothing. In the 48 EC2 and 51 laptop runs that
are published, `lost_unclassified` and `error` are zero everywhere.

R7 (a length limit sized from μ·D = 120,000) and R8 (three times the consumers)
were specified and never run; no data for them exists on either testbed. They
are kept in `orchestrator/configs.py` because they mark what the experiment does
not cover — R8 in particular is the "add more workers" remedy the motivating
incident applied.

## Known limitations

The required slack beyond the bound-implied wait is the time a message spends
inside the consumer, and under reject-publish it also depends on the measured
service rate. The prefetch-to-worker ratio is 200/100 in every run on both
testbeds — it was never varied, so Equation 5 is confirmed for that ratio only,
on the four configurations it was derived from. No run was performed at
the limit the measurement points to, nor anywhere between 24,000 and 59,750.
The two brokers were not under equal pressure: RabbitMQ's disk threshold was
squeezed to 60 MiB of headroom (120 MiB for R9 and R12) while Kafka's volume
was not bounded at all and
its backlog stayed inside the page cache, so the Kafka half of the comparison is
only tested up to that boundary. The cohort simulation in `fluid_model.py`
leaves out alarm polling and batched fetching, so it does not cover R1, R4, R9
and K4, and for K2 and K6 it takes the measured removal age as its bound. Broker, generator and neighbour share one
machine in every run. The slowdown was varied at two points, the duration at
two, the message size not at all. Retry storms, which raise the arrival rate
exactly when service capacity drops, are not modelled, and the operator purge is
a harness policy rather than broker behaviour — it produces all of R1's and R9's
useful loss. Section 6.4 of the paper states these in full.

## Before republishing

`scrub.py` strips hostnames, home-directory paths and hardware identifiers in
place. Run it **before** `tools/package_dataset.py`: it rewrites the gzip
members, so any checksum taken earlier stops matching.

```
python3 scrub.py --dry-run     # list what would change
python3 scrub.py
python3 tools/package_dataset.py --out ../zenodo-dataset
```

### What the dataset contains, and what it leaves out

Two files per run, 2.6 GB, plus 37 MB of per-run working files: the broker log,
the one-second metric samples, the orchestrator events and the Kafka probe.
Those 37 MB are small but not optional — several numbers in the paper come only
from them (the 117 alarm episodes and their 10.002 s median from the broker log,
the queue depth at each alarm and at each operator purge, and the offsets behind
Figure 5).

Left out by default: the four per-process CSVs each run writes (producer,
consumer and the two neighbour sides), 2.3 GB. They are the pre-join form of
`<run_id>.messages.csv.gz` — every column they have appears in the published
file, renamed — so they would double the dataset and add nothing a reviewer
needs to check a number. `--with-prejoin` includes them, for anyone who wants to
redo the join rather than trust `postrun.py`.

## Licences and citation

Code is Apache-2.0 (`LICENSE`). Data, in this repository and in the Zenodo
dataset, is CC BY 4.0 (`LICENSE-DATA`).

Two archives, two DOIs. This repository is
[10.5281/zenodo.23867134](https://doi.org/10.5281/zenodo.23867134); the
per-message records are
[10.5281/zenodo.23866087](https://doi.org/10.5281/zenodo.23866087). Both resolve
to the latest version. `CITATION.cff` carries the metadata GitHub and Zenodo
read.

Violetta Pidvolotska, Independent Researcher, 00-842 Warsaw, Poland
— v.pidvolotska@gmail.com, ORCID 0009-0001-8490-9574.
Questions about a number in the paper are welcome; the fastest route is an
issue on this repository quoting the table or figure it comes from.
