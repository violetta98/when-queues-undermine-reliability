"""Experiment configuration table.

Configurations are named by the bounding mechanism, not by the product, because
the same broker lands in a different class depending on how it is configured.

Workload invariants shared by every run:

    arrival rate        lambda = 1000 msg/s
    message size        1024 B
    useful lifetime     D     = 60 s
    nominal capacity    mu    = 2000 msg/s  (100 handlers x 50 ms service time)
    degraded capacity   mu_d  = mu / factor
    neighbour workload  200 msg/s on a second queue/topic of the same broker

The length bound L used by the bounded arms is mu_d * D, i.e. the largest
backlog whose tail message can still be processed before its deadline at the
degraded service rate. For factor 5 that is 400 * 60 = 24000 messages.
"""

import os

# Workload constants
RATE = 1000.0
SIZE = 1024
DEADLINE_MS = 60_000
# The age bound is set below the useful lifetime on purpose. A message removed
# exactly at its deadline is already useless, so TTL = D would be the wrong
# advice; it would also make the "was it still useful when removed" decision
# depend on timer jitter at the boundary.
AGE_BOUND_MS = 54_000
SERVICE_MS = 50.0
WORKERS = 100
NBR_RATE = 200.0
NBR_SERVICE_MS = 5.0
NBR_WORKERS = 20

# Default phase timing, in seconds from t0
WARMUP_SEC = 60
SLOW_SEC = 360
PUBLISH_SEC = 780
CONSUME_SEC = 900

# Container resource limits
RMQ_CPUS = "4"
RMQ_MEM = "1g"
# Left close to the image default (0.6 of the container's 1 GiB). A tighter
# watermark makes the node alarm at idle, because RabbitMQ 4.3 already uses
# 250-370 MiB with no backlog, and that would contaminate the baseline window.
# The experiment is driven through the disk alarm instead, which is the path
# classic queues actually take now that message bodies live on disk.
RMQ_MEM_WATERMARK = "700MiB"
# The alarm threshold is expressed as "leave this many bytes free". We set it
# relative to the free space observed on the data volume at run start, so the
# documented alarm path fires inside a ten-minute window instead of after
# hundreds of gigabytes. The mechanism is unmodified; only the threshold is
# scaled, and the measured value goes into the manifest.
# At 1 KiB and 600 msg/s the volume loses 0.71-0.72 MiB/s, more than the payload
# alone, so 60 MiB puts the alarm 76-81 s into the slow phase with 46k-48k in
# the queue -- early enough to watch the flapping and the purge.
RMQ_DISK_HEADROOM_BYTES = 60 * 1024 * 1024

KAFKA_CPUS = "4"
KAFKA_MEM = "2g"
KAFKA_HEAP = "-Xmx512m -Xms512m"

# Overrides exist only so the cluster arms can be smoke-tested on a laptop with
# less memory than the cloud host; every run manifest records the values used.
RMQ_MEM = os.environ.get("QLAB_RMQ_MEM", RMQ_MEM)
KAFKA_MEM = os.environ.get("QLAB_KAFKA_MEM", KAFKA_MEM)
KAFKA_HEAP = os.environ.get("QLAB_KAFKA_HEAP", KAFKA_HEAP)

LOAD_CPUS = "4"

MAIN = "main"
NBR = "nbr"
MAIN_GROUP = "main-cg"
NBR_GROUP = "nbr-cg"
PARTITIONS = 6
NBR_PARTITIONS = 3


def length_bound(factor: float) -> int:
    """L = mu_d * D, the bound derived in the model section."""
    mu_d = (WORKERS / SERVICE_MS) * 1000.0 / factor
    return int(round(mu_d * DEADLINE_MS / 1000.0))


# Quorum queues write every message to a shared write-ahead log and then to
# per-queue segment files, and their disk use does not follow queue depth the
# way classic queues' does. In a laptop smoke test on tmpfs the segments were
# not reclaimed within the run and a 60 MiB headroom raised the disk alarm for a
# bounded queue at low depth, which would have measured the testbed rather than
# the queue. Each node therefore gets 2 GiB, the order of a production margin,
# and per-node disk and memory are recorded every second (cluster_nodes.csv),
# so the margin each resource actually needed is reported rather than chosen.
# The log is capped at 64 MiB (raft.wal_max_size_bytes, the documented setting
# for small nodes): at the 512 MiB default it is held in memory and would trip
# the memory watermark of a 1 GiB node at once.
QQ_WAL_BYTES = 64 * 1024 * 1024
QQ_HEADROOM_BYTES = 2 * 1024 ** 3
QQ_CONF = f"raft.wal_max_size_bytes = {QQ_WAL_BYTES}"


# Each entry describes one arm of the comparison.
#   queue_args      RabbitMQ x-arguments for the main queue
#   topic_config    Kafka per-topic config for the main topic
#   deadline_check  consumer discards messages already past their deadline
#   lag_bp          Kafka producer-side lag backpressure threshold (0 = off)
#   operator_purge  orchestrator purges the main queue after a sustained alarm,
#                   which is what an on-call engineer does to clear the alarm
CONFIGS = {
    # ---- RabbitMQ -------------------------------------------------------
    "R-C1-unbounded": dict(
        broker="rabbit",
        label="unbounded",
        queue_args={},
        deadline_check=False,
        operator_purge=True,
    ),
    "R-C2-maxlen-drophead": dict(
        broker="rabbit",
        label="length bound, drop-head",
        queue_args={"x-max-length": "L"},
        deadline_check=False,
        operator_purge=True,
    ),
    "R-C3-reject-publish": dict(
        broker="rabbit",
        label="length bound, reject-publish",
        queue_args={"x-max-length": "L", "x-overflow": "reject-publish"},
        deadline_check=False,
        operator_purge=True,
    ),
    "R-C4-ttl": dict(
        broker="rabbit",
        label="age bound (TTL = 0.9 D)",
        queue_args={"x-message-ttl": AGE_BOUND_MS},
        deadline_check=False,
        operator_purge=True,
    ),
    "R-C5-combined": dict(
        broker="rabbit",
        label="age bound + reject-publish + consumer deadline check",
        queue_args={
            "x-message-ttl": AGE_BOUND_MS,
            "x-max-length": "L",
            "x-overflow": "reject-publish",
        },
        deadline_check=True,
        operator_purge=True,
    ),
    # ---- Kafka ----------------------------------------------------------
    # Kafka cannot reach the resource-exhaustion class on this testbed: filling
    # the data volume would take hundreds of gigabytes. Its class-1 arm is
    # therefore "retention longer than the run", which is how a default Kafka
    # topic behaves over a one-hour incident.
    "K-C1-long-retention": dict(
        broker="kafka",
        label="retention 7 d (effectively unbounded)",
        topic_config={"retention.ms": "604800000", "segment.bytes": "67108864"},
        deadline_check=False,
        lag_bp=0,
    ),
    "K-C2-short-retention": dict(
        broker="kafka",
        label="retention 120 s (silent deletion)",
        topic_config={
            "retention.ms": "120000",
            "segment.ms": "30000",
            "segment.bytes": "33554432",
        },
        deadline_check=False,
        lag_bp=0,
    ),
    "K-C3-lag-backpressure": dict(
        broker="kafka",
        label="producer-side lag backpressure",
        topic_config={"retention.ms": "604800000", "segment.bytes": "67108864"},
        deadline_check=False,
        lag_bp="L",
    ),
    "K-C4-consumer-deadline": dict(
        broker="kafka",
        label="consumer deadline check",
        topic_config={"retention.ms": "604800000", "segment.bytes": "67108864"},
        deadline_check=True,
        lag_bp=0,
    ),
    "K-C5-combined": dict(
        broker="kafka",
        label="retention 120 s + lag backpressure + deadline check",
        topic_config={
            "retention.ms": "120000",
            "segment.ms": "30000",
            "segment.bytes": "33554432",
        },
        deadline_check=True,
        lag_bp="L",
    ),
    # ---- arms added after the coverage review ------------------------------
    # The transferability claim is "time to alarm = headroom / backlog growth
    # rate", and it was measured at one headroom value only. This arm is
    # R-C1-unbounded with the headroom doubled: if the claim holds, the alarm
    # arrives at roughly twice the delay and the depth at alarm roughly doubles.
    # The bounds the model actually implies, as opposed to the textbook mu_d * D
    # that the other arms use. Service time during the slowdown is 250 ms, so
    # D - s = 59.75 s: drop-head needs lambda * 59.75 = 59750 and reject-publish
    # mu_d * 59.75 = 23900, minus the 200 messages in flight that x-max-length
    # does not count. Until these run, the rule derived in the results is
    # arithmetic rather than a measurement.
    "R-C10-maxlen-correct": dict(
        broker="rabbit",
        label="length bound from lambda, drop-head (L = lambda * (D - s))",
        queue_args={"x-max-length": 59750},
        deadline_check=False,
        operator_purge=True,
    ),
    "R-C11-reject-correct": dict(
        broker="rabbit",
        label="length bound from mu_d minus in-flight, reject-publish",
        queue_args={"x-max-length": 23700, "x-overflow": "reject-publish"},
        deadline_check=False,
        operator_purge=True,
    ),
    # 59750 messages at the measured 1.19 KiB is about 70 MiB, more than the
    # 60 MiB of headroom the other arms get, so R-C10 is expected to raise the
    # alarm. This arm gives it room, which separates "the correct bound does not
    # fit" from "the correct bound does not work".
    "R-C12-maxlen-correct-wide": dict(
        broker="rabbit",
        label="L = lambda * (D - s), drop-head, 120 MiB headroom",
        queue_args={"x-max-length": 59750},
        deadline_check=False,
        operator_purge=True,
        disk_headroom_bytes=120 * 1024 * 1024,
    ),
    "R-C9-wide-headroom": dict(
        broker="rabbit",
        label="unbounded, 120 MiB disk headroom",
        queue_args={},
        deadline_check=False,
        operator_purge=True,
        disk_headroom_bytes=120 * 1024 * 1024,
    ),
    # Kafka's byte bound, the direct counterpart of x-max-length with drop-head
    # semantics: oldest segments are deleted to keep the partition under the
    # cap. retention.bytes is per partition, so the total is divided by the
    # partition count to match R-C2's L = 24000 messages of 1 KiB.
    # segment.bytes is set to the smallest value Kafka accepts (1 MiB; smaller
    # is rejected outright), so the cap is four segments per partition and the
    # effective bound oscillates between 3 and 4 MiB. That floor is itself a
    # result: a byte bound in Kafka cannot be made as tight as a message bound
    # in RabbitMQ. retention.ms is left long so only the byte cap binds.
    "K-C7-retention-bytes": dict(
        broker="kafka",
        label="byte bound (retention.bytes), drop-head by volume",
        topic_config={
            "retention.ms": "604800000",
            "retention.bytes": str(4 * 1024 * 1024),
            "segment.bytes": str(1024 * 1024),
        },
        deadline_check=False,
        lag_bp=0,
    ),
    # ---- arms added to close gaps a reviewer would find --------------------
    # Quorum queues keep their index in memory rather than paging bodies to
    # disk, so the same unbounded configuration is expected to fail through a
    # different resource. The draft promised both queue types.
    "R-C6-quorum-unbounded": dict(
        broker="rabbit",
        label="unbounded, quorum queue",
        queue_args={"x-queue-type": "quorum"},
        deadline_check=False,
        operator_purge=True,
    ),
    # The length bound sized from nominal capacity instead of degraded capacity:
    # L = mu * D = 120000 rather than mu_d * D = 24000. This is the sizing
    # mistake the design rules warn about, measured instead of asserted.
    "R-C7-maxlen-from-mu": dict(
        broker="rabbit",
        label="length bound sized from mu, not mu_d",
        queue_args={"x-max-length": 120000},
        deadline_check=False,
        operator_purge=True,
    ),
    # Three times the consumer concurrency against a downstream that rate-limits
    # during the incident. Degraded capacity is identical to R-C1 by
    # construction: min(300/0.25, 400) = min(100/0.25, 400) = 400 msg/s. The
    # only difference is how many handlers are waiting on it, which is the first
    # remedy a reviewer will propose.
    "R-C8-more-consumers": dict(
        broker="rabbit",
        label="3x consumers, rate-limited downstream",
        queue_args={},
        deadline_check=False,
        operator_purge=True,
        workers=300,
        downstream_limit=400.0,
    ),
    "K-C6-retention-below-D": dict(
        broker="kafka",
        label="retention 30 s, shorter than D",
        topic_config={
            "retention.ms": "30000",
            "segment.ms": "15000",
            "segment.bytes": "16777216",
        },
        deadline_check=False,
        lag_bp=0,
    ),

    # ---- revision 1.2: arms requested by the pre-submission review ---------
    # (a) Replicated deployments. Three broker nodes, each with its own data
    # volume and the same per-node disk headroom as the single-node arms, so
    # the alarm threshold means the same thing per node. RabbitMQ uses quorum
    # queues (Raft, replicated to all three nodes, fsync before confirm);
    # Kafka uses replication factor 3, min.insync.replicas = 2 and acks=all,
    # which the producer already requests. Clients connect to the first node,
    # which is also the leader of both RabbitMQ queues, so the client path is
    # the single-node one and only the replication behind it changes.
    "R-C1-quorum-cluster": dict(
        disk_headroom_bytes=QQ_HEADROOM_BYTES,
        rabbit_conf=QQ_CONF,
        broker="rabbit",
        label="unbounded, quorum queue, 3-node cluster",
        queue_args={"x-queue-type": "quorum",
                    "x-queue-leader-locator": "client-local"},
        nbr_queue_args={"x-queue-type": "quorum",
                        "x-queue-leader-locator": "client-local"},
        deadline_check=False,
        operator_purge=True,
        cluster=3,
    ),
    "R-C5-quorum-cluster": dict(
        disk_headroom_bytes=QQ_HEADROOM_BYTES,
        rabbit_conf=QQ_CONF,
        broker="rabbit",
        label="age bound + reject-publish + deadline check, quorum queue, 3-node cluster",
        queue_args={
            "x-queue-type": "quorum",
            "x-queue-leader-locator": "client-local",
            "x-message-ttl": AGE_BOUND_MS,
            "x-max-length": "L",
            "x-overflow": "reject-publish",
        },
        nbr_queue_args={"x-queue-type": "quorum",
                        "x-queue-leader-locator": "client-local"},
        deadline_check=True,
        operator_purge=True,
        cluster=3,
    ),
    "K-C1-rf3-cluster": dict(
        broker="kafka",
        label="retention 7 d, 3 brokers, RF 3, min.insync.replicas 2",
        topic_config={"retention.ms": "604800000", "segment.bytes": "67108864"},
        deadline_check=False,
        lag_bp=0,
        cluster=3,
    ),
    "K-C4-rf3-cluster": dict(
        broker="kafka",
        label="consumer deadline check, 3 brokers, RF 3, min.insync.replicas 2",
        topic_config={"retention.ms": "604800000", "segment.bytes": "67108864"},
        deadline_check=True,
        lag_bp=0,
        cluster=3,
    ),
    # (a2) The resource limit on a cluster. On quorum queues the disk use of
    # a node follows the write-ahead log and segment compaction, not the
    # backlog: in the R-C1/R-C5 cluster runs both arms swung between 0 and
    # about 400 MiB per node, so a disk threshold cannot separate them. Memory
    # does: the unbounded queue grew past 650 MiB on every node while the
    # bounded one stayed near 300 MiB. A 450 MiB watermark is therefore the
    # cluster analogue of the 60 MiB disk headroom on a single node.
    "R-C1-quorum-cluster-mem": dict(
        disk_headroom_bytes=QQ_HEADROOM_BYTES,
        rabbit_conf=QQ_CONF,
        mem_watermark="450MiB",
        broker="rabbit",
        label="unbounded, quorum queue, 3-node cluster, 450 MiB memory watermark",
        queue_args={"x-queue-type": "quorum",
                    "x-queue-leader-locator": "client-local"},
        nbr_queue_args={"x-queue-type": "quorum",
                        "x-queue-leader-locator": "client-local"},
        deadline_check=False,
        operator_purge=True,
        cluster=3,
    ),
    "R-C5-quorum-cluster-mem": dict(
        disk_headroom_bytes=QQ_HEADROOM_BYTES,
        rabbit_conf=QQ_CONF,
        mem_watermark="450MiB",
        broker="rabbit",
        label="R-C5, quorum queue, 3-node cluster, 450 MiB memory watermark",
        queue_args={
            "x-queue-type": "quorum",
            "x-queue-leader-locator": "client-local",
            "x-message-ttl": AGE_BOUND_MS,
            "x-max-length": "L",
            "x-overflow": "reject-publish",
        },
        nbr_queue_args={"x-queue-type": "quorum",
                        "x-queue-leader-locator": "client-local"},
        deadline_check=True,
        operator_purge=True,
        cluster=3,
    ),
    # (a3) A node failure during the slowdown. One follower (never the node the
    # clients use, which leads the RabbitMQ queues) is killed 120 s into the
    # slowdown and started again 120 s later. A majority stays up, so confirms
    # continue; the question is whether the bound still decides what is lost.
    "R-C5-quorum-cluster-kill": dict(
        disk_headroom_bytes=QQ_HEADROOM_BYTES,
        rabbit_conf=QQ_CONF,
        broker="rabbit",
        label="R-C5, quorum queue, 3-node cluster, follower killed 180-300 s",
        queue_args={
            "x-queue-type": "quorum",
            "x-queue-leader-locator": "client-local",
            "x-message-ttl": AGE_BOUND_MS,
            "x-max-length": "L",
            "x-overflow": "reject-publish",
        },
        nbr_queue_args={"x-queue-type": "quorum",
                        "x-queue-leader-locator": "client-local"},
        deadline_check=True,
        operator_purge=True,
        cluster=3,
        node_kill=(1, 180.0, 300.0),
    ),
    "K-C4-rf3-cluster-kill": dict(
        broker="kafka",
        label="K-C4 on 3 brokers, RF 3, broker 3 killed 180-300 s",
        topic_config={"retention.ms": "604800000", "segment.bytes": "67108864"},
        deadline_check=True,
        lag_bp=0,
        cluster=3,
        node_kill=(2, 180.0, 300.0),
    ),
    # (b) A second prefetch-to-worker ratio. Prefetch 400 for 100 workers
    # instead of 200. Equation 5 was fitted where P/W = 2; these arms test its
    # predictions where it was not fitted. With the R-C11 bound unchanged,
    # T_reject = (23700 + 400) / 399 = 60.4 s, so the model predicts that the
    # rule which met the deadline at P = 200 now misses it by about 0.4 s;
    # the bound recomputed from Equation 4 for P = 400 (23900 - 400 = 23500)
    # should meet it again. Drop-head: T_drop = 59.75 + 400/399 = 60.75 s,
    # about 0.5 s later than R-C12 at P = 200.
    "R-C11-prefetch4": dict(
        broker="rabbit",
        label="R-C11 bound (23700), reject-publish, prefetch 4 x workers",
        queue_args={"x-max-length": 23700, "x-overflow": "reject-publish"},
        deadline_check=False,
        operator_purge=True,
        prefetch=400,
    ),
    "R-C11-prefetch4-eq4": dict(
        broker="rabbit",
        label="bound from Eq. 4 for P = 400 (23500), reject-publish, prefetch 4 x workers",
        queue_args={"x-max-length": 23500, "x-overflow": "reject-publish"},
        deadline_check=False,
        operator_purge=True,
        prefetch=400,
    ),
    "R-C12-prefetch4": dict(
        broker="rabbit",
        label="R-C12 bound (59750), drop-head, 120 MiB headroom, prefetch 4 x workers",
        queue_args={"x-max-length": 59750},
        deadline_check=False,
        operator_purge=True,
        disk_headroom_bytes=120 * 1024 * 1024,
        prefetch=400,
    ),
    # (c) Variable arrivals with the same mean. Poisson arrivals whose rate
    # follows 1000 * (1 + 0.5 sin(2 pi t / 60 s)), so the publish window holds
    # eleven whole periods and the slowdown six. The seed is the replicate
    # number, so each replicate is a different but reproducible draw. The
    # neighbour keeps its constant 200 msg/s. Prediction from Equation 4: the
    # reject-publish bound depends on mu_d only and should still hold; the
    # drop-head bound depends on lambda and should miss the deadline in the
    # troughs, where a message waits L / lambda(t) > L / mean(lambda).
    "R-C2-variable": dict(
        broker="rabbit",
        label="length bound mu_d * D, drop-head, variable arrivals",
        queue_args={"x-max-length": "L"},
        deadline_check=False,
        operator_purge=True,
        profile="nhpp:60:0.5",
    ),
    "R-C5-variable": dict(
        broker="rabbit",
        label="age bound + reject-publish + deadline check, variable arrivals",
        queue_args={
            "x-message-ttl": AGE_BOUND_MS,
            "x-max-length": "L",
            "x-overflow": "reject-publish",
        },
        deadline_check=True,
        operator_purge=True,
        profile="nhpp:60:0.5",
    ),
    "R-C11-variable": dict(
        broker="rabbit",
        label="R-C11 bound (23700), reject-publish, variable arrivals",
        queue_args={"x-max-length": 23700, "x-overflow": "reject-publish"},
        deadline_check=False,
        operator_purge=True,
        profile="nhpp:60:0.5",
    ),
    "R-C12-variable": dict(
        broker="rabbit",
        label="R-C12 bound (59750), drop-head, 120 MiB headroom, variable arrivals",
        queue_args={"x-max-length": 59750},
        deadline_check=False,
        operator_purge=True,
        disk_headroom_bytes=120 * 1024 * 1024,
        profile="nhpp:60:0.5",
    ),
    # ---- Version 1.3 -----------------------------------------------------
    # (d) The drop-head limit sized directly from Equation 5 with a margin.
    # Zero slack needs L <= lambda (D - P / mu_d) = 1000 (60 - 0.5) = 59500;
    # 58000 keeps 1.5 s at a constant rate and, by the R-C12-variable result
    # (0.73 s lost to the troughs), about 0.8 s under variable arrivals.
    # Prediction: every served message on time, on-time share about 76%,
    # close to the 76.4% an ideal scheduler could reach.
    "R-C13-maxlen-eq5": dict(
        broker="rabbit",
        label="L = lambda (D - P/mu_d) - 1.5 s margin (58000), drop-head, 120 MiB headroom",
        queue_args={"x-max-length": 58000},
        deadline_check=False,
        operator_purge=True,
        disk_headroom_bytes=120 * 1024 * 1024,
    ),
    "R-C13-variable": dict(
        broker="rabbit",
        label="R-C13 bound (58000), drop-head, 120 MiB headroom, variable arrivals",
        queue_args={"x-max-length": 58000},
        deadline_check=False,
        operator_purge=True,
        disk_headroom_bytes=120 * 1024 * 1024,
        profile="nhpp:60:0.5",
    ),
    # (e) A slowdown stronger than the bound was sized for. Both limits stay as
    # sized for the fivefold slowdown (24000 and 23700) while the consumer slows
    # tenfold (mu_d = 200/s). Prediction: R-C11 admits messages that wait
    # (23700 + 200) / 200 = 119.5 s and finish about 60 s late; the TTL of
    # R-C5 removes them at 54 s, so nothing is processed late.
    "R-C5-overload": dict(
        broker="rabbit",
        label="R-C5 sized for 5x (TTL 0.9 D, 24000, reject-publish, check), run at 10x",
        queue_args={
            "x-message-ttl": AGE_BOUND_MS,
            "x-max-length": 24000,
            "x-overflow": "reject-publish",
        },
        deadline_check=True,
        operator_purge=True,
    ),
    "R-C11-overload": dict(
        broker="rabbit",
        label="R-C11 bound sized for 5x (23700), reject-publish, run at 10x",
        queue_args={"x-max-length": 23700, "x-overflow": "reject-publish"},
        deadline_check=False,
        operator_purge=True,
    ),
    # ---- Version 1.4 -----------------------------------------------------
    # (f) Drop-head under a slowdown and under slow swings in the arrival rate.
    # A message crosses a full drop-head queue in about L / lambda, whatever the
    # consumer does, so R-C13 should keep its slack at a tenfold slowdown
    # (Eq. 5: 58000 / 1000 + 200 / 200 = 59 s, slack +1 s). Under swings slower
    # than the lifetime the troughs stretch the crossing to about L / lambda_min:
    # with a 330 s period (two full cycles of the 660 s publishing window, so the
    # mean rate stays 1000/s) the fluid model gives about 10% late and a worst
    # slack near -42 s. Sizing by lambda_min = 500/s, L <= 500 (60 - 0.5) = 29750,
    # keeps every message on time; so does a TTL just under the deadline on top
    # of the drop-head limit (58 s: 60 - 58 - 200/400 leaves 1.5 s).
    "R-C13-overload": dict(
        broker="rabbit",
        label="R-C13 bound (58000), drop-head, 120 MiB headroom, run at 10x",
        queue_args={"x-max-length": 58000},
        deadline_check=False,
        operator_purge=True,
        disk_headroom_bytes=120 * 1024 * 1024,
    ),
    "R-C13-slowswing": dict(
        broker="rabbit",
        label="R-C13 bound (58000), drop-head, 120 MiB headroom, 330 s swings",
        queue_args={"x-max-length": 58000},
        deadline_check=False,
        operator_purge=True,
        disk_headroom_bytes=120 * 1024 * 1024,
        profile="nhpp:330:0.5",
    ),
    "R-C13-lmin-slowswing": dict(
        broker="rabbit",
        label="L = lambda_min (D - P/mu_d) (29750), drop-head, 330 s swings",
        queue_args={"x-max-length": 29750},
        deadline_check=False,
        operator_purge=True,
        disk_headroom_bytes=120 * 1024 * 1024,
        profile="nhpp:330:0.5",
    ),
    "R-C14-ttl-drop": dict(
        broker="rabbit",
        label="TTL 58 s + drop-head 58000, 120 MiB headroom",
        queue_args={"x-message-ttl": 58_000, "x-max-length": 58000},
        deadline_check=False,
        operator_purge=True,
        disk_headroom_bytes=120 * 1024 * 1024,
    ),
    "R-C14-slowswing": dict(
        broker="rabbit",
        label="TTL 58 s + drop-head 58000, 120 MiB headroom, 330 s swings",
        queue_args={"x-message-ttl": 58_000, "x-max-length": 58000},
        deadline_check=False,
        operator_purge=True,
        disk_headroom_bytes=120 * 1024 * 1024,
        profile="nhpp:330:0.5",
    ),
}


def resolve(name: str, factor: float) -> dict:
    """Substitute the derived length bound L into a configuration."""
    cfg = {k: (dict(v) if isinstance(v, dict) else v) for k, v in CONFIGS[name].items()}
    L = length_bound(factor)
    for key in ("queue_args", "nbr_queue_args"):
        for k, v in cfg.get(key, {}).items():
            if v == "L":
                cfg[key][k] = L
    if cfg.get("lag_bp") == "L":
        cfg["lag_bp"] = L
    cfg["length_bound"] = L
    cfg["name"] = name
    return cfg
