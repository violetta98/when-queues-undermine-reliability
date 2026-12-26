#!/usr/bin/env bash
# Run from the laptop. Ships the artifact to a fresh instance, bootstraps it and
# starts the matrix detached, so the run survives closing the laptop.
#
#   bash cloud/launch.sh ubuntu@ec2-1-2-3-4.compute-1.amazonaws.com ~/.ssh/qlab.pem
#
# PLAN selects the matrix plan (default robustness). QLAB_DATA_DIRS, if set, is
# passed through for the cluster plan, which needs one data volume per node:
#
#   PLAN=cluster QLAB_DATA_DIRS=/data1,/data2,/data3 bash cloud/launch.sh ...
#
# Ships code only: runs/, work/ and analysis/out/ are left behind, so the
# instance starts with an empty dataset and the plan does not think the runs are
# already done. About 29 MiB.
set -euo pipefail

HOST=${1:?usage: launch.sh user@host [identity_file]}
PLAN=${PLAN:-robustness}
QLAB_DATA_DIRS=${QLAB_DATA_DIRS:-}
KEY=${2:-}
SSH=(ssh -o StrictHostKeyChecking=accept-new)
SCP=(scp -o StrictHostKeyChecking=accept-new)
[ -n "$KEY" ] && { SSH+=(-i "$KEY"); SCP+=(-i "$KEY"); }

cd "$(dirname "$0")/.."
ART=$(pwd)

echo "=== packing ==="
TAR=$(mktemp -t qlab).tar.gz
tar --exclude=runs --exclude=work --exclude=analysis/out \
    --exclude=runs-aws --exclude=work-aws --exclude=venv --exclude=.venv \
    --exclude=.per_message_cache --exclude=dataset.zip --exclude=.git \
    --exclude='*.log' --exclude=__pycache__ \
    -czf "$TAR" -C "$ART" .
du -h "$TAR" | awk '{print "  " $1}'

echo "=== copying ==="
"${SCP[@]}" "$TAR" "$HOST:/tmp/qlab.tar.gz"
# Unpacked into ~/artifact whatever the local folder is called.
"${SSH[@]}" "$HOST" 'rm -rf ~/artifact && mkdir ~/artifact && tar -xzf /tmp/qlab.tar.gz -C ~/artifact && rm /tmp/qlab.tar.gz'
rm -f "$TAR"

echo "=== bootstrapping ==="
"${SSH[@]}" "$HOST" 'bash ~/artifact/cloud/bootstrap.sh' 2>&1 | tail -20

echo "=== starting the matrix, detached ==="
# sg docker: picks up the new group without a second login. setsid detaches the
# matrix from this SSH session, so it keeps running after the connection drops.
"${SSH[@]}" "$HOST" "sg docker -c 'cd ~/artifact && rm -rf runs work && \
    python3 orchestrator/snapshot_env.py >/dev/null 2>&1; \
    setsid nohup env PLAN=$PLAN QLAB_DATA_DIRS=$QLAB_DATA_DIRS ./run_all.sh > run_aws.log 2>&1 < /dev/null &' " || true
sleep 20
"${SSH[@]}" "$HOST" 'tail -5 ~/artifact/run_aws.log' || true

cat <<NEXT

=== started ===

It is safe to close the laptop now. Check on it with:

  ${SSH[*]} $HOST 'tail -20 ~/artifact/run_aws.log'
  ${SSH[*]} $HOST 'ls ~/artifact/runs/*.timeline.csv | wc -l'   # one per run when done

When all runs are there, pull the data back and compare:

  ${SCP[*]} -r $HOST:~/artifact/runs ./aws-runs
  ${SCP[*]} $HOST:~/artifact/analysis/out/runs.csv ./aws-runs.csv
  ${SCP[*]} $HOST:~/artifact/env/host.json ./aws-host.json
  python3 cloud/compare_testbeds.py analysis/out/runs.csv aws-runs.csv

Then stop or terminate the instance in the console.
NEXT
