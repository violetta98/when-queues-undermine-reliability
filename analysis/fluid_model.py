#!/usr/bin/env python3
"""Fluid model of Section 3.1 against the measurements: Table A1.

    python3 analysis/fluid_model.py            # writes data/tables/tableA1_model_check.csv

The on-time shares are produced by a cohort simulation of the model with a
5 ms step: arrivals at 1000/s, a consumer with 100 workers and a prefetch of
200, the slowdown from 60 s to 420 s, and the bound of each configuration. The
service rates are the measured ones (analysis/per_message.py prints them):
RabbitMQ 399.09/s slowed and 50.29 ms per message otherwise, Kafka 396.4/s and
50.54 ms. For K2 and K6 the retention bound is the measured median age at
removal from Table 4, because segment deletion is not modelled.

The simulation covers the eight configurations in which neither a disk alarm
nor batched fetching by the client decides the outcome: R2, R3, R5, R11, R12,
K1, K2, K6. R1, R4, R9 and K4 are left out.

The remaining rows are closed forms: removals under drop-head, the time to the
disk alarm from the headroom and 1.22 KiB per message on disk, and the
worst-case time in system from Equation 5 with the service rate measured in
the fill phase (data/tables/service_and_fill_ec2.csv).

Standard library only.
"""

import csv
import statistics as st
from collections import deque
from pathlib import Path


def sim(L=None, mode=None, ttl=None, ret=None, check=False, P=200, W=100, factor=5, slow=(60,420), stop=660, end=720,
        lam=1000.0, mu=2000.0, mud=None, D=60.0, dt=0.005, alarm_depth=None, recheck=10.0, purge_after=60.0, max_purges=3, buf=1.0):
    q=deque()   # broker ready: [t_arr,count]
    c=deque()   # in service (W)
    w=deque()   # prefetched, waiting for a worker (P-W)
    cn=0.0; qn=0.0; wn=0.0
    out=dict(on=0.0,dead=0.0,useful=0.0,late_rm=0.0,ref=0.0,disc=0.0,shed=0.0,rem=0.0)
    t=0.0; alarm=False; alarm_acc=0.0; next_check=0.0; purges=0; pbuf=0.0; t_alarm=None; worst=1e9
    n=int(end/dt)
    for i in range(n):
        t=i*dt
        rate = (mud if mud else mu/factor) if slow[0]<=t<slow[1] else mu
        # alarm logic (RabbitMQ node-wide)
        if alarm_depth is not None:
            depth=qn+cn+wn
            if not alarm and depth>=alarm_depth:
                alarm=True; next_check=t+recheck
                if t_alarm is None: t_alarm=t-slow[0]
            elif alarm and t>=next_check:
                if depth<alarm_depth: alarm=False
                else: next_check=t+recheck
            if alarm:
                alarm_acc+=dt
                if alarm_acc>=purge_after*(purges+1) and purges<max_purges:
                    for ta,cnt in q:
                        if t-ta<D: out['useful']+=cnt
                        else: out['late_rm']+=cnt
                    q.clear(); qn=0.0; purges+=1
        # arrivals
        if t<stop:
            a=lam*dt
            if alarm:
                room=max(0.0,lam*buf-pbuf); take=min(a,room); pbuf+=take; out['shed']+=a-take
            else:
                a+=pbuf; pbuf=0.0   # buffered output flushed (arrival time approximated as now)
                if L is not None and mode=='reject':
                    room=max(0.0,L-qn); acc=min(a,room); out['ref']+=a-acc; a=acc
                if a>0: q.append([t,a]); qn+=a
                if L is not None and mode=='drop':
                    ex=qn-L
                    while ex>1e-9:
                        h=q[0]; d=min(ex,h[1]); h[1]-=d; qn-=d; ex-=d
                        if t-h[0]<D: out['useful']+=d
                        else: out['late_rm']+=d
                        if h[1]<=1e-12: q.popleft()
        # age-based removal
        lim=ttl if ttl is not None else ret
        if lim is not None:
            while q and t-q[0][0]>=lim:
                h=q.popleft(); qn-=h[1]
                if t-h[0]<D: out['useful']+=h[1]
                else: out['late_rm']+=h[1]
        # deliver into prefetch buffer (waiting stage)
        room=(P-W)-wn
        while room>1e-9 and q:
            h=q[0]; d=min(room,h[1]); w.append([h[0],d]); wn+=d; room-=d
            h[1]-=d; qn-=d
            if h[1]<=1e-12: q.popleft()
        # workers pick up (deadline check here)
        room=W-cn
        while room>1e-9 and (w or (P==W and q)):
            src=w if w else q
            h=src[0]; d=min(room,h[1])
            if check and t-h[0]>D:
                out['disc']+=d
            else:
                c.append([h[0],d]); cn+=d; room-=d
            h[1]-=d
            if src is w: wn-=d
            else: qn-=d
            if h[1]<=1e-12: src.popleft()
        # service
        s=rate*dt
        while s>1e-9 and c:
            h=c[0]; d=min(s,h[1]); h[1]-=d; cn-=d; s-=d
            slack=h[0]+D-(t+dt)
            if slack>=0: out['on']+=d
            else: out['dead']+=d
            if qn>0 or wn>0: worst=min(worst,slack)
            if h[1]<=1e-12: c.popleft()
    out['rem']=qn+cn+wn+pbuf
    tot=lam*stop
    r={k:100*v/tot for k,v in out.items()}
    r['purges']=purges; r['t_alarm']=t_alarm; r['worst']=worst
    return r


ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
LAM, MU_D_NOMINAL, D, P = 1000.0, 400.0, 60.0, 200
RAB = dict(mud=399.09, mu=100 / 0.05029)
KAF = dict(mud=396.4, mu=100 / 0.05054, P=100)
LONG = {
    "R2": dict(L=24000, mode="drop", **RAB),
    "R3": dict(L=24000, mode="reject", **RAB),
    "R5": dict(L=24000, mode="reject", ttl=54, check=True, **RAB),
    "R11": dict(L=23700, mode="reject", **RAB),
    "R12": dict(L=59750, mode="drop", **RAB),
    "K1": dict(**KAF),
    "K2": dict(ret=129.66, **KAF),
    "K6": dict(ret=37.79, **KAF),
}
SHORT = dict(slow=(60, 150), stop=240, end=300)
DIRS = {"R1": "R-C1-unbounded", "R2": "R-C2-maxlen-drophead", "R3": "R-C3-reject-publish",
        "R5": "R-C5-combined", "R9": "R-C9-wide-headroom", "R11": "R-C11-reject-correct",
        "R12": "R-C12-maxlen-correct-wide", "K1": "K-C1-long-retention",
        "K2": "K-C2-short-retention", "K6": "K-C6-retention-below-D"}


def runs(rows, arm, scenario="A", factor=5.0):
    return [r for r in rows if r["config"] == DIRS[arm] and r["scenario"] == scenario
            and float(r["factor"]) == factor]


def share(rows, col):
    return st.median(100 * float(r[col]) / float(r["produced"]) for r in rows)


def main():
    ec2 = list(csv.DictReader(open(DATA / "ec2-runs.csv")))
    out = [["quantity", "arm", "predicted", "measured"]]

    for arm, kw in LONG.items():
        out.append(["on-time share, long slowdown, %", arm, f"{sim(**kw)['on']:.2f}",
                    f"{share(runs(ec2, arm), 'processed_useful'):.2f}"])

    fill_s = 24000 / (LAM - MU_D_NOMINAL)                     # seconds until the limit is reached
    removed = sum(int(float(r["lost_useful"])) + int(float(r["lost_expired"])) for r in runs(ec2, "R2"))
    out.append(["removals over three runs", "R2", f"{3 * (LAM - MU_D_NOMINAL) * (360 - fill_s):.0f}", removed])

    out.append(["useful loss, short slowdown, %", "R2",
                f"{sim(L=24000, mode='drop', **RAB, **SHORT)['useful']:.2f}",
                f"{share(runs(ec2, 'R2', 'B'), 'lost_useful'):.2f}"])
    out.append(["refused, short slowdown, %", "R3",
                f"{sim(L=24000, mode='reject', **RAB, **SHORT)['ref']:.2f}",
                f"{share(runs(ec2, 'R3', 'B'), 'nacked'):.2f}"])

    def alarm(arm, factor=5.0):
        return st.median(float(r["time_to_alarm_s"]) for r in runs(ec2, arm, factor=factor))

    kib_per_msg = 1.22
    for arm, headroom_mib in (("R1", 60), ("R9", 120)):
        out.append(["time to alarm, s", arm,
                    f"{headroom_mib * 1024 / ((LAM - MU_D_NOMINAL) * kib_per_msg):.0f}", f"{alarm(arm):.1f}"])
    out.append(["time to alarm, tenfold relative to fivefold", "R1",
                f"{(LAM - MU_D_NOMINAL) / (LAM - MU_D_NOMINAL / 2):.2f}",
                f"{alarm('R1', 10.0) / alarm('R1'):.3f}"])

    fit = list(csv.DictReader(open(DATA / "tables" / "service_and_fill_ec2.csv")))
    mu_d = st.median(float(r["fill_rate_per_s"]) for r in fit if r["used_in_fit"] == "1")
    slack = {r["arm"]: float(r["worst_slack_median_s"])
             for r in csv.DictReader(open(DATA / "tables" / "table5_slack.csv")) if r["testbed"] == "ec2"}
    for arm, limit, policy in (("R2", 24000, "drop"), ("R12", 59750, "drop"),
                               ("R3", 24000, "reject"), ("R11", 23700, "reject")):
        t = limit / LAM + P / mu_d if policy == "drop" else (limit + P) / mu_d   # Equation 5
        out.append(["worst-case time in system, s", arm, f"{t:.2f}", f"{D - slack[arm]:.2f}"])

    path = DATA / "tables" / "tableA1_model_check.csv"
    with open(path, "w", newline="") as fh:
        csv.writer(fh).writerows(out)
    for row in out:
        print("%-46s %-4s %10s %10s" % tuple(row))
    print(f"\nservice rate from the fill phase: {mu_d:.2f} /s")
    print("wrote", path)


if __name__ == "__main__":
    main()
