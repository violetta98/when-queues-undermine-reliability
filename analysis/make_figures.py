#!/usr/bin/env python3
"""Figures 1-6 and A1 as they appear in the paper.

    python3 analysis/make_figures.py                  # writes figures/Figure_*.png, .svg, .pdf
    python3 analysis/make_figures.py RUNS_CSV FIGDATA OUT_DIR

One style for all figures: one font and size, no titles inside the plot,
horizontal axis titles, one palette, 600 dpi. Inputs:

  data/ec2-runs.csv   per-run summaries: Figures 2, 4 and A1
  data/figdata.json   per-second timelines and the slack distribution behind
                      Figures 3, 5 and 6, extracted from the per-message
                      records by analysis/figdata.py

Figure 1 is a diagram and uses no data. analysis/report.py draws earlier
versions of Figures 2-6 from the same sources.

Needs matplotlib (requirements.txt).
"""
import collections
import csv
import json
import statistics
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, Rectangle
from matplotlib.ticker import FuncFormatter

ROOT = Path(__file__).resolve().parent.parent
if len(sys.argv) == 4:
    RUNS_CSV, FIGDATA, OUT = sys.argv[1], sys.argv[2], sys.argv[3]
else:
    RUNS_CSV, FIGDATA, OUT = ROOT / "data" / "ec2-runs.csv", ROOT / "data" / "figdata.json", ROOT / "figures"
Path(OUT).mkdir(parents=True, exist_ok=True)
W = 5.4          # inches, MDPI text-column width
FS = 8           # one font size everywhere
INK, INK2, GRID = "#0b0b0b", "#52514e", "#e6e5e0"
C = {"blue": "#2a78d6", "orange": "#eb6834", "aqua": "#1baf7a", "yellow": "#eda100",
     "magenta": "#e87ba4", "violet": "#6250d6", "red": "#e34948", "neutral": "#c9c8c2"}
plt.rcParams.update({
    "font.family": "DejaVu Sans", "font.size": FS, "axes.labelsize": FS, "axes.titlesize": FS,
    "xtick.labelsize": FS, "ytick.labelsize": FS, "legend.fontsize": FS,
    "axes.edgecolor": INK2, "axes.linewidth": 0.6, "xtick.color": INK2, "ytick.color": INK2,
    "text.color": INK, "axes.labelcolor": INK, "xtick.major.width": 0.6, "ytick.major.width": 0.6,
    "axes.spines.top": False, "axes.spines.right": False, "savefig.dpi": 600, "figure.dpi": 150,
    "svg.fonttype": "none", "svg.hashsalt": "when-queues", "legend.frameon": False, "axes.axisbelow": True,
    "figure.constrained_layout.use": True})

ORDER = ["R-C1-unbounded", "R-C2-maxlen-drophead", "R-C3-reject-publish", "R-C4-ttl", "R-C5-combined",
         "K-C1-long-retention", "K-C2-short-retention", "K-C4-consumer-deadline", "K-C6-retention-below-D",
         "R-C9-wide-headroom", "R-C11-reject-correct", "R-C12-maxlen-correct-wide"]
SHORT = {"R-C1-unbounded": "R1 unbounded", "R-C2-maxlen-drophead": "R2 L = 24,000, drop-head",
         "R-C3-reject-publish": "R3 L = 24,000, reject", "R-C4-ttl": "R4 TTL 54 s",
         "R-C5-combined": "R5 TTL + reject + check", "K-C1-long-retention": "K1 retention 7 d",
         "K-C2-short-retention": "K2 retention 120 s", "K-C4-consumer-deadline": "K4 consumer check",
         "K-C6-retention-below-D": "K6 retention 30 s", "R-C9-wide-headroom": "R9 unbounded, 2× headroom",
         "R-C11-reject-correct": "R11 L = 23,700, reject", "R-C12-maxlen-correct-wide": "R12 L = 59,750, drop-head"}

rows = list(csv.DictReader(open(RUNS_CSV)))
fd = json.load(open(FIGDATA))
longA = collections.defaultdict(list)
for r in rows:
    if r["scenario"] == "A" and float(r["factor"]) == 5:
        longA[r["config"]].append(r)

def ytitle(ax, text):
    ax.set_ylabel("")
    ax.set_title(text, loc="left", fontsize=FS, fontweight="normal", color=INK, pad=5)

def thousands(ax, axis="y"):
    f = FuncFormatter(lambda v, _: f"{v:,.0f}")
    (ax.yaxis if axis == "y" else ax.xaxis).set_major_formatter(f)

def save(fig, name):
    # no timestamps or random ids, so that a rerun leaves the files unchanged
    meta = {"png": None, "svg": {"Date": None}, "pdf": {"CreationDate": None}}
    for ext in ("png", "svg", "pdf"):
        fig.savefig(f"{OUT}/{name}.{ext}", metadata=meta[ext])
    plt.close(fig)

# ---------------------------------------------------------------- Figure 1: harness
def fig1():
    fig, ax = plt.subplots(figsize=(7.0, 3.05)); ax.set_xlim(-4, 140); ax.set_ylim(0, 61); ax.axis("off")
    def box(x, y, w, h, text, fill="#f4f3ef", edge=INK2, lw=0.6):
        ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.2,rounding_size=1.5", fc=fill, ec=edge, lw=lw))
        ax.text(x + w / 2, y + h / 2, text, ha="center", va="center", linespacing=1.3)
    def arrow(p, q, ls="-", col=INK2):
        ax.annotate("", xy=q, xytext=p, arrowprops=dict(arrowstyle="-|>", lw=0.7, color=col, linestyle=ls,
                                                         shrinkA=0, shrinkB=0, mutation_scale=7))
    dot = (0, (1, 2)); accent = "#dbe9fa"
    ax.add_patch(Rectangle((38, 14.5), 34, 38.5, fill=False, ec=INK2, lw=0.6, ls=(0, (4, 3))))
    ax.text(55, 54, "Broker container: RabbitMQ or Kafka", ha="center", va="bottom", color=INK2)
    box(2, 39, 28, 10, "Neighbour producer\n200 msg/s")
    box(41, 37.5, 28, 13, "Neighbour queue\nor topic,\nnever bounded")
    box(80, 39, 28, 10, "Neighbour consumer\nnever slowed")
    box(2, 16.5, 28, 17, "Producer\n1000 msg/s, 1 KiB\nheader: seq,\ncreated, deadline", fill=accent, edge=C["blue"])
    box(41, 18.5, 28, 13, "Queue or topic\nunder test, bound\nper configuration", fill=accent, edge=C["blue"])
    box(80, 16.5, 28, 17, "Consumer\n100 workers,\nprefetch 200, service\n50 ms → 250 ms", fill=accent, edge=C["blue"])
    box(35, 0.8, 40, 9.6, "Probe, 1 s: depth, lag, log start\noffset, alarms, operator purge")
    box(114, 36, 25, 13, "Per-message\nrecords and per-\nsecond timeline", fill="#ffffff")
    box(114, 16.5, 25, 10, "Independent verifier\nno shared code")
    arrow((30, 44), (41, 44)); arrow((69, 44), (80, 44))
    arrow((30, 25), (41, 25)); arrow((69, 25), (80, 25))
    arrow((55, 10.4), (55, 14.5), ls=(0, (3, 2)))
    ax.plot([2, -2.2, -2.2, 126.5], [25, 25, 58.5, 58.5], lw=0.7, color=INK2, ls=dot); arrow((126.5, 58.5), (126.5, 49.3), ls=dot)
    arrow((108, 28), (114, 37), ls=dot)
    ax.plot([75, 111, 111], [5.5, 5.5, 33], lw=0.7, color=INK2, ls=dot); arrow((111, 33), (114, 36.5), ls=dot)
    arrow((126.5, 36), (126.5, 26.8))
    save(fig, "Figure_1_harness")

# ---------------------------------------------------------------- Figure 2: fate of every attempt
def fig2():
    keys = [("processed_useful", "processed on time", C["blue"]),
            ("processed_dead", "processed after deadline, dead work", C["yellow"]),
            ("lost_useful", "removed while useful", C["red"]),
            ("lost_expired", "removed after deadline", C["violet"]),
            ("refused", "refused or shed at publish", C["aqua"]),
            ("remaining", "still queued at end", C["neutral"])]
    fig, ax = plt.subplots(figsize=(W, 3.5))
    y = list(range(len(ORDER)))[::-1]
    left = [0.0] * len(ORDER)
    for key, label, col in keys:
        vals = []
        for c in ORDER:
            v = []
            for s in longA[c]:
                n = float(s["produced"])
                if key == "refused":
                    v.append((float(s["nacked"]) + float(s["rejected_local_bp"]) + float(s["shed"])) / n)
                else:
                    v.append(float(s[key]) / n)
            vals.append(100 * statistics.median(v))
        ax.barh(y, vals, left=left, height=0.62, color=col, edgecolor="white", linewidth=1.0, label=label)
        left = [a + b for a, b in zip(left, vals)]
    ax.set_yticks(y); ax.set_yticklabels([SHORT[c] for c in ORDER], color=INK)
    ax.tick_params(axis="y", length=0); ax.spines["left"].set_visible(False)
    ax.set_xlim(0, 100); ax.set_xlabel("share of publish attempts, %")
    ax.xaxis.grid(True, color=GRID, lw=0.6)
    fig.legend(loc="outside upper left", ncol=2, columnspacing=1.2, handlelength=1.2, handleheight=0.9)
    save(fig, "Figure_2_outcomes")

# ---------------------------------------------------------------- Figure 3: backlog over time
def fig3():
    picks = [("R-C1-unbounded", "R1 unbounded", C["blue"]),
             ("R-C2-maxlen-drophead", "R2 L = 24,000, drop-head", C["orange"]),
             ("R-C12-maxlen-correct-wide", "R12 L = 59,750, drop-head", C["aqua"]),
             ("R-C4-ttl", "R4 TTL 54 s", C["yellow"])]
    fig, ax = plt.subplots(figsize=(W, 2.9))
    ax.axvspan(60, 420, color="#000000", alpha=0.045, lw=0)
    for cfg, label, col in picks:
        d = fd["backlog"][cfg]
        for t in d["alarm_on"]:
            ax.axvline(t, color=col, lw=0.7, ls=(0, (1, 2)), alpha=0.8)
        ax.plot(d["x"], d["y"], color=col, lw=1.3, label=label, solid_joinstyle="round")
        for t, depth in d["purge"]:
            ax.plot([t], [depth], marker="v", ms=6, color=col, mec="white", mew=0.8, ls="none", zorder=5)
    ax.set_ylim(0, 72000); ax.set_xlim(-10, 730)
    ax.text(66, 70500, "slowdown, service time × 5", ha="left", va="top", color=INK2, bbox=dict(fc="#f4f4f4", ec="none", pad=1.5))
    ax.yaxis.grid(True, color=GRID, lw=0.6); thousands(ax)
    ax.set_xlabel("time since start of run, s"); ytitle(ax, "messages in queue")
    fig.legend(loc="outside upper right", ncol=2, handlelength=1.6, columnspacing=1.4)
    save(fig, "Figure_3_backlog")

# ---------------------------------------------------------------- Figure 4: neighbour latency
def fig4():
    base, slow = [], []
    for c in ORDER:
        base.append(statistics.median([float(s["nbr_confirm_p99_baseline_ms"]) for s in longA[c]]))
        slow.append(statistics.median([float(s["nbr_confirm_p99_slow_ms"]) for s in longA[c]]))
    fig, ax = plt.subplots(figsize=(W, 3.5))
    y = list(range(len(ORDER)))[::-1]
    h = 0.34
    ax.barh([i + h / 2 + 0.02 for i in y], [b - 0.3 for b in base], height=h, left=0.3, color=C["blue"], label="before the slowdown")
    ax.barh([i - h / 2 - 0.02 for i in y], [v - 0.3 for v in slow], height=h, left=0.3, color=C["orange"], label="during the slowdown")
    ax.set_xscale("log"); ax.set_xlim(0.3, 30000)
    ax.set_xticks([1, 10, 100, 1000, 10000]); ax.set_xticklabels(["1", "10", "100", "1,000", "10,000"])
    ax.minorticks_off()
    ax.set_yticks(y); ax.set_yticklabels([SHORT[c] for c in ORDER], color=INK)
    ax.tick_params(axis="y", length=0); ax.spines["left"].set_visible(False)
    ax.xaxis.grid(True, color=GRID, lw=0.6)
    ax.set_xlabel("publish-confirm p99 of the neighbour queue, ms, log scale")
    fig.legend(loc="outside upper left", ncol=2, handlelength=1.2, handleheight=0.9)
    save(fig, "Figure_4_neighbor")

# ---------------------------------------------------------------- Figure 5: Kafka offsets
def fig5():
    k = fd["kafka"]
    fig, ax = plt.subplots(figsize=(W, 2.7))
    ax.fill_between(k["x"], k["com"], k["start"], where=[s > c for s, c in zip(k["start"], k["com"])],
                    color=C["red"], alpha=0.22, lw=0, label="deleted before being read")
    ax.plot(k["x"], k["end"], color=C["blue"], lw=1.3, label="end offset, produced")
    ax.plot(k["x"], k["com"], color=C["orange"], lw=1.3, label="committed offset, consumed")
    ax.plot(k["x"], k["start"], color=C["aqua"], lw=1.3, label="log start offset, retained")
    ax.yaxis.grid(True, color=GRID, lw=0.6); thousands(ax)
    ax.set_xlim(-10, 730); ax.set_ylim(0, 118000)
    ax.set_xlabel("time since start of run, s"); ytitle(ax, "offset in partition 0")
    ax.legend(loc="upper left", handlelength=1.6)
    save(fig, "Figure_5_kafka_offsets")

# ---------------------------------------------------------------- Figure 6: slack CDF
def fig6():
    g = fd["slack"]["grid"]
    picks = [("R-C3-reject-publish", "R3 L = 24,000, reject", C["magenta"]),
             ("R-C11-reject-correct", "R11 L = 23,700, reject", C["violet"]),
             ("R-C12-maxlen-correct-wide", "R12 L = 59,750, drop-head", C["aqua"])]
    fig, ax = plt.subplots(figsize=(W, 2.8))
    ax.axvline(0, color=INK2, lw=0.8, ls=(0, (4, 2)))
    ax.text(0.012, 23.6, "deadline", ha="left", va="top", color=INK2)
    for cfg, label, col in picks:
        ax.plot(g, fd["slack"]["cfg"][cfg]["cdf"], color=col, lw=1.4, label=label)
    ax.set_xlim(-0.9, 0.45); ax.set_ylim(0, 24)
    ax.yaxis.grid(True, color=GRID, lw=0.6)
    ax.set_xlabel("slack to the deadline at completion, s"); ytitle(ax, "share of deliveries at or below, %")
    fig.legend(loc="outside lower center", ncol=3, handlelength=1.6, columnspacing=1.4)
    save(fig, "Figure_6_slack")

# ---------------------------------------------------------------- Figure A1: drain time
def figA1():
    xs = [float(r["model_drain_s"]) for r in rows if r["model_drain_s"] and r["measured_drain_s"] and float(r["model_drain_s"]) and float(r["measured_drain_s"])]
    ys = [float(r["measured_drain_s"]) for r in rows if r["model_drain_s"] and r["measured_drain_s"] and float(r["model_drain_s"]) and float(r["measured_drain_s"])]
    fig, ax = plt.subplots(figsize=(3.1, 2.9))
    hi = max(max(xs), max(ys)) * 1.08
    ax.plot([0, hi], [0, hi], color=INK2, lw=0.8, ls=(0, (4, 2)))
    ax.scatter(xs, ys, s=16, color=C["blue"], edgecolor="white", linewidth=0.6, zorder=3)
    ax.set_xlim(0, hi); ax.set_ylim(0, hi); ax.set_aspect("equal")
    ax.xaxis.grid(True, color=GRID, lw=0.6); ax.yaxis.grid(True, color=GRID, lw=0.6)
    ax.set_xlabel("drain time predicted by Equation 2, s"); ytitle(ax, "measured drain time, s")
    save(fig, "Figure_A1_drain")
    return len(xs)

fig1(); fig2(); fig3(); fig4(); fig5(); fig6(); n = figA1()
print("done; drain points", n)
