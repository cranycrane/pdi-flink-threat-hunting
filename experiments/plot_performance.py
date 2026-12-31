"""Plots and the summary table of the performance experiment."""
import csv
import os
import statistics
import sys
from collections import defaultdict
from pathlib import Path

import matplotlib.pyplot as plt
from matplotlib.ticker import FixedLocator, NullLocator

from plot import INK, MUTED, SERIES, mean_sd, save, style

# Parallelism is an ordered quantity, hence one hue from light to dark.
PARALLELISM = {1: ("#84b9f3", "o"), 4: ("#0f4a96", "D")}


def load(path, keys, columns):
    data = defaultdict(lambda: defaultdict(list))
    with path.open(encoding="utf-8") as f:
        for r in csv.DictReader(f):
            key = r["pattern"], r["engine"], *(int(r[k]) for k in keys)
            for column in columns:
                data[key][column].append(float(r[column] or 0))
    return data


def mean_range(values):
    """The mean and the distances to the lowest and highest value. The variance is large and the
    axis is logarithmic, so a standard deviation would reach below zero."""
    mean = statistics.mean(values)
    return mean, mean - min(values), max(values) - mean


def log_axis(ax, unit=""):
    ax.set_yscale("log")
    low, high = ax.get_ylim()
    ax.set_ylim(low / 1.15, high * 1.35)
    low, high = ax.get_ylim()
    ax.yaxis.set_major_locator(FixedLocator([t for e in range(0, 7) for t in (10**e, 3 * 10**e) if low <= t <= high]))
    ax.yaxis.set_minor_locator(NullLocator())
    ax.yaxis.set_major_formatter(lambda v, _: f"{v:,.0f}".replace(",", " "))


def errorbar(ax, xs, stats, color, marker, line, label=None, scale=1.0):
    ax.errorbar(xs, [s[0] / scale for s in stats], yerr=[[s[i] / scale for s in stats] for i in (1, 2)], fmt=marker, linestyle=line,
                color=color, linewidth=2, markersize=8, markeredgecolor="white", markeredgewidth=1,
                elinewidth=1.5, capsize=3, label=label, clip_on=False, zorder=3)


def titles(fig, title, subtitle):
    fig.suptitle(title, x=0.01, y=0.99, ha="left", fontsize=13, fontweight="bold", color=INK)
    fig.text(0.01, 0.925, subtitle, fontsize=9.5, color=MUTED, va="top")


def grid(ylabel, xlabel):
    fig, axes = plt.subplots(2, 3, figsize=(11, 6.6), sharex=True, sharey=True)
    for ax, (*_, title) in zip(axes.flat, SERIES):
        ax.set_title(title, loc="left", fontsize=10.5, color=INK)
        style(ax, "y")
    for ax in axes[:, 0]:
        ax.set_ylabel(ylabel, color=MUTED, fontsize=9.5)
    for ax in axes[1]:
        ax.set_xlabel(xlabel, color=MUTED, fontsize=9.5)
    return fig, axes


def throughput_plot(data, path):
    fig, axes = grid("tisíc událostí za sekundu", "Paralelita")
    for ax, (pattern, engine, _) in zip(axes.flat, SERIES):
        stats = [mean_range(data[pattern, engine, p]["throughput"]) for p in PARALLELISM]
        errorbar(ax, range(len(PARALLELISM)), stats, "#257de0", "o", "-", scale=1000)
        for x, (mean, _, up) in enumerate(stats):
            ax.annotate(f"{mean / 1000:.0f}", (x, (mean + up) / 1000), xytext=(0, 9), textcoords="offset points",
                        ha="center", fontsize=9, color=INK)
        ax.set_xticks(range(len(PARALLELISM)), PARALLELISM)
        ax.set_xlim(-0.3, len(PARALLELISM) - 0.7)
    log_axis(axes[0, 0])
    fig.tight_layout(rect=(0, 0, 1, 0.9), h_pad=2)
    titles(fig, "Kolik událostí za sekundu vzor nejvýš zvládne",
           "Data připravená předem v Kafce, každý vzor běží sám, průměr a rozsah tří měření")
    save(fig, path)
    plt.close(fig)


def latency_plot(data, path):
    fig, axes = grid("Latence, 95. percentil (ms)", "Vstupní rychlost (tisíc událostí za sekundu)")
    rates = sorted({key[3] for key in data})
    for ax, (pattern, engine, _) in zip(axes.flat, SERIES):
        for offset, (parallelism, (color, marker)) in zip((-0.06, 0.06), PARALLELISM.items()):
            measured = [i for i, r in enumerate(rates) if (pattern, engine, parallelism, r) in data]
            stats = [mean_range(data[pattern, engine, parallelism, rates[i]]["latency_p95"]) for i in measured]
            errorbar(ax, [i + offset for i in measured], stats, color, marker, "-", label=str(parallelism))
        ax.set_xticks(range(len(rates)), [f"{r / 1000:g}" for r in rates])
        ax.set_xlim(-0.3, len(rates) - 0.7)
    log_axis(axes[0, 0])
    fig.tight_layout(rect=(0, 0, 1, 0.9), h_pad=2)
    titles(fig, "Za jak dlouho po příchodu dat vznikne nález",
           "Do této doby od příchodu potřebných dat přijde 95 % nálezů, průměr a rozsah tří měření")
    legend = fig.legend(*axes[0, 0].get_legend_handles_labels(), title="Paralelita", loc="upper right", ncols=3,
                        frameon=False, fontsize=9.5, labelcolor=INK, bbox_to_anchor=(0.995, 1.0))
    legend.get_title().set_color(MUTED)
    save(fig, path)
    plt.close(fig)


def summary(tables, path):
    with path.open("w", newline="", encoding="utf-8") as f:
        out = csv.writer(f)
        out.writerow(["measurement", "pattern", "engine", "parallelism", "rate", "runs", "metric", "mean", "sd", "min", "max"])
        for name, data in tables.items():
            for (pattern, engine, parallelism, *rate), values in sorted(data.items()):
                for metric, numbers in values.items():
                    mean, sd = mean_sd(numbers)
                    out.writerow([name, pattern, engine, parallelism, *(rate or [""]), len(numbers), metric,
                                  round(mean, 4), round(sd, 4), min(numbers), max(numbers)])


def main():
    folder = Path(sys.argv[1])
    limits = load(folder / "performance_max.csv", ["parallelism"], ["throughput", "total_throughput", "seconds", "recall"])
    rates = load(folder / "performance_rate.csv", ["parallelism", "rate"],
                 ["sent_rate", "throughput", "latency_median", "latency_p95", "recall"])
    outputs = [folder / f"performance_{n}" for n in ("throughput.png", "latency.png", "summary.csv")]
    throughput_plot(limits, outputs[0])
    latency_plot(rates, outputs[1])
    summary({"max": limits, "rate": rates}, outputs[2])
    if os.getuid() == 0:
        owner = folder.stat()
        for path in outputs[0].parent.glob("performance_*"):
            os.chown(path, owner.st_uid, owner.st_gid)
    print("Hotovo: " + ", ".join(p.name for p in outputs))


if __name__ == "__main__":
    main()
