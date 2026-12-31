"""Plots and the summary table of the experiment with delayed events."""
import csv
import math
import os
import statistics
import sys
from collections import defaultdict
from pathlib import Path

import matplotlib
import matplotlib.text

matplotlib.use("Agg")
import matplotlib.pyplot as plt

INK, MUTED, GRID = "#191919", "#666666", "#e7e7e7"
# The watermark is an ordered quantity, hence one hue from light to dark.
WATERMARKS = {10: ("#84b9f3", "o"), 30: ("#257de0", "s"), 90: ("#0f4a96", "D")}
CONDITIONS = {(0.0, 0.0): "v pořádku", (0.1, 0.0): "10 %\nzpřeházeno", (0.0, 0.01): "1 %\npozdě",
              (0.0, 0.05): "5 %\npozdě", (0.0, 0.1): "10 %\npozdě"}
SERIES = [("scan_horizontal", "sql", "Skenování, SQL"), ("dns_tls", "sql", "DNS→TLS, SQL"),
          ("dns_conn", "sql", "DNS→spojení, SQL"), ("beaconing", "sql", "Beaconing, SQL"),
          ("dns_tls", "cep", "DNS→TLS, CEP"), ("dns_conn", "cep", "DNS→spojení, CEP")]


# The plots are made in Czech and in English (suffix _en), the latter for the technical report.
ENGLISH = {
    "v pořádku": "in order", "10 %\nzpřeházeno": "10%\nshuffled", "1 %\npozdě": "1%\nlate",
    "5 %\npozdě": "5%\nlate", "10 %\npozdě": "10%\nlate",
    "Skenování, SQL": "Scan, SQL", "DNS→spojení, SQL": "DNS→conn, SQL", "DNS→spojení, CEP": "DNS→conn, CEP",
    "Čekání (watermark)": "Watermark delay", "Recall vůči dávce (%)": "Recall against batch (%)",
    "Kolik nálezů proud zachytí, když události přicházejí pozdě": "Detections found by the stream when events arrive late",
    "Průměr ± směrodatná odchylka z opakování, pozdní události o 60 s": "Mean ± standard deviation, late events delayed by 60 s",
    "Medián zpoždění nálezu (s v čase záznamu)": "Median detection delay (s of record time)",
    "Jak dlouho se na nález čeká": "Detection delay by watermark delay",
    "Události v pořádku, od konce okna nebo od spojení, průměr ± sm. odch.":
        "Events in order, from window end or connection, mean ± SD",
    "tisíc událostí za sekundu": "thousand events per second", "Paralelita": "Parallelism",
    "Kolik událostí za sekundu vzor nejvýš zvládne": "Maximum throughput of each pattern",
    "Data připravená předem v Kafce, každý vzor běží sám, průměr a rozsah tří měření":
        "Data preloaded in Kafka, each pattern runs alone, mean and range of three runs",
    "Latence, 95. percentil (ms)": "Latency, 95th percentile (ms)",
    "Vstupní rychlost (tisíc událostí za sekundu)": "Input rate (thousand events per second)",
    "Za jak dlouho po příchodu dat vznikne nález": "Detection latency by input rate and parallelism",
    "Do této doby od příchodu potřebných dat přijde 95 % nálezů, průměr a rozsah tří měření":
        "95% of detections arrive within this time after the necessary data, mean and range of three runs",
    "Největší stav (MB)": "Maximum state (MB)", "Trvání checkpointu (ms)": "Checkpoint duration (ms)",
    "Délka okna (min)": "Window length (min)",
    "Kolik si vzor musí pamatovat podle délky okna": "State size and checkpoint duration by window length",
    "Úplný checkpoint každou sekundu, 15 tisíc událostí za sekundu, průměr ± směrodatná odchylka":
        "Full checkpoint every second, 15 thousand events per second, mean ± standard deviation",
}


def save(fig, path):
    """Saves the plot in Czech and then, with translated labels, to a file with the suffix _en."""
    fig.savefig(path, dpi=200)
    for label in fig.findobj(matplotlib.text.Text):
        if label.get_text() in ENGLISH:
            label.set_text(ENGLISH[label.get_text()])
    for ax in fig.axes:
        labels = [t.get_text() for t in ax.get_xticklabels()]
        if any(t in ENGLISH for t in labels):
            ax.set_xticks(ax.get_xticks(), [ENGLISH.get(t, t) for t in labels])
        labels = [t.get_text() for t in ax.get_yticklabels()]
        if any(t in ENGLISH for t in labels):
            ax.set_yticks(ax.get_yticks(), [ENGLISH.get(t, t) for t in labels])
    fig.savefig(path.with_name(f"{path.stem}_en{path.suffix}"), dpi=200)


def mean_sd(values):
    return statistics.mean(values), statistics.stdev(values) if len(values) > 1 else 0.0


def load(path):
    """{(pattern, engine, condition, watermark): {column: [values from the repetitions]}}"""
    data = defaultdict(lambda: defaultdict(list))
    with path.open(encoding="utf-8") as f:
        for r in csv.DictReader(f):
            key = r["pattern"], r["engine"], (float(r["ooo_share"]), float(r["late_share"])), int(r["watermark"])
            r["missed"] = int(r["expected"]) - round(float(r["recall"] or 0) * int(r["expected"]))
            r["extra"] = int(r["found"]) - (int(r["expected"]) - r["missed"])
            for column in ("recall", "precision", "incident_recall", "missed", "extra", "duplicates",
                           "delay_median", "delay_p95"):
                if r[column] != "":
                    data[key][column].append(float(r[column]))
    return data


def style(ax, axis):
    ax.grid(axis=axis, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.tick_params(colors=MUTED, length=0, labelsize=9)
    for side in ax.spines.values():
        side.set_visible(False)


def points(ax, xs, ys, errors, watermark, horizontal=False):
    color, marker = WATERMARKS[watermark]
    bars = {"xerr": errors} if horizontal else {"yerr": errors}
    ax.errorbar(xs, ys, **bars, fmt=marker, color=color, markersize=7.5, markeredgecolor="white",
                markeredgewidth=1, elinewidth=1.5, capsize=3, label=f"{watermark} s", clip_on=False, zorder=3)


def finish(fig, title, subtitle, handles, path):
    fig.suptitle(title, x=0.01, y=0.99, ha="left", fontsize=13, fontweight="bold", color=INK)
    fig.text(0.01, 0.925, subtitle, fontsize=9.5, color=MUTED, va="top")
    legend = fig.legend(*handles, title="Čekání (watermark)", loc="upper right", ncols=3, frameon=False,
                        fontsize=9.5, labelcolor=INK, bbox_to_anchor=(0.995, 1.0))
    legend.get_title().set_color(MUTED)
    save(fig, path)
    plt.close(fig)


def recall_plot(data, path):
    fig, axes = plt.subplots(2, 3, figsize=(11, 6.6), sharex=True, sharey=True)
    worst = min(v for values in data.values() for v in values["recall"])
    lowest = max(0, math.floor(worst * 10 - 0.5) * 10)
    for ax, (pattern, engine, title) in zip(axes.flat, SERIES):
        for offset, watermark in zip((-0.22, 0, 0.22), WATERMARKS):
            stats = [mean_sd(data[pattern, engine, c, watermark]["recall"]) for c in CONDITIONS]
            points(ax, [i + offset for i in range(len(CONDITIONS))], [100 * m for m, _ in stats],
                   [100 * s for _, s in stats], watermark)
        ax.set_title(title, loc="left", fontsize=10.5, color=INK)
        ax.set_xticks(range(len(CONDITIONS)), CONDITIONS.values())
        ax.set_ylim(lowest, 100 + (100 - lowest) * 0.04)
        style(ax, "y")
    for ax in axes[:, 0]:
        ax.set_ylabel("Recall vůči dávce (%)", color=MUTED, fontsize=9.5)
    fig.tight_layout(rect=(0, 0, 1, 0.9), h_pad=2)
    finish(fig, "Kolik nálezů proud zachytí, když události přicházejí pozdě",
           "Průměr ± směrodatná odchylka z opakování, pozdní události o 60 s",
           axes[0, 0].get_legend_handles_labels(), path)


def delay_plot(data, path):
    fig, ax = plt.subplots(figsize=(9, 4.6))
    for watermark in WATERMARKS:
        stats = [mean_sd(data[p, e, (0.0, 0.0), watermark]["delay_median"]) for p, e, _ in SERIES]
        points(ax, [m for m, _ in stats], range(len(SERIES)), [s for _, s in stats], watermark, horizontal=True)
    ax.set_yticks(range(len(SERIES)), [title for *_, title in SERIES])
    ax.invert_yaxis()
    ax.set_xlim(left=0)
    ax.set_xlabel("Medián zpoždění nálezu (s v čase záznamu)", color=MUTED, fontsize=9.5)
    style(ax, "x")
    ax.tick_params(axis="y", labelcolor=INK, labelsize=10)
    fig.tight_layout(rect=(0, 0, 1, 0.86))
    finish(fig, "Jak dlouho se na nález čeká",
           "Události v pořádku, od konce okna nebo od spojení, průměr ± sm. odch.",
           ax.get_legend_handles_labels(), path)


def summary(data, path):
    columns = ("missed", "extra", "duplicates", "recall", "precision", "incident_recall", "delay_median", "delay_p95")
    with path.open("w", newline="", encoding="utf-8") as f:
        out = csv.writer(f)
        out.writerow(["pattern", "engine", "ooo_share", "late_share", "watermark", "runs",
                      *[f"{c}_{s}" for c in columns for s in ("mean", "sd")]])
        for (pattern, engine, condition, watermark), values in sorted(data.items()):
            stats = [round(v, 4) for c in columns for v in (mean_sd(values[c]) if values[c] else (float("nan"),) * 2)]
            out.writerow([pattern, engine, *condition, watermark, len(values["duplicates"]), *stats])


def main():
    source = Path(sys.argv[1])
    data = load(source)
    outputs = [source.with_name(f"disorder_{n}") for n in ("recall.png", "delay.png", "summary.csv")]
    recall_plot(data, outputs[0])
    delay_plot(data, outputs[1])
    summary(data, outputs[2])
    if os.getuid() == 0:
        owner = source.parent.stat()
        for path in outputs[0].parent.glob("disorder_*"):
            os.chown(path, owner.st_uid, owner.st_gid)
    print("Hotovo: " + ", ".join(p.name for p in outputs))


if __name__ == "__main__":
    main()
