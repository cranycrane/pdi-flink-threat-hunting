"""Grafy a souhrnná tabulka experimentu se zpožděnými událostmi."""
import csv
import math
import os
import statistics
import sys
from collections import defaultdict
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

INK, MUTED, GRID = "#191919", "#666666", "#e7e7e7"
# Watermark je uspořádaná veličina, proto jeden odstín od světlé po tmavou.
WATERMARKS = {10: ("#84b9f3", "o"), 30: ("#257de0", "s"), 90: ("#0f4a96", "D")}
CONDITIONS = {(0.0, 0.0): "v pořádku", (0.1, 0.0): "10 %\nzpřeházeno", (0.0, 0.01): "1 %\npozdě",
              (0.0, 0.05): "5 %\npozdě", (0.0, 0.1): "10 %\npozdě"}
SERIES = [("scan_horizontal", "sql", "Skenování, SQL"), ("dns_tls", "sql", "DNS→TLS, SQL"),
          ("dns_conn", "sql", "DNS→spojení, SQL"), ("beaconing", "sql", "Beaconing, SQL"),
          ("dns_tls", "cep", "DNS→TLS, CEP"), ("dns_conn", "cep", "DNS→spojení, CEP")]


def mean_sd(values):
    return statistics.mean(values), statistics.stdev(values) if len(values) > 1 else 0.0


def load(path):
    """{(vzor, engine, podmínka, watermark): {sloupec: [hodnoty z opakování]}}"""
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
    fig.savefig(path, dpi=200)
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
        for path in outputs:
            os.chown(path, owner.st_uid, owner.st_gid)
    print("Hotovo: " + ", ".join(p.name for p in outputs))


if __name__ == "__main__":
    main()
