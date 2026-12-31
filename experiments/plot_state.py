"""Plot and the summary table of the state size experiment."""
import csv
import os
import sys
from collections import defaultdict
from pathlib import Path

import matplotlib.pyplot as plt

from plot import INK, MUTED, SERIES, mean_sd, save, style

BLUE = "#257de0"
METRICS = ("state_mean_mb", "state_max_mb", "duration_mean_ms", "duration_max_ms")
TITLES = {(p, e): t for p, e, t in SERIES}


def main():
    folder = Path(sys.argv[1])
    data = defaultdict(lambda: defaultdict(list))
    with (folder / "state.csv").open(encoding="utf-8") as f:
        for r in csv.DictReader(f):
            for m in METRICS:
                data[(r["pattern"], r["engine"]), int(r["window"])][m].append(float(r[m]))
    series = [k for k in TITLES if any(s == k for s, _ in data)]
    fig, axes = plt.subplots(2, len(series), figsize=(11, 5.8), sharey="row", squeeze=False)
    rows = (("state_max_mb", "Největší stav (MB)"), ("duration_mean_ms", "Trvání checkpointu (ms)"))
    for row, (metric, label) in enumerate(rows):
        axes[row, 0].set_ylabel(label, color=MUTED, fontsize=9.5)
        for ax, key in zip(axes[row], series):
            windows = sorted(w for s, w in data if s == key)
            stats = [mean_sd(data[key, w][metric]) for w in windows]
            ax.errorbar(range(len(windows)), [m for m, _ in stats], yerr=[s for _, s in stats], fmt="o-", color=BLUE,
                        linewidth=2, markersize=8, markeredgecolor="white", capsize=3, elinewidth=1.5,
                        clip_on=False, zorder=3)
            for x, (mean, sd) in enumerate(stats):
                ax.annotate(f"{mean:.0f}" if mean >= 10 else f"{mean:.1f}", (x, mean + sd), xytext=(0, 8),
                            textcoords="offset points", ha="center", fontsize=9, color=INK)
            ax.set_xticks(range(len(windows)), windows)
            ax.set_xlim(-0.3, len(windows) - 0.7)
            style(ax, "y")
            if row == 0:
                ax.set_title(TITLES[key], loc="left", fontsize=10.5, color=INK, pad=14)
            else:
                ax.set_xlabel("Délka okna (min)", color=MUTED, fontsize=9.5)
    for row in axes:
        row[0].set_ylim(bottom=0, top=row[0].get_ylim()[1] * 1.12)
    fig.tight_layout(rect=(0, 0, 1, 0.88), h_pad=2)
    fig.suptitle("Kolik si vzor musí pamatovat podle délky okna", x=0.01, y=0.99, ha="left", fontsize=13,
                 fontweight="bold", color=INK)
    fig.text(0.01, 0.92, "Úplný checkpoint každou sekundu, 15 tisíc událostí za sekundu, průměr ± směrodatná odchylka",
             fontsize=9.5, color=MUTED, va="top")
    outputs = [folder / "state.png", folder / "state_summary.csv"]
    save(fig, outputs[0])
    with outputs[1].open("w", newline="", encoding="utf-8") as f:
        out = csv.writer(f)
        out.writerow(["pattern", "engine", "window_min", "runs", *[f"{m}_{s}" for m in METRICS for s in ("mean", "sd")]])
        for (key, window), values in sorted(data.items()):
            out.writerow([*key, window, len(values[METRICS[0]]),
                          *[round(v, 3) for m in METRICS for v in mean_sd(values[m])]])
    if os.getuid() == 0:
        owner = folder.stat()
        for path in outputs[0].parent.glob("state*"):
            os.chown(path, owner.st_uid, owner.st_gid)
    print("Hotovo: " + ", ".join(p.name for p in outputs))


if __name__ == "__main__":
    main()
