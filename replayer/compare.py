"""Compares the detections from Flink with the Spark batch reference.

  collect  downloads detections from the alerts topic to a CSV file
  report   computes precision and recall for each pattern and engine
"""
import argparse
import csv
import json
import os
import time
from collections import Counter, defaultdict
from pathlib import Path

RUNS = [(p, "sql") for p in ("scan_horizontal", "scan_vertical", "beaconing", "dns_tls", "dns_conn")] + [
    ("dns_tls", "cep"), ("dns_conn", "cep")]
COLUMNS = ("pattern", "engine", "client", "target", "port", "domain", "score", "start_ts", "end_ts")


def give_to_owner(path):
    """The container runs as root, the result should belong to the owner of the folder."""
    if os.getuid() == 0:
        owner = path.parent.stat()
        os.chown(path, owner.st_uid, owner.st_gid)


def fetch(bootstrap, idle):
    """Reads all detections from the alerts topic; ends when none arrives for idle seconds.

    Returns pairs (detection, time of the write to Kafka in seconds).
    """
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": "compare", "enable.auto.commit": False})
    partitions = consumer.list_topics("alerts", timeout=10).topics["alerts"].partitions
    consumer.assign([TopicPartition("alerts", p, 0) for p in partitions])
    rows, last = [], time.monotonic()
    print(f"Čtu nálezy, skončím po {idle:g} s bez nového", flush=True)
    while time.monotonic() - last < idle:
        message = consumer.poll(1)
        if message is None:
            continue
        if message.error():
            raise SystemExit(message.error())
        rows.append((json.loads(message.value()), message.timestamp()[1] / 1000))
        last = time.monotonic()
    consumer.close()
    return rows


def collect(args):
    rows = [row for row, _ in fetch(args.bootstrap, args.idle)]
    with args.out.open("w", newline="", encoding="utf-8") as f:
        out = csv.DictWriter(f, COLUMNS, extrasaction="ignore")
        out.writeheader()
        out.writerows(rows)
    give_to_owner(args.out)
    print(f"{len(rows)} nálezů uloženo do {args.out}")


def place_and_interval(row):
    """What identifies a detection: (client, target, port) and the time interval."""
    place = tuple("" if row[c] is None else str(row[c]) for c in ("client", "target", "port"))
    return place, (round(float(row["start_ts"]), 3), round(float(row["end_ts"]), 3))


def group(rows):
    """Detections by (pattern, engine): {(client, target, port): list of intervals}."""
    result = defaultdict(lambda: defaultdict(list))
    for r in rows:
        place, interval = place_and_interval(r)
        result[r["pattern"], r.get("engine", "")][place].append(interval)
    return result


def read(path):
    with path.open(encoding="utf-8") as f:
        return group(csv.DictReader(f))


def merge(intervals):
    """Merges overlapping intervals: one attack reported by several windows is one incident."""
    merged = []
    for start, end in sorted(intervals):
        if merged and start <= merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], end)
        else:
            merged.append([start, end])
    return merged


def ratio(part, whole):
    return round(part / whole, 4) if whole else None


def compare(expected, found):
    """Exact matches of single detections and matches of incidents (an overlap is enough)."""
    want = {(p, i) for p, items in expected.items() for i in items}
    have = Counter((p, i) for p, items in found.items() for i in items)
    hits = len(want & set(have))

    def overlapped(ours, theirs):
        """How many incidents from ours overlap with one from theirs, and how many there are in total."""
        total = matched = 0
        for place, items in ours.items():
            others = merge(theirs.get(place, []))
            for start, end in merge(items):
                total += 1
                matched += any(s <= end and start <= e for s, e in others)
        return matched, total

    right, reported = overlapped(found, expected)
    caught, incidents = overlapped(expected, found)
    return {
        "expected": len(want), "found": len(have), "duplicates": sum(have.values()) - len(have),
        "precision": ratio(hits, len(have)), "recall": ratio(hits, len(want)),
        "incidents_expected": incidents, "incidents_found": reported,
        "incident_precision": ratio(right, reported), "incident_recall": ratio(caught, incidents),
    }


def report(args):
    expected, found = read(args.expected), read(args.found)
    runs = sorted(found)
    # A pattern found by the batch but not at all by SQL must not silently disappear from the table.
    runs += [(p, "sql") for p, _ in expected if (p, "sql") not in found]
    if args.all:
        runs += [r for r in RUNS if r not in runs]
    lines = [{"pattern": p, "engine": e, **compare(expected.get((p, ""), {}), found.get((p, e), {}))}
             for p, e in sorted(runs)]
    with args.out.open("w", newline="", encoding="utf-8") as f:
        out = csv.DictWriter(f, lines[0])
        out.writeheader()
        out.writerows(lines)
    give_to_owner(args.out)

    def percent(value):
        return "-" if value is None else f"{value:.1%}"

    print(f"{'vzor':<17}{'engine':<8}{'dávka':>6}{'Flink':>7}{'dupl.':>7}{'precision':>11}{'recall':>9}"
          f"{'incidenty':>11}{'precision':>11}{'recall':>9}")
    for r in lines:
        incidents = f"{r['incidents_found']}/{r['incidents_expected']}"
        print(f"{r['pattern']:<17}{r['engine']:<8}{r['expected']:>6}{r['found']:>7}{r['duplicates']:>7}"
              f"{percent(r['precision']):>11}{percent(r['recall']):>9}{incidents:>11}"
              f"{percent(r['incident_precision']):>11}{percent(r['incident_recall']):>9}")

    if args.synthetic.exists():
        with args.synthetic.open(encoding="utf-8") as f:
            cases = list(csv.DictReader(f))
        servers = {c["server_ip"] for c in cases}
        truth = {c["server_ip"] for c in cases if c["expected"] == "True"}
        for (pattern, engine), places in sorted(found.items()):
            if pattern == "dns_tls":
                hit = {target for _, target, _ in places} & servers
                print(f"Syntetické DNS→TLS, {engine}: správně {len(hit & truth)} z {len(truth)}, "
                      f"chybně {len(hit - truth)} z {len(servers - truth)} záměrně nesprávných")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = p.add_subparsers(dest="command", required=True)
    c = commands.add_parser("collect")
    c.add_argument("--bootstrap", default="kafka:9092")
    c.add_argument("--idle", type=float, default=45, help="delší než interval checkpointů")
    c.add_argument("--out", type=Path, default=Path("/results/flink.csv"))
    c.set_defaults(run=collect)
    c = commands.add_parser("report")
    c.add_argument("--expected", type=Path, default=Path("/results/expected.csv"))
    c.add_argument("--found", type=Path, default=Path("/results/flink.csv"))
    c.add_argument("--synthetic", type=Path, default=Path("/data/replay/synthetic.csv"))
    c.add_argument("--out", type=Path, default=Path("/results/correctness.csv"))
    c.add_argument("--all", action="store_true", help="vypsat i vzory bez jediného nálezu")
    c.set_defaults(run=report)
    args = p.parse_args()
    args.run(args)


if __name__ == "__main__":
    main()
