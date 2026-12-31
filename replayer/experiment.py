"""One run of the experiment with delayed events; started by experiments/disorder.sh.

  clean    cancels the running Flink jobs and empties the topics
  finish   waits until jobs with an end (BOUNDED=1) process the whole topics
  measure  waits for the jobs, replays the data, compares detections and appends rows to a CSV file
"""
import argparse
import csv
import json
import statistics
import time
import urllib.error
import urllib.request
from collections import defaultdict
from pathlib import Path

import compare
import replay

# Time of the last cleanup; jobs started earlier do not belong to the run.
STARTED = Path("/results/.experiment_start")
ACTIVE = {"INITIALIZING", "CREATED", "RUNNING", "RESTARTING", "FAILING", "CANCELLING"}


def flink(args, path, method="GET"):
    request = urllib.request.Request(args.flink + path, method=method)
    with urllib.request.urlopen(request, timeout=20) as response:
        return json.loads(response.read() or "{}")


def jobs(args):
    return flink(args, "/jobs/overview")["jobs"]


def wait_for_cluster(args, taskmanagers=2):
    """After a (re)start it takes a while before both TaskManagers register with the JobManager."""
    deadline = time.monotonic() + 90
    while True:
        try:
            if flink(args, "/overview")["taskmanagers"] >= taskmanagers:
                return
            problem = "nejsou přihlášené oba TaskManagery"
        except OSError as error:
            problem = str(error)
        if time.monotonic() > deadline:
            raise SystemExit(f"Flink není připravený: {problem}")
        time.sleep(1)


def cancel_jobs(args):
    deadline = time.monotonic() + 60
    asked = set()
    while active := [j for j in jobs(args) if j["state"] in ACTIVE]:
        if time.monotonic() > deadline:
            raise SystemExit("Úlohy Flinku se nepodařilo zrušit")
        for job in active:
            if job["jid"] not in asked:
                flink(args, f"/jobs/{job['jid']}?mode=cancel", "PATCH")
                asked.add(job["jid"])
        time.sleep(1)


def clean(args):
    wait_for_cluster(args)
    cancel_jobs(args)
    replay.reset(args)
    STARTED.write_text(str(time.time()))


def check_running(args):
    """True when the expected number of jobs runs with all their parts. A failed job ends the run."""
    since = float(STARTED.read_text())
    current = [j for j in jobs(args) if j["state"] in ACTIVE | {"FAILED"} and j["start-time"] / 1000 > since]
    for job in current:
        if job["state"] in ("FAILED", "RESTARTING", "FAILING"):
            errors = flink(args, f"/jobs/{job['jid']}/exceptions")["exceptionHistory"]["entries"]
            detail = errors[0]["stacktrace"][:1500] if errors else ""
            raise SystemExit(f"Úloha {job['name']} selhala:\n{detail}")
    ready = [j for j in current if j["state"] == "RUNNING" and j["tasks"]["running"] == j["tasks"]["total"]]
    return len(ready) == args.jobs


def finish(args):
    since = float(STARTED.read_text())
    deadline = time.monotonic() + args.timeout
    while True:
        current = [j for j in jobs(args) if j["start-time"] / 1000 > since]
        if bad := [j["name"] for j in current if j["state"] in ("FAILED", "FAILING", "RESTARTING", "CANCELED")]:
            raise SystemExit(f"Úloha selhala: {', '.join(bad)}. Podrobnosti jsou na http://localhost:8081.")
        if len(current) == args.jobs and all(j["state"] == "FINISHED" for j in current):
            return
        if time.monotonic() > deadline:
            raise SystemExit(f"Úlohy neskončily do {args.timeout:g} s")
        time.sleep(1)


def measure(args):
    try:
        run(args)
    except urllib.error.URLError as error:
        raise SystemExit(f"Flink během měření přestal odpovídat: {error.reason}")


def run(args):
    deadline = time.monotonic() + 90
    while not check_running(args):
        if time.monotonic() > deadline:
            raise SystemExit(f"Neběží očekávaný počet úloh ({args.jobs})")
        time.sleep(0.5)
    time.sleep(2)  # the sources are still connecting to Kafka

    clock = replay.send(args)
    print(f"Posun systémových hodin během přehrávání: {replay.clock_shift(clock, args.speed) * 1000:.0f} ms")
    alerts = compare.fetch(args.bootstrap, args.idle)
    if not check_running(args):
        raise SystemExit("Úloha během měření spadla, běh neplatí")

    expected = compare.read(args.expected)
    found = compare.group(row for row, _ in alerts)
    # The delay is in record time: when the detection arrived relative to the end of the window or the connection.
    delays, seen = defaultdict(list), set()
    for row, written in sorted(alerts, key=lambda a: a[1]):
        key = row["pattern"], row["engine"], compare.place_and_interval(row)
        if key not in seen:
            seen.add(key)
            recorded = replay.recorded_time(clock, written, args.speed)
            delays[key[:2]].append(recorded - float(row["end_ts"]))

    lines = []
    for pattern, engine in (p.split(":") for p in args.patterns):
        result = compare.compare(expected.get((pattern, ""), {}), found.get((pattern, engine), {}))
        spread = sorted(delays[pattern, engine])
        lines.append({
            "ooo_share": args.ooo_share, "late_share": args.late_share, "watermark": args.watermark,
            "repeat": args.seed, "pattern": pattern, "engine": engine, **result,
            "delay_median": round(statistics.median(spread), 2) if spread else "",
            "delay_p95": round(spread[int(0.95 * (len(spread) - 1))], 2) if spread else "",
        })
    new = not args.out.exists()
    with args.out.open("a", newline="", encoding="utf-8") as f:
        out = csv.DictWriter(f, lines[0])
        if new:
            out.writeheader()
        out.writerows(lines)
    compare.give_to_owner(args.out)
    for r in lines:
        recall = "-" if r["recall"] is None else f"{r['recall']:.1%}"
        print(f"  {r['pattern']:<16}{r['engine']:<5}recall {recall:>6}  navíc "
              f"{r['found'] - round((r['recall'] or 0) * r['expected'])}  dupl. {r['duplicates']}  "
              f"zpoždění {r['delay_median']} s")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--flink", default="http://jobmanager:8081")
    commands = p.add_subparsers(dest="command", required=True)
    c = commands.add_parser("clean")
    c.add_argument("--bootstrap", default="kafka:9092")
    c.add_argument("--partitions", type=int, default=4)
    c.set_defaults(run=clean)
    c = commands.add_parser("finish")
    c.add_argument("--jobs", type=int, required=True, help="kolik úloh má doběhnout")
    c.add_argument("--timeout", type=float, default=600)
    c.set_defaults(run=finish)
    c = commands.add_parser("measure")
    replay.add_send_arguments(c)
    c.add_argument("--jobs", type=int, required=True, help="kolik úloh Flinku má běžet")
    c.add_argument("--watermark", type=int, required=True)
    c.add_argument("--patterns", nargs="+", required=True, help="vzor:engine")
    c.add_argument("--expected", type=Path, required=True)
    c.add_argument("--out", type=Path, required=True)
    c.add_argument("--idle", type=float, default=12)
    c.set_defaults(run=measure)
    args = p.parse_args()
    if args.command == "measure":
        replay.check_send_arguments(p, args)
        if not args.speed:
            p.error("zpoždění detekce jde měřit jen s --speed větším než 0")
    args.run(args)


if __name__ == "__main__":
    main()
