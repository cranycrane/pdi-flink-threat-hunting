"""One run of the performance experiment; started by experiments/performance.sh.

  load    fills the topics with data for the throughput measurement
  cancel  cancels the running jobs and keeps the data in the topics
  max     waits until the job processes the whole topics and computes the throughput
  rate    sends events at a constant rate and measures the latency of detections
  state   sends events the same way and measures the state size and checkpoints

The traffic is multiplied: each copy contains the same events from different clients (10.1.84.165-7).
The copies do not affect each other, so each should have the same detections as the original record.
"""
import argparse
import bisect
import csv
import hashlib
import json
import statistics
import time
import urllib.error
from collections import defaultdict
from pathlib import Path

import compare
import experiment
import replay

TOPICS = {"scan_horizontal": ("conn",), "beaconing": ("conn",),
          "dns_tls": ("dns", "ssl"), "dns_conn": ("dns", "conn")}
MARK = "\x00"  # the place in a prepared message where the copy number is filled in


def base_events(args, topics):
    """[(time, topic, client, message split at the place for the copy number)]"""
    events = []
    with args.events.open(encoding="utf-8") as f:
        for line in f:
            e = json.loads(line)
            if e["topic"] not in topics or e["ts"] >= replay.START + args.hours * 3600:
                continue
            topic, client = e.pop("topic"), e["orig_h"]
            e.update(orig_h=client + MARK, delay=0)
            before, after = json.dumps(e, ensure_ascii=False).split(json.dumps(MARK)[1:-1])
            events.append((e["ts"], topic, client, before.encode(), after.encode()))
    return sorted(events, key=lambda e: e[0])


def send(args, topics, copies, rate=0):
    """Sends the multiplied events. Returns [(record time, real time, events sent)] after the heartbeats."""
    from confluent_kafka import Producer

    failed = []
    producer = Producer({"bootstrap.servers": args.bootstrap, "enable.idempotence": True, "linger.ms": 5,
                         "compression.type": "lz4", "delivery.report.only.error": True,
                         "queue.buffering.max.messages": 500000,
                         "on_delivery": lambda error, _: failed.append(error)})
    partitions = [(t, p) for t in topics for p in producer.list_topics(t, timeout=10).topics[t].partitions]

    def produce(topic, key, value, **kwargs):
        while True:
            try:
                return producer.produce(topic, key=key, value=value, **kwargs)
            except BufferError:
                producer.poll(0.05)

    def heartbeat(ts):
        for topic, partition in partitions:
            value = {"ts": ts, "capture": "heartbeat", "orig_h": "0.0.0.0", "delay": 0}
            value.update({"answers": []} if topic == "dns" else {"resp_h": "0.0.0.0"})
            produce(topic, "heartbeat", json.dumps(value), partition=partition)

    events = base_events(args, topics)
    suffixes = [f"-{c}" for c in range(copies)]
    heartbeat(events[0][0])
    producer.flush()
    began = shown = time.monotonic()
    beats, sent, next_beat = [(events[0][0], time.time(), 0)], 0, events[0][0] + args.heartbeat
    for ts, topic, client, before, after in events:
        while next_beat <= ts:
            heartbeat(round(next_beat, 3))
            beats.append((round(next_beat, 3), time.time(), sent))
            next_beat += args.heartbeat
        for suffix in suffixes:
            produce(topic, client + suffix, before + suffix.encode() + after)
        sent += copies
        producer.poll(0)
        while rate and (wait := began + sent / rate - time.monotonic()) > 0:
            producer.poll(wait)
        if time.monotonic() - shown >= 10:
            shown = time.monotonic()
            print(f"  posláno {sent}/{len(events) * copies}", flush=True)
    took = time.monotonic() - began
    # The final heartbeat closes all windows.
    heartbeat(events[-1][0] + replay.END_MARGIN)
    if producer.flush(60) or failed:
        raise SystemExit(f"Zprávy se nepodařilo doručit: {failed[:1]}")
    print(f"Posláno {sent} událostí ({copies} kopií) za {took:.1f} s, {sent / took:.0f}/s", flush=True)
    return beats, sent / took


def expected_alerts(args):
    """Batch detections for each copy of the traffic."""
    result = defaultdict(list)
    for (client, target, port), intervals in compare.read(args.expected).get((args.pattern, ""), {}).items():
        for copy in range(args.copies):
            result[f"{client}-{copy}", target, port] = intervals
    return result


def read_alerts(args, enough=0, idle=0.0):
    """Detections written after the start of the run as (detection, time of the write to Kafka).

    Without enough it reads what is in the topic; otherwise it waits until there are enough or none arrives for idle seconds.
    """
    from confluent_kafka import Consumer, TopicPartition

    since = int(float(experiment.STARTED.read_text()) * 1000)
    consumer = Consumer({"bootstrap.servers": args.bootstrap, "group.id": "performance",
                         "enable.auto.commit": False, "enable.partition.eof": False})
    parts = consumer.list_topics("alerts", timeout=10).topics["alerts"].partitions
    ends = {p: consumer.get_watermark_offsets(TopicPartition("alerts", p), timeout=10)[1] for p in parts}
    starts = consumer.offsets_for_times([TopicPartition("alerts", p, since) for p in parts], timeout=10)
    position = {t.partition: t.offset if t.offset >= 0 else ends[t.partition] for t in starts}
    consumer.assign([TopicPartition("alerts", p, o) for p, o in position.items()])
    rows, last = [], time.monotonic()
    while (len(rows) < enough and time.monotonic() - last < idle) if enough else \
            any(position[p] < ends[p] for p in parts):
        message = consumer.poll(1)
        if message is None:
            if not enough and time.monotonic() - last > 30:
                raise SystemExit("Nálezy se nepodařilo přečíst")
            continue
        if message.error():
            raise SystemExit(message.error())
        position[message.partition()] = message.offset() + 1
        rows.append((json.loads(message.value()), message.timestamp()[1] / 1000))
        last = time.monotonic()
    consumer.close()
    return rows


def check(args, alerts):
    result = compare.compare(expected_alerts(args),
                             compare.group(r for r, _ in alerts).get((args.pattern, args.engine), {}))
    return {k: result[k] for k in ("expected", "found", "duplicates", "recall", "precision")}


def machine():
    """Counters of the whole Docker virtual machine: (time, used CPU time, pages swapped)."""
    cpu = [int(v) for v in Path("/proc/stat").read_text().split("\n", 1)[0].split()[1:9]]
    memory = dict(line.split() for line in Path("/proc/vmstat").read_text().splitlines())
    return time.monotonic(), sum(cpu) - cpu[3] - cpu[4], int(memory["pswpin"]) + int(memory["pswpout"])


def machine_load(before):
    """Load since the given moment and the current CPU speed, so that disturbed runs can be recognised."""
    after = machine()
    block, blocks, began = bytes(1 << 16), 0, time.perf_counter()
    while (took := time.perf_counter() - began) < 0.5:
        hashlib.sha256(block).digest()
        blocks += 1
    return {"cpu_used": round((after[1] - before[1]) / 100 / (after[0] - before[0]), 2),
            "swap_mb": round((after[2] - before[2]) / 256, 1), "cpu_speed": round(blocks / 16 / took)}


def steady_throughput(args, base, alerts):
    """Rate between the first and the last detection, i.e. without the job start and the closing of windows at the end.

    A detection shows that the job has already processed all events up to its end and the watermark.
    """
    times = [e[0] for e in base]
    points = [(written, float(r["end_ts"]) + args.watermark) for r, written in alerts]
    points = [p for p in points if p[1] <= times[-1]]
    if len(points) < 2:
        return ""
    (began, start), (finished, end) = min(points), max(points)
    events = (bisect.bisect(times, end) - bisect.bisect(times, start)) * args.copies
    return round(events / (finished - began)) if finished > began and events > 0 else ""


def append(args, row):
    new = not args.out.exists()
    with args.out.open("a", newline="", encoding="utf-8") as f:
        out = csv.DictWriter(f, row)
        if new:
            out.writeheader()
        out.writerow(row)
    compare.give_to_owner(args.out)


def load(args):
    experiment.clean(args)
    send(args, replay.TOPICS, args.copies)


def cancel(args):
    experiment.wait_for_cluster(args)
    experiment.cancel_jobs(args)
    experiment.STARTED.write_text(str(time.time()))


def current_job(args):
    since = float(experiment.STARTED.read_text())
    found = [j for j in experiment.jobs(args) if j["start-time"] / 1000 > since]
    if len(found) != 1:
        raise SystemExit(f"Místo jedné úlohy běží {len(found)}")
    job = experiment.flink(args, f"/jobs/{found[0]['jid']}")
    if job["state"] in ("FAILED", "FAILING", "RESTARTING", "CANCELED") or job["timestamps"].get("RESTARTING"):
        entries = experiment.flink(args, f"/jobs/{job['jid']}/exceptions")["exceptionHistory"]["entries"]
        raise SystemExit(f"Úloha selhala:\n{entries[0]['stacktrace'][:1500] if entries else job['state']}")
    return job


def measure_max(args):
    deadline, before = time.monotonic() + args.timeout, machine()
    while (job := current_job(args))["state"] != "FINISHED":
        if time.monotonic() > deadline:
            raise SystemExit(f"Úloha neskončila do {args.timeout:g} s")
        time.sleep(0.5)
    seconds = (job["timestamps"]["FINISHED"] - job["timestamps"]["RUNNING"]) / 1000
    load = machine_load(before)
    base = base_events(args, TOPICS[args.pattern])
    events = len(base) * args.copies
    alerts = read_alerts(args)
    result, steady = check(args, alerts), steady_throughput(args, base, alerts)
    append(args, {"pattern": args.pattern, "engine": args.engine, "parallelism": args.parallelism,
                  "repeat": args.repeat, "events": events, "seconds": round(seconds, 3),
                  "total_throughput": round(events / seconds), "throughput": steady, **result, **load})
    print(f"  {events} událostí za {seconds:.1f} s, po rozjezdu {steady}/s, recall {result['recall']:.1%}, "
          f"procesor {load['cpu_used']} jader, rychlost {load['cpu_speed']} MB/s, swap {load['swap_mb']} MB")


def measure_rate(args):
    while current_job(args)["state"] != "RUNNING" or not experiment.check_running(args):
        time.sleep(0.5)
    time.sleep(2)  # the sources are still connecting to Kafka
    topics = TOPICS[args.pattern]
    args.copies = max(1, round(args.rate * args.seconds / len(base_events(args, topics))))
    before = machine()
    beats, sent_rate = send(args, topics, args.copies, args.rate)
    load = machine_load(before)
    want = sum(len(v) for v in expected_alerts(args).values())
    alerts = read_alerts(args, want, idle=20)
    current_job(args)

    # A detection can appear once the watermark reaches its end, i.e. with the first heartbeat
    # at least args.watermark later. The latency is counted from the moment it was sent.
    times = [b[0] for b in beats]
    latencies, last = [], (0.0, 0)
    for row, written in alerts:
        i = bisect.bisect_left(times, float(row["end_ts"]) + args.watermark)
        if i == len(beats):
            continue  # caused only by the final heartbeat
        last = max(last, (written, beats[i][2]))
        if beats[i][1] - beats[0][1] >= args.skip:
            latencies.append((written - beats[i][1]) * 1000)
    if not latencies:
        raise SystemExit(f"Není z čeho počítat latenci, nálezů přišlo {len(alerts)}")
    latencies.sort()
    result = check(args, alerts)
    row = {"pattern": args.pattern, "engine": args.engine, "parallelism": args.parallelism,
           "rate": args.rate, "repeat": args.repeat, "sent_rate": round(sent_rate),
           "throughput": round(last[1] / (last[0] - beats[0][1])),
           "latency_median": round(statistics.median(latencies), 1),
           "latency_p95": round(latencies[int(0.95 * (len(latencies) - 1))], 1),
           "measured_alerts": len(latencies), **result, **load}
    append(args, row)
    print(f"  posíláno {row['sent_rate']}/s, zpracováno {row['throughput']}/s, latence medián "
          f"{row['latency_median']:.0f} ms, p95 {row['latency_p95']:.0f} ms, recall {result['recall']:.1%}")


def measure_state(args):
    while current_job(args)["state"] != "RUNNING" or not experiment.check_running(args):
        time.sleep(0.5)
    time.sleep(2)
    base = len(base_events(args, TOPICS[args.pattern]))
    args.copies = max(1, round(args.rate * args.seconds / base))
    before = machine()
    began = time.time()
    _, sent_rate = send(args, TOPICS[args.pattern], args.copies, args.rate)
    finished = time.time()
    load = machine_load(before)
    current_job(args)
    history = experiment.flink(args, f"/jobs/{current_job(args)['jid']}/checkpoints")["history"]
    # Only checkpoints made while sending; in the first 5 s the state is still filling up.
    done = [c for c in history if c["status"] == "COMPLETED"
            and began + args.skip <= c["trigger_timestamp"] / 1000 <= finished]
    if len(done) < 3:
        raise SystemExit(f"Dokončily se jen {len(done)} checkpointy")
    sizes = [c["state_size"] / 1e6 for c in done]
    durations = [c["end_to_end_duration"] for c in done]
    row = {"pattern": args.pattern, "engine": args.engine, "window": args.window, "repeat": args.repeat,
           "copies": args.copies, "events": base * args.copies, "sent_rate": round(sent_rate),
           "checkpoints": len(done), "state_mean_mb": round(statistics.mean(sizes), 3),
           "state_max_mb": round(max(sizes), 3), "duration_mean_ms": round(statistics.mean(durations), 1),
           "duration_max_ms": max(durations), **load}
    append(args, row)
    print(f"  stav průměrně {row['state_mean_mb']:.1f} MB, nejvýš {row['state_max_mb']:.1f} MB, "
          f"checkpoint {row['duration_mean_ms']:.0f} ms ({len(done)} checkpointů)")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--flink", default="http://jobmanager:8081")
    p.add_argument("--bootstrap", default="kafka:9092")
    p.add_argument("--events", type=Path, default=Path("/data/replay/events.jsonl"))
    p.add_argument("--hours", type=float, default=2)
    p.add_argument("--partitions", type=int, default=4)
    p.add_argument("--heartbeat", type=float, default=2, help="rozestup heartbeatů v s času záznamu")
    commands = p.add_subparsers(dest="command", required=True)
    c = commands.add_parser("load")
    c.add_argument("--copies", type=int, required=True)
    c.set_defaults(run=load)
    commands.add_parser("cancel").set_defaults(run=cancel)
    for name, run in (("max", measure_max), ("rate", measure_rate), ("state", measure_state)):
        c = commands.add_parser(name)
        c.add_argument("--pattern", choices=TOPICS, required=True)
        c.add_argument("--engine", choices=("sql", "cep"), required=True)
        c.add_argument("--parallelism", type=int, required=True)
        c.add_argument("--repeat", type=int, required=True)
        if name == "state":
            c.add_argument("--window", type=int, required=True, help="délka okna v minutách, jen do výsledků")
        else:
            c.add_argument("--expected", type=Path, required=True)
        c.add_argument("--out", type=Path, required=True)
        c.add_argument("--watermark", type=float, default=10)
        c.set_defaults(run=run, jobs=1)
        if name == "max":
            c.add_argument("--copies", type=int, required=True)
            c.add_argument("--timeout", type=float, default=600)
        else:
            c.add_argument("--rate", type=int, required=True, help="událostí za sekundu")
            c.add_argument("--seconds", type=float, default=30, help="přibližná délka posílání")
            c.add_argument("--skip", type=float, default=5, help="kolik sekund náběhu vynechat z latence")
    args = p.parse_args()
    try:
        args.run(args)
    except urllib.error.URLError as error:
        raise SystemExit(f"Flink během měření přestal odpovídat: {error.reason}")


if __name__ == "__main__":
    main()
