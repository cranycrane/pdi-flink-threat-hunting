"""Preparation of Zeek logs and their replay to Kafka.

  prepare  merges the captures into one sorted file events.jsonl
  send     sends the events to Kafka at the chosen speed
  reset    deletes and recreates the topics
"""
import argparse
import csv
import heapq
import ipaddress
import json
import random
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

TOPICS = ("conn", "dns", "ssl")
# Fields taken from Zeek; dots in names (id.orig_h) are removed.
FIELDS = {
    "conn": ("uid", "id.orig_h", "id.resp_h", "id.resp_p", "proto", "conn_state", "orig_bytes"),
    "dns": ("uid", "id.orig_h", "query", "answers"),
    "ssl": ("uid", "id.orig_h", "id.resp_h", "server_name"),
}
# All captures start at the same fixed moment, so that a run can be repeated.
START = datetime(2026, 1, 1, tzinfo=timezone.utc).timestamp()
LOCAL_NETS = [ipaddress.ip_network(n) for n in
              ("147.32.0.0/16", "10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")]
# How far after the last event the final heartbeat is: the longest window (1 h) with a margin.
END_MARGIN = 2 * 3600
# Synthetic events are added to a computer from the benign capture normal-20.
SYNTHETIC_HOST = "10.120.2.15"
SYNTHETIC_CASES = {  # case: (count, should be found)
    "match": (20, True),        # DGA query and TLS to the returned IP within 4 minutes
    "too_late": (5, False),     # TLS only after more than 6 minutes
    "no_connection": (5, False),
    "no_answer": (5, False),    # the domain does not exist, TLS goes elsewhere
    "benign": (5, False),       # ordinary domain
}


class IpMap:
    """Renumbers local addresses: 147.32.84.165 from scenario 8 -> 10.8.84.165."""

    def __init__(self, capture):
        self.capture = capture
        kind, _, number = capture.rpartition("-")
        self.octet = {"": 0, "normal": 100, "zloader": 200}[kind] + int(number)
        if not 0 <= self.octet <= 255:
            raise ValueError(f"Z názvu záchytu {capture} nejde odvodit síť 10.x")
        self.seen = {}
        self.used = {}

    def __call__(self, text):
        if text not in self.seen:
            self.seen[text] = self._translate(text)
        return self.seen[text]

    def _translate(self, text):
        try:
            ip = ipaddress.ip_address(text)
        except ValueError:
            return text  # a DNS answer can also be a name (CNAME)
        if ip.version != 4 or not any(ip in net for net in LOCAL_NETS):
            return text
        new = "10.{}.{}.{}".format(self.octet, *text.split(".")[2:])
        if self.used.setdefault(new, text) != text:
            raise ValueError(f"Záchyt {self.capture}: {text} i {self.used[new]} by dostaly {new}")
        return new


def read_log(path):
    if not path.exists():
        return
    with path.open(encoding="utf-8") as f:
        for line in f:
            if line.strip():
                yield json.loads(line)


def load_capture(zeek_dir, capture):
    ip_map = IpMap(capture)
    events = []
    for topic in TOPICS:
        for raw in read_log(zeek_dir / capture / f"{topic}.log"):
            event = {"topic": topic, "ts": raw["ts"], "capture": capture}
            for field in FIELDS[topic]:
                event[field.removeprefix("id.")] = raw.get(field)
            for field in ("orig_h", "resp_h"):
                if field in event:
                    event[field] = ip_map(event[field])
            if topic == "dns":
                event["answers"] = [ip_map(a) for a in event["answers"] or []]
            events.append(event)
    if not events:
        raise SystemExit(f"Záchyt {capture} nemá v {zeek_dir} žádné logy, spusť make data.")
    shift = START - min(e["ts"] for e in events)
    for event in events:
        event["ts"] = round(event["ts"] + shift, 6)
    events.sort(key=lambda e: e["ts"])
    return events, ip_map


def synthetic_events():
    """DGA queries with a TLS connection, which do not occur in the real captures.

    The servers have addresses from 203.0.113.0/24, a range reserved for documentation,
    so they cannot be confused with real traffic.
    """
    rng = random.Random(1)
    benign = ["wikipedia.org", "mozilla.org", "python.org", "debian.org", "openstreetmap.org"]
    events, cases = [], []
    number = 0
    for case, (count, expected) in SYNTHETIC_CASES.items():
        for i in range(count):
            number += 1
            uid, server = f"synthetic-{case}-{i + 1}", f"203.0.113.{number}"
            domain = benign[i] if case == "benign" else \
                "".join(rng.choices("abcdefghijklmnopqrstuvwxy", k=20)) + ".com"
            asked = round(START + rng.uniform(60, 10_000), 3)
            wait = rng.uniform(380, 900) if case == "too_late" else rng.uniform(0.05, 240)
            connected = None if case == "no_connection" else round(asked + wait, 3)
            common = {"capture": "synthetic", "uid": uid, "orig_h": SYNTHETIC_HOST}
            events.append({"topic": "dns", "ts": asked, **common, "query": domain,
                           "answers": [] if case == "no_answer" else [server]})
            if connected:
                events.append({"topic": "conn", "ts": connected, **common, "resp_h": server, "resp_p": 443,
                               "proto": "tcp", "conn_state": "SF", "orig_bytes": 1000})
                events.append({"topic": "ssl", "ts": connected, **common, "resp_h": server,
                               "server_name": domain})
            cases.append([case, SYNTHETIC_HOST, server, domain, asked, connected, expected])
    return sorted(events, key=lambda e: e["ts"]), cases


def prepare(args):
    captures, maps = [], []
    for name in args.captures:
        events, ip_map = load_capture(args.zeek, name)
        hours = (events[-1]["ts"] - START) / 3600
        print(f"{name}: {len(events)} událostí, {hours:.1f} h")
        captures.append(events)
        maps.append(ip_map)
    args.out.mkdir(parents=True, exist_ok=True)
    if args.synthetic:
        events, cases = synthetic_events()
        print(f"synthetic: {len(events)} událostí, {len(cases)} případů")
        captures.append(events)
        with (args.out / "synthetic.csv").open("w", newline="", encoding="utf-8") as f:
            out = csv.writer(f)
            out.writerow(["case", "client", "server_ip", "domain", "dns_ts", "conn_ts", "expected"])
            out.writerows(cases)
    target = args.out / "events.jsonl"
    partial = target.with_suffix(".part")
    with partial.open("w", encoding="utf-8") as f:
        for event in heapq.merge(*captures, key=lambda e: e["ts"]):
            f.write(json.dumps(event, ensure_ascii=False) + "\n")
    with (args.out / "ip_map.csv").open("w", newline="", encoding="utf-8") as f:
        out = csv.writer(f)
        out.writerow(["capture", "original", "replayed"])
        for m in maps:
            out.writerows([m.capture, old, new] for new, old in sorted(m.used.items()))
    partial.replace(target)
    print(f"Zapsáno do {target}")


def arrivals(events, args):
    """Returns (arrival time, delay, event) sorted by arrival.

    The event time `ts` does not change, only the moment of sending is shifted.
    """
    rng = random.Random(args.seed)
    result = []
    for event in events:
        draw, delay = rng.random(), 0.0
        if draw < args.late_share:
            delay = args.late_by
        elif draw < args.late_share + args.ooo_share:
            delay = rng.uniform(0, args.ooo_max)
        result.append((event["ts"] + delay, delay, event))
    result.sort(key=lambda r: r[0])
    return result


def message_count(consumer, topic):
    from confluent_kafka import TopicPartition
    partitions = consumer.list_topics(topic, timeout=10).topics[topic].partitions
    total = 0
    for p in partitions:
        low, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
        total += high - low
    return total


def recorded_time(clock, written, speed):
    """Converts the system time of a write to Kafka to record time.

    Docker on a Mac adjusts the system clock while running. At 100x speed, a hundredth of a second is
    a second of the record, so the time is counted from the last known point, not from the replay start.
    """
    wall, recorded = next((c for c in reversed(clock) if c[0] <= written), clock[0])
    return recorded + (written - wall) * speed


def clock_shift(clock, speed):
    """The largest difference in seconds between the system clock and real time during the replay."""
    (wall, recorded), *_ = clock
    return max((w - wall - (r - recorded) / speed for w, r in clock), key=abs)


def send(args):
    """Returns the intermediate pairs (system time, record time), see recorded_time."""
    from confluent_kafka import Consumer, Producer

    with args.events.open(encoding="utf-8") as f:
        events = [json.loads(line) for line in f]
    if args.captures:
        events = [e for e in events if e["capture"] in args.captures]
    if args.hours:
        events = [e for e in events if e["ts"] < START + args.hours * 3600]
    if not events:
        raise SystemExit("Není co přehrávat, zkontroluj --captures.")

    if not args.append:
        consumer = Consumer({"bootstrap.servers": args.bootstrap, "group.id": "replayer-check"})
        full = [t for t in TOPICS if message_count(consumer, t)]
        consumer.close()
        if full:
            raise SystemExit(f"V topicích už data jsou ({', '.join(full)}). "
                             "Vyprázdni je přes make reset, jinak by se události zdvojily.")

    failed = []

    def delivered(err, _msg):
        if err is not None:
            failed.append(err)

    producer = Producer({"bootstrap.servers": args.bootstrap, "enable.idempotence": True,
                         "linger.ms": 5, "compression.type": "lz4"})

    def produce(topic, key, value, **kwargs):
        data = json.dumps(value, ensure_ascii=False).encode()
        while True:
            try:
                producer.produce(topic, key=key, value=data, on_delivery=delivered, **kwargs)
                return
            except BufferError:
                producer.poll(0.1)

    partitions = [(t, p) for t in TOPICS for p in producer.list_topics(t, timeout=10).topics[t].partitions]

    def heartbeat(ts):
        """Sends an empty message with the given time to every partition.

        The watermark is the lowest time across all partitions. Without a heartbeat it would be
        stopped by any partition that has no data at the moment.
        """
        for topic, partition in partitions:
            value = {"ts": ts, "capture": "heartbeat", "orig_h": "0.0.0.0", "delay": 0}
            value.update({"answers": []} if topic == "dns" else {"resp_h": "0.0.0.0"})
            produce(topic, "heartbeat", value, partition=partition)

    plan = arrivals(events, args)
    first, last = plan[0][0], plan[-1][0]
    tempo = f"{args.speed:g}x" if args.speed else "nejvyšší rychlost"
    print(f"{len(plan)} událostí, {(last - first) / 3600:.1f} h záznamu, {tempo}", flush=True)
    # The first message waits for the connection. It is sent in advance so as not to distort the start.
    heartbeat(first)
    producer.flush()
    began = shown = time.monotonic()
    clock = [(time.time(), first)]
    counts = dict.fromkeys(TOPICS, 0)
    next_beat = first + args.heartbeat
    for sent, (arrival, delay, event) in enumerate(plan):
        if args.speed:
            wait = began + (arrival - first) / args.speed - time.monotonic()
            while wait > 0:
                producer.poll(min(wait, 0.5))
                wait = began + (arrival - first) / args.speed - time.monotonic()
        while next_beat <= arrival:
            heartbeat(round(next_beat, 3))
            next_beat += args.heartbeat
            clock.append((time.time(), first + (time.monotonic() - began) * args.speed))
        topic = event["topic"]
        value = {k: v for k, v in event.items() if k != "topic"}
        value["delay"] = round(delay, 3)
        produce(topic, event["orig_h"], value)
        producer.poll(0)
        counts[topic] += 1
        if time.monotonic() - shown >= 5:
            shown = time.monotonic()
            print(f"  {sent + 1}/{len(plan)}  čas záznamu +{(arrival - first) / 3600:.2f} h", flush=True)
    took = time.monotonic() - began
    producer.flush()

    # The last heartbeat, far after the end, closes all open windows.
    heartbeat(max(e["ts"] for e in events) + END_MARGIN)
    undelivered = producer.flush(30)
    if failed or undelivered:
        raise SystemExit(f"Nedoručeno {len(failed) + undelivered} zpráv: {failed[:1]}")
    print(f"Hotovo za {took:.1f} s: " + ", ".join(f"{t} {n}" for t, n in counts.items()), flush=True)
    return clock


def reset(args):
    from confluent_kafka import KafkaException
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": args.bootstrap})
    names = [*TOPICS, "alerts"]
    present = [t for t in names if t in admin.list_topics(timeout=10).topics]
    if present:
        for future in admin.delete_topics(present).values():
            future.result()
    # Kafka deletes in the background, so the creation is retried.
    deadline = time.monotonic() + 30
    missing = names
    while missing:
        futures = admin.create_topics([
            # For detections Kafka stores its own arrival time, from which the detection delay is computed.
            NewTopic(t, args.partitions, 1, config={"message.timestamp.type": "LogAppendTime"} if t == "alerts" else {})
            for t in missing])
        missing = []
        for topic, future in futures.items():
            try:
                future.result()
            except KafkaException as error:
                if time.monotonic() > deadline:
                    raise SystemExit(f"Topic {topic} nejde založit: {error}")
                missing.append(topic)
        if missing:
            time.sleep(1)
    print(f"Prázdné topicy: {', '.join(names)} ({args.partitions} partitions)")


def share(text):
    value = float(text)
    if not 0 <= value <= 1:
        raise argparse.ArgumentTypeError("podíl musí být od 0 do 1")
    return value


def positive(text):
    value = float(text)
    if value < 0:
        raise argparse.ArgumentTypeError("hodnota nesmí být záporná")
    return value


def add_send_arguments(p):
    p.add_argument("--events", type=Path, default=Path("/data/replay/events.jsonl"))
    p.add_argument("--bootstrap", default="kafka:9092")
    p.add_argument("--captures", nargs="+", help="jen vybrané záchyty")
    p.add_argument("--hours", type=positive, default=0, help="jen začátek záznamu, 0 = celý")
    p.add_argument("--speed", type=positive, default=100, help="násobek skutečné rychlosti, 0 = bez čekání")
    p.add_argument("--ooo-share", type=share, default=0, help="podíl událostí mimo pořadí")
    p.add_argument("--ooo-max", type=positive, default=5, help="jejich největší zpoždění v s času záznamu")
    p.add_argument("--late-share", type=share, default=0, help="podíl pozdních událostí")
    p.add_argument("--late-by", type=positive, default=60, help="jejich zpoždění v s času záznamu")
    p.add_argument("--heartbeat", type=float, default=30, help="rozestup heartbeatů v s času záznamu")
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--append", action="store_true", help="neptat se na prázdné topicy")


def check_send_arguments(parser, args):
    if args.heartbeat <= 0:
        parser.error("--heartbeat musí být kladný")
    if args.ooo_share + args.late_share > 1:
        parser.error("--ooo-share a --late-share dají dohromady víc než 1")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)

    p = commands.add_parser("prepare")
    p.add_argument("captures", nargs="+", help="složky v data/zeek, například 8 normal-20")
    p.add_argument("--synthetic", action="store_true", help="přidat syntetické DNS→TLS události")
    p.add_argument("--zeek", type=Path, default=Path("/data/zeek"))
    p.add_argument("--out", type=Path, default=Path("/data/replay"))
    p.set_defaults(run=prepare)

    p = commands.add_parser("send")
    add_send_arguments(p)
    p.set_defaults(run=send)

    p = commands.add_parser("reset")
    p.add_argument("--bootstrap", default="kafka:9092")
    p.add_argument("--partitions", type=int, default=4)
    p.set_defaults(run=reset)

    args = parser.parse_args()
    if args.command == "send":
        check_send_arguments(parser, args)
    args.run(args)


if __name__ == "__main__":
    sys.exit(main())
