"""Příprava Zeek logů a jejich přehrání do Kafky.

  prepare  sloučí záchyty do jednoho seřazeného souboru events.jsonl
  send     pošle události do Kafky ve zvoleném tempu
  reset    smaže a znovu založí topicy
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
# Pole převzatá ze Zeeku; tečky v názvech (id.orig_h) se odstraní.
FIELDS = {
    "conn": ("uid", "id.orig_h", "id.resp_h", "id.resp_p", "proto", "conn_state", "orig_bytes"),
    "dns": ("uid", "id.orig_h", "query", "answers"),
    "ssl": ("uid", "id.orig_h", "id.resp_h", "server_name"),
}
# Všechny záchyty začnou ve stejný, pevně daný okamžik, aby šel běh zopakovat.
START = datetime(2026, 1, 1, tzinfo=timezone.utc).timestamp()
LOCAL_NETS = [ipaddress.ip_network(n) for n in
              ("147.32.0.0/16", "10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")]
# O kolik za poslední událostí leží koncová značka: nejdelší okno (1 h) s rezervou.
END_MARGIN = 2 * 3600


class IpMap:
    """Přečísluje místní adresy: 147.32.84.165 ze scénáře 8 -> 10.8.84.165."""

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
            return text  # odpověď DNS může být i jméno (CNAME)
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


def prepare(args):
    captures, maps = [], []
    for name in args.captures:
        events, ip_map = load_capture(args.zeek, name)
        hours = (events[-1]["ts"] - START) / 3600
        print(f"{name}: {len(events)} událostí, {hours:.1f} h")
        captures.append(events)
        maps.append(ip_map)
    args.out.mkdir(parents=True, exist_ok=True)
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
    """Vrátí (čas příchodu, zpoždění, událost) seřazené podle příchodu.

    Čas události `ts` se nemění, posouvá se jen okamžik odeslání.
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


def send(args):
    from confluent_kafka import Consumer, Producer

    with args.events.open(encoding="utf-8") as f:
        events = [json.loads(line) for line in f]
    if args.captures:
        events = [e for e in events if e["capture"] in args.captures]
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

    plan = arrivals(events, args)
    first, last = plan[0][0], plan[-1][0]
    tempo = f"{args.speed:g}x" if args.speed else "nejvyšší rychlost"
    print(f"{len(plan)} událostí, {(last - first) / 3600:.1f} h záznamu, {tempo}", flush=True)
    began = shown = time.monotonic()
    counts = dict.fromkeys(TOPICS, 0)
    for sent, (arrival, delay, event) in enumerate(plan):
        if args.speed:
            wait = began + (arrival - first) / args.speed - time.monotonic()
            while wait > 0:
                producer.poll(min(wait, 0.5))
                wait = began + (arrival - first) / args.speed - time.monotonic()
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

    # Koncová značka v každé partition posune watermark, aby se zavřela poslední okna.
    end = max(e["ts"] for e in events) + END_MARGIN
    for topic in TOPICS:
        for p in producer.list_topics(topic, timeout=10).topics[topic].partitions:
            marker = {"ts": end, "capture": "end", "orig_h": "0.0.0.0", "delay": 0}
            if topic == "dns":
                marker["answers"] = []
            else:
                marker["resp_h"] = "0.0.0.0"
            produce(topic, "end", marker, partition=p)
    undelivered = producer.flush(30)
    if failed or undelivered:
        raise SystemExit(f"Nedoručeno {len(failed) + undelivered} zpráv: {failed[:1]}")
    print(f"Hotovo za {took:.1f} s: " + ", ".join(f"{t} {n}" for t, n in counts.items()))


def reset(args):
    from confluent_kafka import KafkaException
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": args.bootstrap})
    names = [*TOPICS, "dns-scored"]
    present = [t for t in names if t in admin.list_topics(timeout=10).topics]
    if present:
        for future in admin.delete_topics(present).values():
            future.result()
    # Kafka maže na pozadí, založení se proto opakuje.
    deadline = time.monotonic() + 30
    missing = names
    while missing:
        futures = admin.create_topics([NewTopic(t, args.partitions, 1) for t in missing])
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


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)

    p = commands.add_parser("prepare")
    p.add_argument("captures", nargs="+", help="složky v data/zeek, například 8 normal-20")
    p.add_argument("--zeek", type=Path, default=Path("/data/zeek"))
    p.add_argument("--out", type=Path, default=Path("/data/replay"))
    p.set_defaults(run=prepare)

    p = commands.add_parser("send")
    p.add_argument("--events", type=Path, default=Path("/data/replay/events.jsonl"))
    p.add_argument("--bootstrap", default="kafka:9092")
    p.add_argument("--captures", nargs="+", help="jen vybrané záchyty")
    p.add_argument("--speed", type=positive, default=100, help="násobek skutečné rychlosti, 0 = bez čekání")
    p.add_argument("--ooo-share", type=share, default=0, help="podíl událostí mimo pořadí")
    p.add_argument("--ooo-max", type=positive, default=5, help="jejich největší zpoždění v s času záznamu")
    p.add_argument("--late-share", type=share, default=0, help="podíl pozdních událostí")
    p.add_argument("--late-by", type=positive, default=60, help="jejich zpoždění v s času záznamu")
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--append", action="store_true", help="neptat se na prázdné topicy")
    p.set_defaults(run=send)

    p = commands.add_parser("reset")
    p.add_argument("--bootstrap", default="kafka:9092")
    p.add_argument("--partitions", type=int, default=4)
    p.set_defaults(run=reset)

    args = parser.parse_args()
    if args.command == "send" and args.ooo_share + args.late_share > 1:
        parser.error("--ooo-share a --late-share dají dohromady víc než 1")
    args.run(args)


if __name__ == "__main__":
    sys.exit(main())
