"""Web demo: shows detections from Kafka and finds the original Zeek events behind them.

The server only reads the topics and keeps their content in memory. Flink finds the patterns,
nothing is detected here; as a check, the value of a detection is recomputed from its events.
Started by make demo.
"""
import json
import statistics
import subprocess
import sys
import threading
import time
import urllib.request
from collections import defaultdict, deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from confluent_kafka import Consumer, TopicPartition

KAFKA = "kafka:9092"
FLINK = "http://jobmanager:8081"
ZEEK = Path("/data/zeek")
PAGE = Path(__file__).with_name("index.html")
TOPICS = ("conn", "dns", "ssl")
START = 1767225600.0  # start of the record, the same as in replay.py
SPEEDS = (30, 60, 120)
HOURS = 2  # the first 2 hours contain detections of all patterns that occur in the captures
FAILED_STATES = {"S0", "REJ", "RSTO", "RSTOS0"}  # the same as in scan_*.sql
SYNTHETIC_NET = "203.0.113."  # servers of the synthetic events, see replay.py
TABLE_ROWS = 200

lock = threading.Lock()
events = defaultdict(list)  # client -> [event]
alerts = []
counts = dict.fromkeys(TOPICS, 0)
recent = deque(maxlen=8)
status = {"clock": None, "jobs": [], "replay": "ready", "message": ""}


def consume():
    consumer = Consumer({"bootstrap.servers": KAFKA, "group.id": "demo", "enable.auto.commit": False})
    known = consumer.list_topics(timeout=30).topics
    consumer.assign([TopicPartition(t, p, 0) for t in (*TOPICS, "alerts") for p in known[t].partitions])
    while True:
        messages = [m for m in consumer.consume(2000, 0.2) if not m.error()]
        with lock:
            for message in messages:
                topic, value = message.topic(), json.loads(message.value())
                if topic == "alerts":
                    value["id"] = len(alerts)
                    value["synthetic"] = (value["target"] or "").startswith(SYNTHETIC_NET)
                    alerts.append(value)
                elif value["capture"] != "heartbeat":
                    value["topic"] = topic
                    events[value["orig_h"]].append(value)
                    counts[topic] += 1
                    recent.append(value)
                    status["clock"] = max(status["clock"] or 0, value["ts"])
                    # The data may also have been sent by make replay from a terminal.
                    if status["replay"] == "ready":
                        status["replay"] = "external"


def watch_flink():
    while True:
        try:
            with urllib.request.urlopen(FLINK + "/jobs/overview", timeout=5) as response:
                found = json.load(response)["jobs"]
            running = [j["name"] for j in found if j["state"] == "RUNNING"]
        except (OSError, ValueError):
            running = []
        with lock:
            status["jobs"] = running
        time.sleep(2)


def replay(speed):
    result = subprocess.run([sys.executable, "/app/replay.py", "send", "--hours", str(HOURS), "--speed", str(speed)],
                            capture_output=True, text=True)
    with lock:
        status["replay"] = "failed" if result.returncode else "done"
        status["message"] = result.stderr.strip()[-500:] if result.returncode else ""


def start_replay(speed):
    with lock:
        if status["replay"] != "ready":
            return False
        status["replay"] = "running"
    threading.Thread(target=replay, args=(speed,), daemon=True).start()
    return True


def state(since):
    with lock:
        return {**status, "start": START, "hours": HOURS, "counts": dict(counts),
                "alerts": alerts[since:], "recent": list(recent)}


def evidence(number):
    """The events behind a detection and the value recomputed from them."""
    with lock:
        if not 0 <= number < len(alerts):
            return None
        alert = alerts[number]
        own = list(events[alert["client"]])
    own.sort(key=lambda e: e["ts"])
    start, end = alert["start_ts"], alert["end_ts"]
    points, check = [], None

    if alert["pattern"] == "beaconing":
        same = [e for e in own if e["topic"] == "conn" and e["resp_h"] == alert["target"]
                and e["resp_p"] == alert["port"] and e["ts"] < end]
        rows = [e for e in same if e["ts"] >= start]
        # A gap belongs to the later event, so for the first one in a window it reaches before the start.
        points = [[b["ts"], b["ts"] - a["ts"]] for a, b in zip(same, same[1:]) if b["ts"] >= start]
        gaps = [gap for _, gap in points]
        if gaps and statistics.fmean(gaps):
            check = statistics.pstdev(gaps) / statistics.fmean(gaps)
    elif alert["pattern"].startswith("scan_"):
        horizontal = alert["pattern"] == "scan_horizontal"
        fixed, counted = ("resp_p", "resp_h") if horizontal else ("resp_h", "resp_p")
        wanted = alert["port"] if horizontal else alert["target"]
        rows = [e for e in own if e["topic"] == "conn" and start <= e["ts"] < end
                and e[fixed] == wanted and e["conn_state"] in FAILED_STATES]
        seen = set()
        for e in rows:
            if e[counted] not in seen:
                seen.add(e[counted])
                points.append([e["ts"], len(seen)])
        check = len(seen)
    else:
        topic = "ssl" if alert["pattern"] == "dns_tls" else "conn"
        rows = [e for e in own
                if e["topic"] == "dns" and abs(e["ts"] - start) < 1e-3 and alert["target"] in e["answers"]
                or e["topic"] == topic and abs(e["ts"] - end) < 1e-3 and e["resp_h"] == alert["target"]]
    return {"alert": alert, "total": len(rows), "events": rows[:TABLE_ROWS], "points": points, "check": check}


def zeek_lines(capture, topic, uid):
    """The original lines of the Zeek log, before the time shift and address renumbering."""
    if topic not in TOPICS or capture not in {p.name for p in ZEEK.iterdir()}:
        return []
    found = []
    with (ZEEK / capture / f"{topic}.log").open(encoding="utf-8") as f:
        for line in f:
            if uid in line and (row := json.loads(line)).get("uid") == uid:
                found.append(row)
    return found[:20]


class Handler(BaseHTTPRequestHandler):
    def reply(self, body, code=200, kind="application/json"):
        data = body if isinstance(body, bytes) else json.dumps(body, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header("Content-Type", f"{kind}; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        url = urlparse(self.path)
        query = {k: v[0] for k, v in parse_qs(url.query).items()}
        try:
            if url.path == "/":
                self.reply(PAGE.read_bytes(), kind="text/html")
            elif url.path == "/api/state":
                self.reply(state(max(0, int(query.get("since", 0)))))
            elif url.path == "/api/evidence" and (found := evidence(int(query["id"]))):
                self.reply(found)
            elif url.path == "/api/zeek":
                self.reply(zeek_lines(query["capture"], query["topic"], query["uid"]))
            else:
                self.reply({"error": "nenalezeno"}, 404)
        except (KeyError, ValueError):
            self.reply({"error": "neplatný dotaz"}, 400)

    def do_POST(self):
        url = urlparse(self.path)
        # Another website open in the same browser must not be able to start the replay.
        origin = self.headers.get("Origin")
        if origin and urlparse(origin).netloc != self.headers.get("Host"):
            return self.reply({"error": "cizí původ"}, 403)
        speed = parse_qs(url.query).get("speed", [""])[0]
        if url.path != "/api/replay" or speed not in map(str, SPEEDS):
            return self.reply({"error": "neplatný požadavek"}, 400)
        started = start_replay(int(speed))
        self.reply({"started": started}, 200 if started else 409)

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    for job in (consume, watch_flink):
        threading.Thread(target=job, daemon=True).start()
    ThreadingHTTPServer(("", 8000), Handler).serve_forever()
