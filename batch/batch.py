"""Referenční dávka ve Sparku: stejné vzory jako ve Flinku, nad celým souborem najednou.

Používá stejný model DGA. Vzory jsou napsané nezávisle na Flinku; DNS dotaz se
spojením se hledá oknem a spojením tabulek, ne automatem.
"""
import argparse
import csv
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

FAILED = ("S0", "REJ", "RSTO", "RSTOS0")
COLUMNS = ("pattern", "client", "target", "port", "domain", "score", "start_ts", "end_ts")
SCHEMA = ("topic STRING, ts DOUBLE, orig_h STRING, resp_h STRING, resp_p INT, conn_state STRING, "
          "query STRING, answers ARRAY<STRING>")


def alerts(df, pattern, **columns):
    """Sjednotí sloupce výsledku; co vzor nemá, zůstane prázdné."""
    return df.select(F.lit(pattern).alias("pattern"),
                     *[columns.get(c, F.lit(None)).alias(c) for c in COLUMNS[1:]])


def window_bounds():
    return {"start_ts": F.col("window.start").cast("double"), "end_ts": F.col("window.end").cast("double")}


def scans(conn):
    failed = conn.where(F.col("conn_state").isin(*FAILED))
    window = F.window("time", "5 minutes", "1 minute")
    horizontal = (failed.groupBy(window, "orig_h", "resp_p")
                  .agg(F.countDistinct("resp_h").alias("n")).where("n >= 50"))
    vertical = (failed.groupBy(window, "orig_h", "resp_h")
                .agg(F.countDistinct("resp_p").alias("n")).where("n >= 50"))
    return [
        alerts(horizontal, "scan_horizontal", client=F.col("orig_h"), port=F.col("resp_p"),
               score=F.col("n"), **window_bounds()),
        alerts(vertical, "scan_vertical", client=F.col("orig_h"), target=F.col("resp_h"),
               score=F.col("n"), **window_bounds()),
    ]


def beaconing(conn):
    key = ["orig_h", "resp_h", "resp_p"]
    previous = F.lag("ts").over(Window.partitionBy(*key).orderBy("ts"))
    stats = (conn.withColumn("gap", F.col("ts") - previous)
             .groupBy(F.window("time", "1 hour", "10 minutes"), *key)
             .agg(F.count("gap").alias("n"), F.avg("gap").alias("mean"), F.stddev_pop("gap").alias("sd"))
             .where("n >= 10 AND mean > 1 AND sd / mean < 0.2"))
    return alerts(stats, "beaconing", client=F.col("orig_h"), target=F.col("resp_h"), port=F.col("resp_p"),
                  score=F.col("sd") / F.col("mean"), **window_bounds())


def dns_then(pattern, dns, connections):
    """Ke každému spojení nejstarší podezřelý dotaz z posledních 5 minut.

    Dotaz musí být novější než předchozí spojení téže dvojice, protože nález
    končí prvním spojením a stejný dotaz se už podruhé nepočítá.
    """
    pair = Window.partitionBy("client", "target")
    second = (connections.select(F.col("orig_h").alias("client"), F.col("resp_h").alias("target"),
                                 F.col("ts").alias("end_ts"))
              .withColumn("previous", F.lag("end_ts").over(pair.orderBy("end_ts"))))
    found = (second.join(dns, ["client", "target"])
             .where("dns_ts <= end_ts AND end_ts - dns_ts < 300 AND (previous IS NULL OR dns_ts > previous)")
             .groupBy("client", "target", "end_ts")
             .agg(F.min_by(F.struct("domain", "score", "dns_ts"), "dns_ts").alias("first")))
    return alerts(found, pattern, client=F.col("client"), target=F.col("target"), domain=F.col("first.domain"),
                  score=F.col("first.score"), start_ts=F.col("first.dns_ts"), end_ts=F.col("end_ts"))


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--events", default="/data/replay/events.jsonl")
    p.add_argument("--hours", type=float, default=0, help="jen začátek záznamu, 0 = celý")
    p.add_argument("--dga", type=Path, default=Path("/app/dga"), help="složka se scorer.py a model.json")
    p.add_argument("--out", type=Path, default=Path("/results/expected.csv"))
    args = p.parse_args()

    spark = (SparkSession.builder.master("local[*]").appName("pdi-batch")
             .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "8").config("spark.driver.memory", "2g").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    events = spark.read.schema(SCHEMA).json(args.events).withColumn("time", F.timestamp_seconds("ts"))
    if args.hours:
        start = events.agg(F.min("ts")).first()[0]
        events = events.where(F.col("ts") < start + args.hours * 3600)
    events.cache()
    conn, dns, ssl = (events.where(F.col("topic") == t) for t in ("conn", "dns", "ssl"))

    # Skóre stačí spočítat jednou pro každou doménu, jejich seznam se vejde do paměti.
    sys.path.insert(0, str(args.dga))
    from scorer import Model
    model = Model.load(args.dga / "model.json")
    domains = [r[0] for r in dns.select("query").where("query IS NOT NULL").distinct().collect()]
    scores = spark.createDataFrame([(d, model.score(d)) for d in domains], "domain STRING, score DOUBLE")
    suspicious = (dns.select(F.col("orig_h").alias("client"), F.col("query").alias("domain"),
                             F.col("ts").alias("dns_ts"), F.explode("answers").alias("target"))
                  .join(scores.where(F.col("score") > model.threshold), "domain"))

    results = [*scans(conn), beaconing(conn),
               dns_then("dns_tls", suspicious, ssl), dns_then("dns_conn", suspicious, conn)]
    rows = [r for df in results for r in df.withColumn("score", F.col("score").cast(DoubleType())).collect()]
    rows.sort(key=lambda r: [str(r[c]) for c in ("pattern", "start_ts", "client", "target", "port")])
    with args.out.open("w", newline="", encoding="utf-8") as f:
        out = csv.writer(f)
        out.writerow(COLUMNS)
        out.writerows(["" if v is None else v for v in r] for r in rows)
    owner = args.out.parent.stat()  # kontejner běží jako root, výsledek má patřit uživateli
    if os.getuid() == 0:
        os.chown(args.out, owner.st_uid, owner.st_gid)
    counts = {}
    for r in rows:
        counts[r["pattern"]] = counts.get(r["pattern"], 0) + 1
    print("Dávka našla: " + ", ".join(f"{k} {v}" for k, v in sorted(counts.items())))


if __name__ == "__main__":
    main()
