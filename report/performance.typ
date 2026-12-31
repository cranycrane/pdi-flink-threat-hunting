#let rows = csv("../results/performance_summary.csv", row-type: dictionary)
#let value(kind, pattern, engine, parallelism, rate, metric, scale) = {
  let r = rows.find(r => r.measurement == kind and r.pattern == pattern and r.engine == engine and r.parallelism == str(parallelism) and r.rate == rate and r.metric == metric)
  if r == none { return [--] }
  let digits = if float(r.mean) / scale < 10 { 1 } else { 0 }
  let show-number(x) = { let t = str(calc.round(float(x) / scale, digits: digits)); if digits == 1 and not t.contains(".") { t + ".0" } else { t } }
  [#show-number(r.mean) (#show-number(r.min)–#show-number(r.max))]
}
#let series = (("Scan, SQL", "scan_horizontal", "sql"), ("Beaconing, SQL", "beaconing", "sql"),
  ("DNS→TLS, SQL", "dns_tls", "sql"), ("DNS→TLS, CEP", "dns_tls", "cep"),
  ("DNS→conn, SQL", "dns_conn", "sql"), ("DNS→conn, CEP", "dns_conn", "cep"))

== Performance

This experiment measured how many events per second each pattern can process and how quickly a detection is reported. Every pattern was running alone. The results are summarised in @perf and shown in @throughput and @latency.

#figure(
  table(
    columns: (auto, 1fr, 1fr, 1fr, 1fr, 1fr),
    align: (left, right, right, right, right, right),
    table.hline(stroke: 0.9pt),
    table.header([], table.cell(colspan: 2, align: center)[Throughput (thousand/s)], table.cell(colspan: 3, align: center)[Latency, 95th percentile (s)]),
    [*Pattern*], [*P=1*], [*P=4*], [*5k/s, P=4*], [*45k/s, P=1*], [*45k/s, P=4*],
    table.hline(stroke: 0.5pt),
    ..for (name, p, e) in series {
      ([#name], value("max", p, e, 1, "", "throughput", 1000), value("max", p, e, 4, "", "throughput", 1000),
        value("rate", p, e, 4, "5000", "latency_p95", 1000), value("rate", p, e, 1, "45000", "latency_p95", 1000), value("rate", p, e, 4, "45000", "latency_p95", 1000))
    },
    table.hline(stroke: 0.9pt),
  ),
  caption: [Throughput and detection latency, mean and range of three runs, P stands for parallelism],
) <perf>

#figure(image("../results/performance_throughput_en.png", width: 84%), placement: auto, caption: [Maximum throughput by parallelism]) <throughput>

#figure(image("../results/performance_latency_en.png", width: 84%), placement: auto, caption: [Detection latency by input rate and parallelism]) <latency>

The main findings of the experiment are:

- *Low rate* -- At 5 thousand events per second, all patterns keep up with the input and 95% of detections are reported in about one second or less, in most runs in under half a second.
- *High rate* -- At 45 thousand events per second and parallelism of 4, scanning, DNS→TLS in FlinkCEP and DNS→connection in SQL reported 95% of detections in under one second in every run. Beaconing was the slowest with 2.2 to 14.1 s and its throughput dropped to 22 thousand events per second in the worst run, so it did not keep up with the input.
- *Parallelism* -- It helps DNS→connection the most. The other patterns gain less, because the load generator, Kafka and Flink share the same four processors, and additional parts of the job compete for them.
- *SQL and FlinkCEP* -- Neither implementation is faster in all conditions. In DNS→TLS, FlinkCEP had a lower latency at the high rate. In DNS→connection, SQL was the more stable one, while FlinkCEP with parallelism of 1 fell behind in two of the three runs, with a latency of up to 26 s.

The most expensive pattern under a sustained load is therefore *beaconing*. It keeps the state of every client and target pair, both the time of the last connection and the statistics of the window, and most of these pairs never become a detection. It was also the only pattern that ran out of memory during the preparation of the experiment, with 100 copies of the traffic and the default memory settings. Scanning is the cheapest, although it reads the same events, since it groups them by the client and the port only.

DNS→connection with parallelism of 1 processed prepared data more slowly than it later handled live traffic in some of the runs. A probable reason is that the DNS and connection topics are read at different speeds when catching up, and events of the faster one have to be kept in the state until the watermark of the slower one advances. This explanation was not verified by a separate measurement.

The ranges in @perf are wide. The computer has no active cooling and all components share it, thus small differences between the patterns should not be overestimated. In all runs, the detections were identical to the batch, which means that the overload delays the detections but does not lose them.
