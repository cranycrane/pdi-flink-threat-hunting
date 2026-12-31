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

This experiment measured how many events per second each pattern can process and how quickly a detection is reported. The patterns were running one at a time. The results are summarised in @perf, the maximum throughput is shown in @throughput and the latency in @latency.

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
  placement: auto,
  caption: [Throughput and detection latency, mean and range of three runs, P stands for parallelism],
) <perf>

#figure(image("../results/performance_throughput_en.png", width: 72%), placement: auto, caption: [Maximum throughput by parallelism, logarithmic scale]) <throughput>

#figure(image("../results/performance_latency_en.png", width: 72%), placement: auto, caption: [Detection latency by input rate and parallelism, logarithmic scale]) <latency>

At 5 thousand events per second, all patterns keep up with the input and report 95% of detections in about one second or less. At 45 thousand events per second and parallelism of 4, the latency of beaconing increased to 2.2--14.1~s and its throughput dropped to 22 thousand events per second in the worst run. This means that it did not keep up with the input. Therefore, beaconing is the *most expensive pattern* under a sustained load. It has to keep a state for every client and target pair, while most of these pairs never become a detection. Scanning is the cheapest one, as it groups the events only by the client and the port.

In terms of throughput by input rate, all patterns processed the full 5 thousand events per second. At 45 thousand and parallelism of 4, beaconing processed 32 thousand on average, DNS→TLS in SQL 39 thousand and the others 45 thousand. DNS→TLS in SQL therefore did not fully keep up either.

Higher parallelism significantly helped only DNS→connection. The other patterns gained less, because all components share the same four processors. Neither SQL nor FlinkCEP was faster in all conditions. FlinkCEP had a lower latency in DNS→TLS, while in DNS→connection with parallelism of 1, it fell behind in two of the three runs with a latency of up to 26~s.

The ranges in @perf are wide, thus small differences between the patterns should not be overestimated. In all runs, the detections were identical to the batch, which means that the overload delays the detections but does not lose them.
