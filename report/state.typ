#let state-rows = csv("../results/state_summary.csv", row-type: dictionary)
#let pm(r, metric, digits) = {
  let show-number(x) = { let t = str(calc.round(float(x), digits: digits)); if digits > 0 { let d = if t.contains(".") { t.split(".").at(1).len() } else { t += "."; 0 }; t + "0" * (digits - d) } else { t } }
  [#show-number(r.at(metric + "_mean")) ± #show-number(r.at(metric + "_sd"))]
}
#let state-series = (("Scan, SQL", "scan_horizontal", 2), ("Beaconing, SQL", "beaconing", 1), ("DNS→conn, SQL", "dns_conn", 2))

== State Size

This experiment measured how the length of the window affects the size of the state and the duration of checkpoints. The input rate was 15 thousand events per second, which all patterns are able to handle, the parallelism was 2 and a full checkpoint was made every second. The size was read from the checkpoints. Since each of them contains the whole state, the state size in @statetab is also the checkpoint size.

#figure(
  table(
    columns: (auto, 1fr, 1fr, 1fr, 1fr, 1fr),
    align: (left, right, right, right, right, right),
    table.hline(stroke: 0.9pt),
    table.header([Pattern], [Window (min)], [Mean state (MB)], [Max. state (MB)], [Mean checkpoint (ms)], [Max. checkpoint (ms)]),
    table.hline(stroke: 0.5pt),
    ..for (name, p, d) in state-series {
      for r in state-rows.filter(r => r.pattern == p).sorted(key: r => int(r.window_min)) {
        ([#name], [#r.window_min], pm(r, "state_mean_mb", d), pm(r, "state_max_mb", d), pm(r, "duration_mean_ms", 0), pm(r, "duration_max_ms", 0))
      }
    },
    table.hline(stroke: 0.9pt),
  ),
  placement: auto,
  caption: [State size and checkpoint duration by window length, mean ± standard deviation of three runs],
) <statetab>

The state of scanning grows almost in proportion to the window, because Flink has to remember all targets contacted within it. Beaconing has by far the largest state, more than ten times larger than the other patterns, although a window four times longer increased it only from 8 to 13 MB. A probable reason is that a large part of the state is the time of the last connection of every pair, which does not depend on the window and is never removed. In the case of DNS→connection, the window had no measurable effect, since only queries for suspicious domains wait for a connection and there are few of them.

Checkpoints take tens of milliseconds for scanning and DNS→connection and hundreds of milliseconds for beaconing. The differences between windows are smaller than the variability of the measurement. With the default interval of 30~s, checkpoints are not a limitation for any of the patterns at this rate.
