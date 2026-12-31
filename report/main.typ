#import "@preview/arkheion:0.1.1": arkheion

#show: arkheion.with(
  title: "Threat Hunting over Network Telemetry in Flink",
  authors: ((name: "Jakub Jeřábek", email: "Faculty of Information Technology", affiliation: "Brno University of Technology"),),
  abstract: include "abstract.typ",
  keywords: ("Apache Flink", "Apache Kafka", "stream processing", "FlinkCEP", "MATCH_RECOGNIZE", "Zeek", "threat hunting", "DGA"),
  date: "December 31, 2026",
)
#set text(lang: "en", region: "GB", hyphenate: true, size: 10.5pt)
#set par(justify: true, leading: 0.62em, spacing: 0.95em)
#set table(stroke: none, inset: (x: 6pt, y: 4.5pt), align: left)
#show table.cell.where(y: 0): strong
#show figure.where(kind: table): set figure.caption(position: top)
#show figure: set block(breakable: false)
#show figure.caption: set text(9.5pt)
#show table: set text(9.5pt)
#show table: set par(justify: false)
#show raw.where(block: true): it => block(breakable: false, fill: luma(245), inset: 9pt, radius: 3pt, width: 100%, align(left, text(8.6pt, it)))
#show link: set text(fill: rgb("#0f4a96"))
#show ref: set text(fill: rgb("#0f4a96"))

#let tab(columns, caption, align: left, ..cells) = figure(
  table(columns: columns, align: align, table.hline(stroke: 0.9pt), ..cells.pos().slice(0, columns.len()),
    table.hline(stroke: 0.5pt), ..cells.pos().slice(columns.len()), table.hline(stroke: 0.9pt)),
  caption: caption,
)

= Introduction

Malware communicating over the network reveals itself by its behaviour. An infected computer contacts its command and control server at regular intervals (beaconing), queries DNS for artificially generated domains and connects to the returned address, or tries a single port on dozens of foreign hosts (scanning). These traces are visible even in encrypted traffic, because knowing the times, addresses and domain names is sufficient.

Traditionally, stored logs are analysed in a batch, typically once a day, which gives the attacker an advantage of several hours. Stream processing can report a detection within seconds. However, it needs to keep a state for every computer, deal with events that arrive late or out of order, and keep up with the input rate.

The research question of this project, given by the assignment @zadani, is: *How well can stream processing engines express and scale stateful threat-hunting patterns over network telemetry, and how do their results compare to batch analysis?*

To answer it, three patterns were implemented in Apache Flink. Beaconing and scanning are aggregations in a time window, and a DNS query followed by a connection is a sequence of two events. The sequence was implemented twice, in SQL using `MATCH_RECOGNIZE` and in Java using the FlinkCEP library. All detections are compared with an independent batch job in Apache Spark. The source code and scripts for reproducing all measurements are available in the repository @repo.

The report is divided into several sections. @theory describes the used technologies. @arch-sec and @data-sec describe the architecture of the solution and the preparation of data. @patterns-sec shows the implemented patterns and the domain classifier. @design-sec describes the design of the experiments and @results-sec discusses their results. The report is concluded in @conclusion.

= Technologies and Concepts <theory>

This section briefly describes the technologies used in the project and the concepts that are necessary for understanding the results.

*Apache Kafka* @kafka is a durable log of messages. Messages are divided into topics and topics into partitions, while the order is guaranteed only within a single partition. The key of a message is the address of the client. This means that all events of one computer stay in the correct order and are always processed by the same part of the job.

*Apache Flink* @flink is a system for stateful stream processing. A JobManager plans and supervises the job, and TaskManagers execute it in slots. Parallelism determines how many concurrent parts an operator is divided into. A source can not benefit from a parallelism higher than the number of partitions, because each partition is read by a single part only.

*Event time* is the time when the event happened in the network, as opposed to the time when it arrived. Windows computed in event time give the same result for live traffic and for a replay that is a hundred times faster. However, Flink needs to know when a window is complete.

For that purpose, Flink uses a *watermark*, which is a claim that no older events will arrive. In this project, it is the highest observed time minus 10 seconds. The watermark of the whole job is the minimum over all partitions, therefore a single silent partition is able to stop it. An event older than the watermark is considered late and is dropped. Waiting longer thus means fewer lost events, at the cost of later detections.

*Keyed state* is kept by Flink separately for every key, for example an unfinished window of one client. In this project, it is stored on the heap of the TaskManagers. A *checkpoint* is a consistent snapshot of the whole state and the positions in Kafka, from which the job continues after a failure. The larger the state, the more expensive the checkpoint.

*`MATCH_RECOGNIZE`* is a part of the SQL standard for finding sequences of rows, similar to regular expressions over events. *FlinkCEP* is a library for the same purpose in Java. Both are based on a non-deterministic finite automaton and sort the events by time first, so they need to wait for the watermark. In `MATCH_RECOGNIZE`, the events must directly follow each other and skipping has to be written explicitly as `X*?`. FlinkCEP offers the `followedBy` method for that.

= Architecture <arch-sec>

The architecture of the solution is shown in @arch. The streaming and the batch branch read an identical input. Due to that, any difference in the detections can be caused only by the way of processing.

#let node(x, y, name, note, main: false) = place(dx: x * 1mm, dy: y * 1mm, rect(
  width: 34mm, height: 13mm, radius: 2pt, inset: 3pt,
  stroke: if main { 1.2pt + rgb("#257de0") } else { 0.6pt + luma(110) },
  fill: if main { rgb("#e3eefb") } else { white },
  align(center + horizon, stack(spacing: 5pt, text(9pt, weight: "bold", name), text(7.8pt, note))),
))
#let arrow(..body) = {
  let b = body.pos().map(p => (p.at(0) * 1mm, p.at(1) * 1mm))
  for i in range(b.len() - 1) { place(line(start: b.at(i), end: b.at(i + 1), stroke: 0.7pt + luma(90))) }
  let (x0, y0) = b.at(-2)
  let (x, y) = b.at(-1)
  let head = if y == y0 { ((x, y), (x - 2mm, y - 1mm), (x - 2mm, y + 1mm)) } else { ((x, y), (x - 1mm, y - 2mm), (x + 1mm, y - 2mm)) }
  place(polygon(fill: luma(90), ..head))
}
#figure(
  box(width: 157mm, height: 76mm, align(top + left, {
    arrow((17, 13), (17, 20)); arrow((17, 33), (17, 40)); arrow((34, 46.5), (41, 46.5)); arrow((75, 46.5), (82, 46.5))
    arrow((116, 46.5), (123, 46.5)); arrow((17, 53), (17, 69.5), (41, 69.5)); arrow((75, 69.5), (82, 69.5))
    arrow((116, 69.5), (123, 69.5)); arrow((140, 53), (140, 63)); arrow((140, 33), (140, 40))
    node(0, 0, "PCAP captures", "malicious and benign"); node(0, 20, "Zeek", "conn, dns and ssl logs")
    node(0, 40, "events.jsonl", "merged by time"); node(41, 40, "Replayer", "speed and disorder")
    node(82, 40, "Kafka", "4 partitions per topic"); node(123, 40, "Flink", "SQL and FlinkCEP", main: true)
    node(123, 20, "DGA model", "domain score in Java"); node(41, 63, "Spark", "batch reference")
    node(82, 63, "expected.csv", "expected detections"); node(123, 63, "Comparison", "precision, recall")
    place(dx: 119mm, dy: 56.4mm, text(7.8pt, "topic alerts"))
  })),
  placement: auto,
  caption: [Architecture of the solution],
) <arch>

Everything runs in Docker Compose, namely one Kafka broker, a JobManager and two TaskManagers with four slots each. Data preparation and all experiments are executed using `make` commands. The main components are:

- *Replayer* -- Sends events according to their time, but faster, and is able to delay or shuffle a given part of them. The selection is determined by a seed, therefore every run can be repeated.
- *Heartbeats* -- An empty message with the current time is sent to every partition each 30 seconds of the record. Without it, the watermark would be stopped by any partition that has no data at the moment.
- *Domain score* -- Computed by a Java function directly in Flink. A Python function can not be called inside `MATCH_RECOGNIZE` and PyFlink does not offer a prebuilt package for Linux on ARM. Every build verifies that the Java and Python implementations return the same score.
- *Alerts* -- Detections of all patterns are written to one topic in a common format.

= Data Preparation <data-sec>

The input consists of 147,466 events from five malicious captures and one benign capture @ctu @mta, with a total length of 19.4 hours. The logs were generated by Zeek 9.0.2 @zeek from the original PCAP files, which were downloaded on 29 December 2026. The number of events in each capture is shown in @data.

#tab((auto, 1fr, auto, auto, auto), [Number of events by capture and type of log], align: (left, left, right, right, right),
  [Capture], [Content], [conn], [dns], [ssl],
  [CTU-13, scenario 1], [Neris: beaconing, spam], [31,735], [59,413], [63],
  [CTU-13, scenario 5], [Suspicious domains, HTTP], [1,549], [163], [72],
  [CTU-13, scenario 8], [Qvod: scanning of port 135, beaconing], [9,256], [260], [0],
  [CTU-13, scenario 12], [Periodic connections], [7,517], [854], [0],
  [ZLoader (2020-06-09)], [Connections to a DGA domain], [27], [2], [0],
  [CTU-Normal-20], [Benign traffic from Windows], [18,892], [15,089], [2,464],
  [Synthetic], [40 labelled DNS→TLS cases], [35], [40], [35],
) <data>

The captures were recorded in different years, therefore they had to be adjusted before merging:

- *Time* -- Every capture is shifted by a constant so that it starts on 1 January 2026 at 00:00 UTC. The intervals inside a capture do not change, which preserves the patterns.
- *Addresses* -- The infected computer has the same IP address in all CTU-13 scenarios. Local addresses are therefore renumbered by capture. For example, 147.32.84.165 from scenario 8 becomes 10.8.84.165.
- *Traceability* -- Every event contains the name of the capture and the `uid` identifier, which leads back to the original line in the Zeek log.

*Synthetic cases.* A query for a DGA domain followed by a TLS connection does not appear in the used captures, and it was not found in the remaining CTU-13 scenarios either. The malware of that time communicated mainly over HTTP. To address that, 40 labelled cases were added to the benign traffic. 20 of them should be detected and the other 20 are intentionally incorrect: a connection after more than 6 minutes, no connection, a non-existent domain or a common domain. To verify the pattern on real malware as well, a DNS→connection variant that accepts a connection on any port was implemented.

= Patterns and Domain Classifier <patterns-sec>

This section describes the implemented patterns, which are summarised in @vzory, and the classifier that recognises suspicious domains.

#tab((auto, 1fr, auto), [Implemented patterns],
  [Pattern], [Rule], [Implementation],
  [Horizontal scan], [A client unsuccessfully contacts at least 50 targets on one port within 5 minutes. The window slides by 1 minute.], [SQL],
  [Beaconing], [At least 10 gaps between connections of the same pair within an hour, average gap over 1 s, coefficient of variation below 0.2. The window slides by 10 minutes.], [SQL],
  [DNS→TLS], [A query for a domain with a score over 0.9 and a TLS connection to the returned IP address within 5 minutes.], [SQL and CEP],
  [DNS→connection], [The same with any type of connection.], [SQL and CEP],
) <vzory>

The coefficient of variation is the standard deviation of the gaps divided by their average. A program that reports every 60 seconds has this value close to zero, while a person browsing the web is well above one. The core of the sequence pattern in SQL is shown in @lst-sql and the same pattern in FlinkCEP in @lst-cep.

#figure(```sql
PARTITION BY client, server_ip
ORDER BY rt
ONE ROW PER MATCH
AFTER MATCH SKIP PAST LAST ROW
PATTERN (D X*? T) WITHIN INTERVAL '5' MINUTE
DEFINE D AS D.kind = 'DNS' AND D.score > 0.9,
       T AS T.kind = 'TLS'
```, caption: [Sequence pattern using `MATCH_RECOGNIZE`]) <lst-sql>

#figure(```java
Pattern.<Row>begin("dns", AfterMatchSkipStrategy.skipPastLastEvent())
    .where(SimpleCondition.of(DnsCepJob::isSuspiciousQuery))
    .followedBy("conn")
    .where(SimpleCondition.of(e -> !"DNS".equals(e.getField("kind"))))
    .within(WITHIN);
```, caption: [Sequence pattern using FlinkCEP]) <lst-cep>

*Domain classifier.* Domain generation algorithms (DGA) create domains that look like random letters. These are recognised by logistic regression over pairs and triples of characters and the length of the name. Only the registrable part of the domain without its suffix is evaluated, so random subdomains of CDN providers do not cause a problem. Benign domains come from the Tranco list @tranco of 27 December 2026 and malicious ones from a public collection of algorithms @dga. A quarter of the families is used only for testing, which shows how the model deals with unknown malware.

= Design of the Experiments <design-sec>

This section describes how the experiments were designed and what system they were running on. Except for correctness, every measurement was repeated three times, and the mean with the standard deviation is reported. For performance, the range between the lowest and the highest value is reported instead, because the individual runs differed significantly. The summary of the experiments is in @exp.

#tab((auto, 1fr, 1fr, auto), [Summary of the experiments],
  [Experiment], [Variables], [Metrics], [`make` command],
  [Correctness], [None, the whole record], [Precision and recall against Spark], [`compare`],
  [Disorder], [Shuffled (0, 10%) and late (0, 1, 5, 10%) events, watermark delay of 10, 30 and 90 s], [Missed and duplicated detections, detection delay], [`experiment-disorder`],
  [Performance], [Input rate of 5 and 45 thousand events/s, parallelism of 1 and 4], [Throughput, latency], [`experiment-performance`],
  [State], [Window length], [State size, checkpoint duration], [`experiment-state`],
) <exp>

*Hardware and configuration.* The experiments were done on a MacBook Air with an Apple (ARM) processor and Docker 29.2.1 with 4 CPUs and 7.7 GB of memory. The used versions were Flink 2.2.0, Kafka 4.1.0, Spark 4.0.1 and Kafka connector 5.0.0-2.2. Topics have 4 partitions, the default watermark delay is 10 s and a checkpoint is made every 30 s. The TaskManagers had 1,728 MB of memory in the disorder experiment and 2,200 MB in the performance and state experiments. The load generator, Kafka and Flink share a single computer. This means that the results are suitable for comparing the patterns with each other, not as the performance of a production cluster.

*Disorder* was measured on the first 2 hours of the record, replayed 100 times faster. The detection delay is expressed in the time of the record, from the end of the window or from the connection until the alert is written to Kafka. To prevent the overhead from being distorted by the speed-up, Flink advances the watermark and sends data every 5 ms in this experiment. A warm-up run that is not included in the results was made before the measurement.

*Performance* requires more data than the captures contain, so the traffic was multiplied. Every copy contains the same events from different clients. The copies do not affect each other, therefore it was possible to verify in every run that Flink found exactly the same number of detections as the batch. Throughput was measured on data prepared in Kafka in advance, between the first and the last detection, which excludes the start of the job. Latency is the real time between sending the event after which the watermark allows a detection to be closed and writing the alert. The waiting for late events itself is not included.

= Results <results-sec>

This section presents the results of the experiments, starting with the comparison against the batch and followed by the influence of late events, performance, and size of the state. The section concludes with an evaluation of the classifier and a comparison of both implementations of the sequence pattern.

== Correctness

When no events are late, the stream finds exactly the same detections as the batch, both in SQL and CEP. The results are shown in @spravnost.

#tab((1fr, auto, auto, auto, auto, auto), [Detections of Flink and the batch reference on the whole record], align: (left, right, right, right, right, right),
  [Pattern], [Batch], [Flink], [Precision], [Recall], [Duplicates],
  [Horizontal scan, SQL], [491], [491], [100%], [100%], [0],
  [Beaconing, SQL], [120], [120], [100%], [100%], [0],
  [DNS→TLS, SQL and CEP], [20], [20], [100%], [100%], [0],
  [DNS→connection, SQL and CEP], [31], [31], [100%], [100%], [0],
) <spravnost>

The comparison is strict and requires the same client, target, port and time interval. Every window is a separate detection, so the 491 detections of scanning correspond to 30 incidents and the 120 detections of beaconing to 6 incidents. From the 40 synthetic cases, Flink reported all 20 correct ones and none of the 20 incorrect ones. It is worth noting that precision and recall express the agreement with the batch, not whether the detection is really malware.

The first measurement did not reach this agreement. The DNS→connection pattern in SQL found only 26 of the 31 detections, and all 5 missing ones belonged to a single partition. The most probable cause is the `table.exec.source.idle-timeout` setting, which excludes a silent partition from the watermark. Under load, it apparently also marked a partition that had data, and its events then became late. After replacing this setting with heartbeats from the replayer, the results were identical.

== Late and Out-of-order Events

This experiment shows how the detections are affected by events that arrive 60 s late. The results in @recall and @disorder show that the only deciding factor is whether Flink waits longer than the events are delayed.

#tab((1fr, auto, auto, auto, auto, auto), [Average recall by watermark delay and share of late events], align: (left, right, right, right, right, right),
  [Pattern], [10 s, 5%], [10 s, 10%], [30 s, 5%], [30 s, 10%], [90 s],
  [Horizontal scan, SQL], [99%], [99%], [99%], [99%], [100%],
  [DNS→TLS, SQL], [93%], [83%], [93%], [83%], [100%],
  [DNS→connection, SQL], [87%], [77%], [86%], [79%], [100%],
  [Beaconing, SQL], [36%], [13%], [41%], [13%], [100%],
) <recall>

#figure(image("../results/disorder_recall_en.png", width: 100%), placement: auto, caption: [Recall by the share of shuffled and late events, three repetitions]) <disorder>

Several observations can be made from the results:

- *Watermark delay of 30 s did not help* -- It is shorter than the delay of 60 s, so practically the same events are lost as with 10 s.
- *Shuffled events are not a problem* -- Moving 10% of events by 0 to 5 s did not cause a single missed detection, because it fits even in the shortest watermark delay.
- *Patterns differ in sensitivity* -- Scanning only counts targets and is not affected by a few missing ones. The sequence is lost when any of its two events is lost, which for 10% of late events corresponds to approximately $0.9 dot 0.9 = 81%$. Beaconing suffers the most, because every missing connection doubles one gap and the coefficient of variation exceeds the threshold.
- *No detection was duplicated* -- Occasionally, a detection with a different interval appeared, when the query was matched with a later connection.

The price for completeness is time, as shown in @delay. Without late events, a detection arrives in 13 to 17 s with a watermark delay of 10 s, in 33 to 36 s with 30 s and in 93 to 97 s with 90 s. Therefore, waiting for 90 s makes sense when logs are collected from several delayed sensors, while 10 s is sufficient for a single sensor.

#figure(image("../results/disorder_delay_en.png", width: 72%), placement: auto, caption: [Median detection delay in the time of the record, without late events]) <delay>

When the same conditions were measured again, the recall was identical in 170 out of 174 cases. Small differences arise because the watermark advances according to the real time, and a borderline event is sometimes processed in time and sometimes not. For the same reason, SQL and CEP differed by one detection in a single run.

#include "performance.typ"

#include "state.typ"

== Domain Classifier

The model incorrectly marks 0.34% of benign domains. It recognises three quarters of domains from known families and slightly less than half from unknown ones, as shown in @dgatab.

#tab((1fr, auto, auto, auto, auto), [Results of the classifier on test data with a threshold of 0.9], align: (left, right, right, right, right),
  [Test set], [Accuracy], [Precision], [Recall], [ROC AUC],
  [Known families (4,322 domains)], [95.2%], [97.9%], [74.7%], [0.990],
  [Unknown families (11,790 domains)], [80.3%], [98.8%], [47.3%], [0.904],
) <dgatab>

The threshold of 0.9 was chosen in favour of precision, because an analyst overwhelmed by false alerts would stop using the system. Domains of ZLoader, which were not used for training, are recognised in 99.9% of cases. On the other hand, the model fails on families that combine real words (0% for suppobox), since these do not look random. The variant of n-grams was selected using the same test on a smaller amount of data, so the results may be slightly optimistic.

== Example of a Traced Detection

The DNS→connection pattern detected real traffic of the ZLoader malware. At 00:02:26.8, the computer 10.201.9.102 queried the domain `snnmnkxdhflwgthqismb.com` (score 0.999) and received the address 188.68.221.239. After 0.43 s, it connected to this address on port 80. In the Zeek logs, these are the records with `uid` CPyFIv2OS7lCa3xmuc (dns) and ChR17j31kJjebNidKi (conn). Because the communication used HTTP, the variant limited to TLS did not find it, as expected.

== Comparison of Flink SQL and FlinkCEP

The main differences between both implementations of the DNS→TLS pattern are summarised in @sqlcep.

#tab((1fr, 1fr, 1fr), [Comparison of the implementations of the DNS→TLS pattern],
  [Property], [SQL (`MATCH_RECOGNIZE`)], [FlinkCEP (Java)],
  [Lines of code], [13], [86, of which 66 without imports],
  [Detections], [Identical to the batch], [Identical to the batch],
  [Skipping events], [Explicitly as `X*?`], [`followedBy`],
  [Conditions], [SQL expressions and Java functions], [Any Java code],
  [Timed-out matches (query without a connection)], [Not easily available], [Can be processed when the window expires],
  [Window aggregation (scan, beaconing)], [Natural, 9 and 13 lines], [Not suitable],
  [Deployment of a change], [Text file], [Compilation and a new image],
) <sqlcep>

For these patterns, SQL is the better option, since it finds the same detections with approximately one sixth of the code. FlinkCEP makes sense when the conditions can not be written in SQL or when it is necessary to react to unfinished matches. During the implementation, the following limitations were found:

- *Python functions* -- They can not be used inside `MATCH_RECOGNIZE`.
- *Views* -- A query with `MATCH_RECOGNIZE` could not be saved as a view, therefore every pattern is a separate file.
- *Table definitions* -- The FlinkCEP job uses the table definitions from SQL. Otherwise, it would need to implement reading from Kafka and type conversion, which would make it even longer.

*Debugging.* In SQL, an error is reported immediately after submitting the query, but when the pattern does not find anything, the reason is not visible. It helped to run the inner view separately. In FlinkCEP, it is possible to add a log to the condition, but every change requires compilation and a new build. In both cases, most of the time was spent on the watermark, not on the pattern itself.

#include "conclusion.typ"

#heading(numbering: none)[References]
#bibliography("refs.bib", title: none, style: "ieee")
