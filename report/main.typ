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

#let tab(columns, caption, align: left, placement: none, ..cells) = figure(
  table(columns: columns, align: align, table.hline(stroke: 0.9pt), ..cells.pos().slice(0, columns.len()),
    table.hline(stroke: 0.5pt), ..cells.pos().slice(columns.len()), table.hline(stroke: 0.9pt)),
  caption: caption, placement: placement,
)

= Introduction

Threat hunting is the process of searching for malicious activity that was not detected by common security tools. Although the content of network traffic is usually encrypted, malware can still be recognised by its behaviour. An infected computer contacts its command and control server at regular intervals (beaconing), queries DNS for artificially generated domains and connects to the returned address, or tries a single port on many foreign hosts (scanning).

Network logs are traditionally analysed in a batch, for example once a day, which gives the attacker an advantage of several hours. Stream processing is able to report a detection within seconds, at the cost of having to maintain a state for every computer, handle events that arrive late or out of order, and keep up with the input rate.

The research question, given by the assignment @zadani, is: *How well can stream processing engines express and scale stateful threat-hunting patterns over network telemetry, and how do their results compare to batch analysis?* To answer it, three patterns were implemented in Apache Flink and compared with an independent batch job in Apache Spark. The source code, including scripts for reproducing all measurements, is available in the repository @repo.

The report is divided into several sections. @theory describes the theoretical background. @arch-sec focuses on the architecture of the solution and the preparation of data. @patterns-sec describes the implemented patterns and the domain classifier. @design-sec describes the design of the experiments, and @results-sec discusses their results. The report is concluded in @conclusion.

= Theoretical Background <theory>

This section briefly describes the technologies used in this project and the concepts that are necessary for understanding the results.

*Apache Kafka* @kafka is a durable log of messages, which are divided into topics and partitions. The order of messages is guaranteed only within a single partition. In this project, the address of the client is used as the key of a message, which means that all events of one computer stay in the correct order.

*Apache Flink* @flink is a system for stateful stream processing. It consists of a JobManager, which supervises the job, and TaskManagers, which execute it. Parallelism determines into how many concurrent parts the job is divided. The state is kept separately for every key, for example for every client, and is regularly saved in a *checkpoint*, from which the job can continue after a failure.

*Event time and watermark* -- Windows are computed according to the time when the event happened, not when it arrived. Therefore, Flink needs to know when a window is complete. For that purpose, it uses a watermark, which is a claim that no older events will arrive. In this project, it is calculated as the highest observed time minus 10 seconds. Events older than the watermark are dropped. This means that a longer delay of the watermark results in fewer lost events, but also in later detections. As the watermark of the job is the minimum over all partitions, a single silent partition is able to stop it.

*Pattern matching* -- Flink offers two options for finding sequences of events. The first one is `MATCH_RECOGNIZE`, which is a part of the SQL standard and is similar to regular expressions over rows. The second one is FlinkCEP, a library for Java. Both are based on a non-deterministic finite automaton and need to wait for the watermark to process the events in the correct order.

= Architecture and Data <arch-sec>

This section describes the architecture of the solution, which is shown in @arch, and the preparation of the input data. Both the streaming and the batch branch read the same file. Due to that, any difference in the detections can only be caused by the way of processing.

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

The whole solution runs in Docker Compose with one Kafka broker, one JobManager and two TaskManagers with four slots each. All steps are executed using `make` commands. Several components had to be implemented:

- *Replayer* -- Sends events to Kafka according to their original time, but faster, with an option to delay or shuffle a part of them. It also sends an empty message with the current time to every partition, so the watermark is not stopped by a partition without data.
- *Domain score* -- The classifier is implemented as a Java function, because Python functions can not be called inside `MATCH_RECOGNIZE`. Every build verifies that it returns the same score as the original Python model.
- *Comparison* -- Detections of all patterns are written to one topic in a common format and compared with the output of Spark.

The input consists of five malicious captures and two benign captures @ctu @mta, which were processed by Zeek @zeek. The second benign capture, CTU-Normal-7, contains 21 minutes of peer-to-peer (P2P) traffic from Linux (2,810 conn, 1,075 dns and 93 ssl events). It was evaluated separately and only for correctness. The remaining captures were merged into one record, which was used in all experiments. In total, it has 147,466 events with a length of 19.4 hours. The number of events in each capture is shown in @data.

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

Since the captures were recorded in different years, each of them was shifted to start at the same time, while the intervals between its events were preserved. Local addresses were renumbered, because the infected computer has the same address in all CTU-13 scenarios. Every event also contains the name of the capture and the identifier of the original record, which makes it possible to trace a detection back to the Zeek log.

A query for a generated domain followed by a TLS connection was not found in any of the CTU-13 scenarios, as the malware of that time communicated mainly over HTTP. To address that, 40 labelled synthetic cases were added to the benign traffic. 20 of them should be detected, while the other 20 are intentionally incorrect, for example with a connection after more than 6 minutes or with a common domain.

= Patterns and Domain Classifier <patterns-sec>

This section describes the implemented patterns, which are summarised in @vzory. In addition to the required DNS→TLS pattern, a DNS→connection variant that accepts any type of connection was implemented to verify the sequence on real malware as well.

#tab((auto, 1fr, auto), [Implemented patterns], placement: auto,
  [Pattern], [Rule], [Implementation],
  [Horizontal scan], [A client unsuccessfully contacts at least 50 targets on one port within 5 minutes. The window slides by 1 minute.], [SQL],
  [Beaconing], [At least 10 gaps between connections of the same pair within an hour, average gap over 1 s, coefficient of variation below 0.2. The window slides by 10 minutes.], [SQL],
  [DNS→TLS], [A query for a domain with a score over 0.9 and a TLS connection to the returned IP address within 5 minutes.], [SQL and CEP],
  [DNS→connection], [The same with any type of connection.], [SQL and CEP],
) <vzory>

The coefficient of variation is the standard deviation of the gaps divided by their average. This means that it is close to zero for a program that reports regularly, as opposed to a person browsing the web. The sequence pattern was implemented both in SQL and in FlinkCEP. Samples of both implementations are shown in @lst-sql and @lst-cep.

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

Suspicious domains are recognised by a classifier based on logistic regression, which uses pairs and triples of characters and the length of the domain name. It was trained on benign domains from the Tranco list @tranco and on domains created by publicly available domain generation algorithms (DGA) @dga. A quarter of the DGA families was used only for testing, to find out how the model deals with unknown malware.

= Design of the Experiments <design-sec>

This section describes how the experiments were designed and the system they were running on. The summary is shown in @exp. Except for correctness, every measurement was repeated three times. The results are reported as the mean with the standard deviation, or with the range of values in the case of performance, where the individual runs differed significantly.

#tab((auto, 1.7fr, 1.2fr, auto), [Summary of the experiments], placement: auto,
  [Experiment], [Variables], [Metrics], [`make` command],
  [Correctness], [None, the whole record], [Precision and recall against Spark], [`compare`],
  [Disorder], [Shuffled (0, 10%) and late (0, 1, 5, 10%) events, watermark delay of 10, 30 and 90 s], [Missed and duplicated detections, detection delay], [`experiment-disorder`],
  [Performance], [Input rate of 5 and 45 thousand events/s, parallelism of 1 and 4], [Throughput, latency], [`experiment-performance`],
  [State], [Window length], [State size, checkpoint duration], [`experiment-state`],
) <exp>

The experiments were done on a MacBook Air with an Apple (ARM) processor and Docker with 4 CPUs and 7.7 GB of memory, using Flink 2.2.0, Kafka 4.1.0 and Spark 4.0.1. The TaskManagers had 1,728 MB of memory in the disorder experiment and 2,200 MB in the performance and state experiments. As the load generator, Kafka and Flink share a single computer, the results are suitable for comparing the patterns with each other, but not as the performance of a production cluster.

*Disorder* was measured on the first 2 hours of the record, replayed 100 times faster, with late events delayed by 60~s. The detection delay is expressed in the time of the record.

*Performance* requires more data than the captures contain. Therefore, the traffic was multiplied by creating copies with different clients. Throughput was measured on data prepared in Kafka in advance, between the first and the last detection. Latency is the real time between sending the event after which a detection can be closed and writing the alert. The waiting for late events is not included.

= Results <results-sec>

This section presents the results of the experiments, starting with the comparison against the batch and continuing with the influence of late events, performance and size of the state. The section concludes with an evaluation of the classifier and a comparison of both implementations of the sequence pattern.

== Correctness

The detections of Flink were compared with the batch on the whole record. The comparison requires the same client, target, port and time interval. As shown in @spravnost, both SQL and FlinkCEP found exactly the same detections as Spark.

#tab((1fr, auto, auto, auto, auto, auto), [Detections of Flink and the batch reference on the whole record], align: (left, right, right, right, right, right),
  [Pattern], [Batch], [Flink], [Precision], [Recall], [Duplicates],
  [Horizontal scan, SQL], [491], [491], [100%], [100%], [0],
  [Beaconing, SQL], [120], [120], [100%], [100%], [0],
  [DNS→TLS, SQL and CEP], [20], [20], [100%], [100%], [0],
  [DNS→connection, SQL and CEP], [31], [31], [100%], [100%], [0],
) <spravnost>

All 20 correct synthetic cases were detected and none of the 20 incorrect ones was reported. It is worth noting that precision and recall express the agreement with the batch, not whether the detection is really malware.

During the first measurement, 5 of the 31 detections of DNS→connection were missing, all of them from a single partition. The most probable cause is the `table.exec.source.idle-timeout` setting, which excludes a silent partition from the watermark. After it was replaced with the empty messages sent by the replayer, the results were identical.

*Benign traffic.* No detection came from the real traffic of CTU-Normal-20. In CTU-Normal-7, Flink again found exactly the same detections as Spark, namely 65 windows of beaconing and nothing for the other patterns. These are 15 false alerts, one for each pair of computers, because the P2P client contacts its peers approximately once a minute. The regularity itself is therefore not sufficient to recognise malware, and known P2P clients would have to be excluded.

*Example of a traced detection.* The DNS→connection pattern detected real traffic of the ZLoader malware. The computer 10.201.9.102 queried the domain `snnmnkxdhflwgthqismb.com` (score 0.999) at 00:02:26.8 and connected to the returned address 188.68.221.239 on port 80 after 0.43~s. In the Zeek logs, these events correspond to the records with `uid` CPyFIv2OS7lCa3xmuc (dns) and ChR17j31kJjebNidKi (conn).

== Late and Out-of-order Events

This experiment shows how the detections are affected by events that arrive 60~s late. The results are shown in @disorder.

#figure(image("../results/disorder_recall_en.png", width: 78%), placement: auto, caption: [Recall by the share of shuffled and late events, three repetitions]) <disorder>

The results show that the deciding factor is whether the watermark delay is longer than the delay of the events. With 90~s, all detections were found. On the other hand, increasing the delay from 10~s to 30~s did not help, since it is still shorter than 60~s. Shuffling 10% of events by up to 5~s did not cause any missed detections. No detection was duplicated in any of the runs.

The patterns also differ in their sensitivity. With 10% of late events and a watermark delay of 10~s, the recall of scanning was 99%, because it only counts the targets. DNS→TLS reached 83% and DNS→connection 77%. The sequence is lost when any of its two events is late, which corresponds to the expected recall of $0.9 dot 0.9 = 81%$. Beaconing suffers the most with a recall of only 13%, because every missing connection doubles one of the gaps and the coefficient of variation exceeds the threshold.

This completeness comes at the cost of time. Without late events, a detection is reported in 13 to 17~s with a watermark delay of 10~s, 33 to 36~s with 30~s and 93 to 97~s with 90~s.

#include "performance.typ"

#include "state.typ"

== Domain Classifier

The results on the held-out test set, which also contains 20,000 benign domains, are shown in @dgatab. The classifier incorrectly marks 0.34% of benign domains.

#tab((1fr, auto, auto, auto, auto, auto), [Results of the classifier on the held-out test set], align: (left, right, right, right, right, right),
  [DGA families], [DGA domains], [Accuracy], [Precision], [Recall], [ROC AUC],
  [Known], [4,322], [95.2%], [97.9%], [74.7%], [0.990],
  [Unknown], [11,790], [80.3%], [98.8%], [47.3%], [0.904],
) <dgatab>

The threshold of 0.9 was chosen in favour of precision, because a high number of false alerts would make the system unusable for an analyst. This results in a lower recall. The model fails on families that combine real words, since these domains do not look random. On the other hand, it recognised 99.9% of domains of ZLoader, which was not used for training.

== Comparison of Flink SQL and FlinkCEP

The main differences between both implementations of the DNS→TLS pattern are summarised in @sqlcep.

#tab((1fr, 1fr, 1fr), [Comparison of the implementations of the DNS→TLS pattern], placement: auto,
  [Property], [SQL (`MATCH_RECOGNIZE`)], [FlinkCEP (Java)],
  [Lines of code], [13], [86, of which 66 without imports],
  [Skipping events], [Explicitly as `X*?`], [`followedBy`],
  [Conditions], [SQL expressions and Java functions], [Any Java code],
  [Timed-out matches (query without a connection)], [Not easily available], [Can be processed when the window expires],
  [Window aggregation (scan, beaconing)], [Natural, 9 and 13 lines], [Not suitable],
  [Deployment of a change], [Text file], [Compilation and a new image],
) <sqlcep>

For these patterns, SQL is the better option, since it finds the same detections with approximately one sixth of the code. FlinkCEP is useful when the conditions can not be written in SQL or when it is necessary to react to unfinished matches. In terms of debugging, SQL reports an error immediately after submitting the query, but when the pattern does not find anything, the reason is not visible. FlinkCEP allows adding a log to the condition, although every change requires a new build.

#include "conclusion.typ"

#heading(numbering: none)[References]
#bibliography("refs.bib", title: none, style: "ieee")
