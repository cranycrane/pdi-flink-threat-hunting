= Conclusion <conclusion>

The goal of this project was to find out how well stream processing engines express and scale stateful threat-hunting patterns, and how their results compare to batch analysis. Beaconing, scanning and a DNS query followed by a connection were implemented in Apache Flink and compared with an independent batch job in Apache Spark.

In conclusion, stream processing is able to replace the batch for these patterns. When no events are late, the detections are identical, and they are available within seconds instead of the next day. The three parts of the research question can be answered as follows:

- *Expressiveness* -- All patterns can be written in Flink SQL, the longest of them in 13 lines. FlinkCEP finds the same sequences with approximately six times more code, and is worth using only when it is necessary to react to unfinished matches or when the conditions can not be written in SQL.
- *Agreement with the batch* -- It depends on the watermark. Events later than the watermark delay are lost, which affects beaconing the most: with 10% of late events, its recall dropped to 13%.
- *Scaling* -- A single laptop handles 5 thousand events per second with every pattern. At 45 thousand, beaconing no longer keeps up. Higher parallelism helps only while there are free processors.

*Recommended configuration.* Based on the results, Flink SQL with parallelism of 4 is recommended, with a watermark delay longer than the largest expected delay of the logs. For a single sensor, 10 s is sufficient. For several delayed sensors, 90 s is the better choice, because detections that arrive a minute later are more useful than detections that never arrive.

*Limitations.* The results are influenced by the following factors:

- *Data* -- Only one benign capture was used, so the number of false alerts in a real network can not be estimated. The DNS→TLS pattern was verified only on synthetic cases. The malware-traffic-analysis.net archive was not searched systematically, so a real capture containing this sequence may exist there.
- *Environment* -- All components were running on a single computer, and the traffic for the performance and state experiments was created by copying.
- *Classifier* -- It recognises only 47% of domains from unknown families and fails on those composed of real words.

This work could be continued by storing the state in RocksDB, which would allow it to exceed the available memory, and by limiting how long the state of inactive pairs is kept. Late events could be processed separately instead of being dropped. It would also be beneficial to add more benign captures and recent malware communicating over TLS, and to repeat the measurements on a cluster of several computers.
