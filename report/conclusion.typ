= Conclusion <conclusion>

This project focused on finding out how well stream processing engines express and scale stateful threat-hunting patterns, and how their results compare to batch analysis. Beaconing, scanning and a DNS query followed by a connection were implemented in Apache Flink and compared with an independent batch job in Apache Spark.

All patterns can be expressed in Flink SQL in at most 13 lines, while FlinkCEP requires approximately six times more code for the same sequence. When no events are late, the detections are identical to the batch and are available within seconds. Events that arrive later than the watermark allows are lost, which reduced the recall of beaconing to 13% with 10% of late events. In terms of scaling, all patterns handled 5 thousand events per second on a single laptop, but at 45 thousand, beaconing did not keep up. Higher parallelism helps only while there are free processors.

Based on these results, the recommended configuration is Flink SQL with parallelism of 4 and a watermark delay longer than the largest expected delay of the logs. For a single sensor, 10~s is sufficient. For several delayed sensors, 90~s is the better choice, because a later detection is more useful than a missing one.

The solution has several known limitations. Only one benign capture was used, so it is not possible to estimate the number of false alerts in a real network. The DNS→TLS pattern was verified only on synthetic cases, and since the malware-traffic-analysis.net archive was not searched systematically, a real capture with this sequence may exist there. All components were running on a single computer with traffic multiplied by copying. The classifier recognises only 47% of domains from unknown families.

This work could be continued by storing the state in RocksDB, which would allow it to exceed the available memory, and by removing the state of inactive pairs. Late events could be processed separately instead of being dropped. It would also be beneficial to add more benign captures and recent malware, and to repeat the measurements on a cluster of several computers.

In conclusion, stream processing is able to replace batch analysis for the implemented patterns, provided that it waits long enough for late events.
