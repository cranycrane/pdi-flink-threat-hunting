-- Vertikální sken: jeden zdroj, jeden cíl, mnoho portů.
SELECT 'scan_vertical' AS `pattern`, 'sql' AS engine, orig_h AS client,
       resp_h AS target, CAST(NULL AS INT) AS port, CAST(NULL AS STRING) AS domain,
       CAST(COUNT(DISTINCT resp_p) AS DOUBLE) AS score,
       CAST(TIMESTAMPDIFF(SECOND, TIMESTAMP '1970-01-01 00:00:00', window_start) AS DOUBLE) AS start_ts,
       CAST(TIMESTAMPDIFF(SECOND, TIMESTAMP '1970-01-01 00:00:00', window_end) AS DOUBLE) AS end_ts
FROM TABLE(HOP(TABLE conn_log, DESCRIPTOR(rt), INTERVAL '1' MINUTE, INTERVAL '5' MINUTE))
WHERE conn_state IN ('S0', 'REJ', 'RSTO', 'RSTOS0')
GROUP BY window_start, window_end, orig_h, resp_h
HAVING COUNT(DISTINCT resp_p) >= 50;
