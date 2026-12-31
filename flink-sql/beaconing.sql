-- Regularity of the gaps between connections, measured by the coefficient of variation (column score).
WITH conn_gaps AS (
  SELECT orig_h, resp_h, resp_p, rt,
         ts - LAG(ts) OVER (PARTITION BY orig_h, resp_h, resp_p ORDER BY rt) AS gap
  FROM conn_log
)
SELECT 'beaconing' AS `pattern`, 'sql' AS engine, orig_h AS client,
       resp_h AS target, resp_p AS port, CAST(NULL AS STRING) AS domain,
       STDDEV_POP(gap) / AVG(gap) AS score,
       CAST(TIMESTAMPDIFF(SECOND, TIMESTAMP '1970-01-01 00:00:00', window_start) AS DOUBLE) AS start_ts,
       CAST(TIMESTAMPDIFF(SECOND, TIMESTAMP '1970-01-01 00:00:00', window_end) AS DOUBLE) AS end_ts
FROM TABLE(HOP(TABLE conn_gaps, DESCRIPTOR(rt), INTERVAL '10' MINUTE, INTERVAL '1' HOUR))
GROUP BY window_start, window_end, orig_h, resp_h, resp_p
HAVING COUNT(gap) >= 10 AND AVG(gap) > 1 AND STDDEV_POP(gap) / AVG(gap) < 0.2;
