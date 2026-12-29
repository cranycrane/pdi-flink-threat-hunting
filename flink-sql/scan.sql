-- Horizontální sken: jeden zdroj, stejný port, mnoho cílů.
SELECT window_start, window_end, orig_h, resp_p,
       COUNT(DISTINCT resp_h) AS hosts
FROM TABLE(HOP(TABLE conn_log, DESCRIPTOR(rt), INTERVAL '1' MINUTE, INTERVAL '5' MINUTE))
WHERE conn_state IN ('S0', 'REJ', 'RSTO', 'RSTOS0')
GROUP BY window_start, window_end, orig_h, resp_p
HAVING COUNT(DISTINCT resp_h) >= 50;

-- Vertikální sken: jeden zdroj, jeden cíl, mnoho portů.
SELECT window_start, window_end, orig_h, resp_h,
       COUNT(DISTINCT resp_p) AS ports
FROM TABLE(HOP(TABLE conn_log, DESCRIPTOR(rt), INTERVAL '1' MINUTE, INTERVAL '5' MINUTE))
WHERE conn_state IN ('S0', 'REJ', 'RSTO', 'RSTOS0')
GROUP BY window_start, window_end, orig_h, resp_h
HAVING COUNT(DISTINCT resp_p) >= 50;
