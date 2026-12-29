-- Pravidelnost mezer mezi spojeními, měřená variačním koeficientem.
WITH gaps AS (
  SELECT orig_h, resp_h, resp_p, rt,
         ts - LAG(ts) OVER (PARTITION BY orig_h, resp_h, resp_p ORDER BY rt) AS gap
  FROM conn_log
)
SELECT window_start, window_end, orig_h, resp_h, resp_p,
       COUNT(gap) AS n, AVG(gap) AS mean_gap,
       STDDEV_POP(gap) / AVG(gap) AS cv
FROM TABLE(HOP(TABLE gaps, DESCRIPTOR(rt), INTERVAL '10' MINUTE, INTERVAL '1' HOUR))
GROUP BY window_start, window_end, orig_h, resp_h, resp_p
HAVING COUNT(gap) >= 10 AND AVG(gap) > 1 AND STDDEV_POP(gap) / AVG(gap) < 0.2;
