-- Totéž pro libovolné spojení: starší malware používá HTTP nebo vlastní protokoly.
SELECT 'dns_conn' AS `pattern`, 'sql' AS engine, client, server_ip AS target,
       CAST(NULL AS INT) AS port, domain, score, start_ts, end_ts
FROM dns_conn_events MATCH_RECOGNIZE (
  PARTITION BY client, server_ip
  ORDER BY rt
  MEASURES D.name AS domain, D.score AS score,
           D.ts AS start_ts, T.ts AS end_ts
  ONE ROW PER MATCH
  AFTER MATCH SKIP PAST LAST ROW
  PATTERN (D X*? T) WITHIN INTERVAL '5' MINUTE
  DEFINE D AS D.kind = 'DNS' AND D.score > 0.9,
         T AS T.kind = 'CONN'
) AS m;
