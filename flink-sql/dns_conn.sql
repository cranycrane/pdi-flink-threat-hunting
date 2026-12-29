-- Totéž pro libovolné spojení: starší malware používá HTTP nebo vlastní protokoly.
-- X nemá podmínku, X*? tedy přeskočí cokoli mezi dotazem a spojením.
SELECT 'dns_conn' AS `pattern`, 'sql' AS engine, m.*
FROM dns_conn_events MATCH_RECOGNIZE (
  PARTITION BY client, server_ip
  ORDER BY rt
  MEASURES D.name AS domain, D.score AS score,
           D.ts AS dns_ts, T.ts AS conn_ts
  ONE ROW PER MATCH
  AFTER MATCH SKIP PAST LAST ROW
  PATTERN (D X*? T) WITHIN INTERVAL '5' MINUTE
  DEFINE D AS D.kind = 'DNS' AND D.score > 0.9,
         T AS T.kind = 'CONN'
) AS m;
