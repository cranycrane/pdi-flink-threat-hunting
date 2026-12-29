-- DNS dotaz na podezřelou doménu a do 5 minut TLS spojení na vrácenou IP.
-- X nemá podmínku, X*? tedy přeskočí cokoli mezi dotazem a spojením.
SELECT 'dns_tls' AS `pattern`, 'sql' AS engine, m.*
FROM dns_tls_events MATCH_RECOGNIZE (
  PARTITION BY client, server_ip
  ORDER BY rt
  MEASURES D.name AS domain, D.score AS score,
           D.ts AS dns_ts, T.ts AS conn_ts
  ONE ROW PER MATCH
  AFTER MATCH SKIP PAST LAST ROW
  PATTERN (D X*? T) WITHIN INTERVAL '5' MINUTE
  DEFINE D AS D.kind = 'DNS' AND D.score > 0.9,
         T AS T.kind = 'TLS'
) AS m;
