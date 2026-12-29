-- DNS dotaz na podezřelou doménu a do 5 minut TLS spojení na vrácenou IP.
CREATE TEMPORARY VIEW net_events AS
SELECT rt, 'DNS' AS kind, orig_h AS client, a.ip AS server_ip, query AS name, score
FROM dns_scored CROSS JOIN UNNEST(answers) AS a(ip)
UNION ALL
SELECT rt, 'TLS', orig_h, resp_h, server_name, CAST(NULL AS DOUBLE)
FROM ssl_log;

-- X nemá podmínku, X*? tedy přeskočí cokoli mezi dotazem a spojením.
SELECT * FROM net_events MATCH_RECOGNIZE (
  PARTITION BY client, server_ip
  ORDER BY rt
  MEASURES D.name AS domain, D.score AS score,
           D.rt AS dns_time, T.rt AS tls_time, T.name AS sni
  ONE ROW PER MATCH
  AFTER MATCH SKIP PAST LAST ROW
  PATTERN (D X*? T) WITHIN INTERVAL '5' MINUTE
  DEFINE D AS D.kind = 'DNS' AND D.score > 0.9,
         T AS T.kind = 'TLS'
) AS m;
