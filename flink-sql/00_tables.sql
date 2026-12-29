-- Vstupní tabulky nad Kafkou. Schéma zpráv popisuje README.
SET 'table.local-time-zone' = 'UTC';
SET 'table.exec.source.idle-timeout' = '10 s';

CREATE TABLE conn_log (
  ts DOUBLE,
  orig_h STRING,
  resp_h STRING,
  resp_p INT,
  conn_state STRING,
  rt AS TO_TIMESTAMP_LTZ(CAST(ts * 1000 AS BIGINT), 3),
  WATERMARK FOR rt AS rt - INTERVAL '10' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'conn',
  'properties.bootstrap.servers' = 'kafka:9092',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

CREATE TABLE ssl_log (
  ts DOUBLE,
  orig_h STRING,
  resp_h STRING,
  server_name STRING,
  rt AS TO_TIMESTAMP_LTZ(CAST(ts * 1000 AS BIGINT), 3),
  WATERMARK FOR rt AS rt - INTERVAL '10' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'ssl',
  'properties.bootstrap.servers' = 'kafka:9092',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

CREATE TABLE dns_log (
  ts DOUBLE,
  orig_h STRING,
  query STRING,
  answers ARRAY<STRING>,
  rt AS TO_TIMESTAMP_LTZ(CAST(ts * 1000 AS BIGINT), 3),
  WATERMARK FOR rt AS rt - INTERVAL '10' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'dns',
  'properties.bootstrap.servers' = 'kafka:9092',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

-- Nálezy vzorů DNS -> spojení, z SQL i z FlinkCEP
CREATE TABLE alerts (
  `pattern` STRING,
  engine STRING,
  client STRING,
  server_ip STRING,
  domain STRING,
  score DOUBLE,
  dns_ts DOUBLE,
  conn_ts DOUBLE
) WITH (
  'connector' = 'kafka',
  'topic' = 'alerts',
  'properties.bootstrap.servers' = 'kafka:9092',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

-- Klasifikátor DGA, viz flink-java/cz/pdi/DgaScore.java
CREATE TEMPORARY FUNCTION dga_score AS 'cz.pdi.DgaScore';

-- Každá adresa z odpovědi DNS je samostatná událost, párují se podle ní.
CREATE TEMPORARY VIEW dns_answers AS
SELECT rt, ts, 'DNS' AS kind, orig_h AS client, a.ip AS server_ip,
       query AS name, dga_score(query) AS score
FROM dns_log CROSS JOIN UNNEST(answers) AS a(ip);

CREATE TEMPORARY VIEW dns_tls_events AS
SELECT * FROM dns_answers
UNION ALL
SELECT rt, ts, 'TLS', orig_h, resp_h, server_name, CAST(NULL AS DOUBLE)
FROM ssl_log;

CREATE TEMPORARY VIEW dns_conn_events AS
SELECT * FROM dns_answers
UNION ALL
SELECT rt, ts, 'CONN', orig_h, resp_h, CAST(NULL AS STRING), CAST(NULL AS DOUBLE)
FROM conn_log;
