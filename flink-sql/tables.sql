-- Vstupní tabulky nad Kafkou. Schéma zpráv popisuje README.
SET 'table.local-time-zone' = 'UTC';
-- Záměrně bez table.exec.source.idle-timeout. Při velké zátěži může označit za nečinnou
-- i partition, která data má, a její události se zahodí jako pozdní. Watermark
-- místo toho posouvají heartbeaty z replayeru.

CREATE TABLE conn_raw (
  ts DOUBLE,
  capture STRING,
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

CREATE TABLE ssl_raw (
  ts DOUBLE,
  capture STRING,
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

CREATE TABLE dns_raw (
  ts DOUBLE,
  capture STRING,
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

-- Skutečné události bez heartbeatů
CREATE TEMPORARY VIEW conn_log AS SELECT * FROM conn_raw WHERE capture <> 'heartbeat';
CREATE TEMPORARY VIEW ssl_log AS SELECT * FROM ssl_raw WHERE capture <> 'heartbeat';
CREATE TEMPORARY VIEW dns_log AS SELECT * FROM dns_raw WHERE capture <> 'heartbeat';

-- Nálezy všech vzorů, z SQL i z FlinkCEP. Význam sloupců podle vzoru popisuje README.
CREATE TABLE alerts (
  `pattern` STRING,
  engine STRING,
  client STRING,
  target STRING,
  port INT,
  domain STRING,
  score DOUBLE,
  start_ts DOUBLE,
  end_ts DOUBLE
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
