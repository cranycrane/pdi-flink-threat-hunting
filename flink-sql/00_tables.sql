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

-- Plní ji skórovací úloha DGA: Python UDF nelze volat uvnitř MATCH_RECOGNIZE.
CREATE TABLE dns_scored (
  ts DOUBLE,
  orig_h STRING,
  query STRING,
  answers ARRAY<STRING>,
  score DOUBLE,
  rt AS TO_TIMESTAMP_LTZ(CAST(ts * 1000 AS BIGINT), 3),
  WATERMARK FOR rt AS rt - INTERVAL '10' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'dns-scored',
  'properties.bootstrap.servers' = 'kafka:9092',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);
