-- ============================================================================
-- Lakehouse benchmark - ROS vs Parquet at the full demo scale
--
-- Apple-to-apple comparison on the REAL demo table: all 800M rows of
-- banking_fraud_demo.banking_events are exported to hive-partitioned Parquet,
-- and the DEMO'S OWN ANALYTICAL QUERIES are re-executed against the Parquet
-- copy. The headline matrix shows, per demo step: the ROS timing captured
-- during the demo run vs the Parquet timing measured now - same queries,
-- different storage.
--
-- A second matrix re-runs generic query shapes on both storages inside THIS
-- session as a controlled cross-check (same cache conditions for both sides).
--
-- PREREQUISITE: run the banking fraud demo script first - this script uses
-- the already-loaded banking_events table and does not modify it. The demo
-- timings are read from Vertica monitoring tables; if the database was
-- restarted since the demo run they show NOT CAPTURED.
--
-- Disk: the Parquet copy needs roughly 12-15 GB on the VM-local filesystem.
-- Everything this script creates (schema lakehouse_bench + the Parquet
-- directory) is removed at the end - comment the CLEANUP section to keep it.
--
-- Run: vsql -f Vertica_Lakehouse_Benchmark_800M_v4.sql
-- ============================================================================

\set ON_ERROR_STOP ON
\set QUIET 1
\pset pager off
\pset border 2
\pset format aligned
\pset null '(null)'
\unset QUIET

\echo
\echo '================================================================================'
\echo 'LAKEHOUSE BENCHMARK - THE DEMO QUERIES ON ROS vs PARQUET, ALL 800M ROWS'
\echo 'Headline: the demo analytics re-executed on Parquet vs their ROS demo timings.'
\echo 'Cross-check: generic shapes measured on both storages in this same session.'
\echo '================================================================================'

\echo
\echo 'PREREQUISITE CHECK - the demo event table must already be loaded'
\o /dev/null
SELECT 1/COUNT(*) AS demo_table_present
FROM v_catalog.tables
WHERE table_schema='banking_fraud_demo' AND table_name='banking_events';
\o
SELECT SUM(c)::BIGINT AS physical_events
FROM (
  SELECT COUNT(*) AS c FROM banking_fraud_demo.banking_events
  GROUP BY DATE_PART('year',event_ts)::INT,DATE_PART('month',event_ts)::INT
) x;

\echo
\echo 'FREE DISK SPACE - the Parquet export needs roughly 12-15 GB on /'
\! df -h /

\o /dev/null
DROP SCHEMA IF EXISTS lakehouse_bench CASCADE;
CREATE SCHEMA lakehouse_bench;
\o

-- ============================================================================
-- 1) EXPORT ALL 800M ROWS TO HIVE-PARTITIONED PARQUET
--    One directory per month, rows sorted by account inside each partition.
--    Expect roughly 8-10 minutes on this VM.
-- ============================================================================
\echo
\echo '1) Exporting the full event history to partitioned Parquet...'
\! rm -rf /home/dbadmin/lakehouse_parquet
\o /dev/null
EXPORT TO PARQUET(directory='/home/dbadmin/lakehouse_parquet', compression='snappy')
OVER(PARTITION BY event_year,event_month ORDER BY account_id,event_ts)
AS
SELECT event_id,account_id,event_ts,event_type,device_id,ip_address,
       beneficiary_id,amount,rule_risk,event_city,event_lat,event_lon,
       fraud_role,ring_id,
       DATE_PART('year',event_ts)::INT  AS event_year,
       DATE_PART('month',event_ts)::INT AS event_month
FROM banking_fraud_demo.banking_events;

-- The exported files keep the partition columns, so the external table reads
-- all 16 columns directly; each file holds a single month, so file-level
-- min/max statistics prune as effectively as directory pruning.
CREATE EXTERNAL TABLE lakehouse_bench.banking_events_pq(
    event_id       BIGINT,
    account_id     BIGINT,
    event_ts       TIMESTAMP,
    event_type     VARCHAR(32),
    device_id      VARCHAR(32),
    ip_address     VARCHAR(45),
    beneficiary_id VARCHAR(32),
    amount         NUMERIC(14,2),
    rule_risk      FLOAT,
    event_city     VARCHAR(24),
    event_lat      FLOAT,
    event_lon      FLOAT,
    fraud_role     VARCHAR(24),
    ring_id        VARCHAR(24),
    event_year     INT,
    event_month    INT
)
AS COPY FROM '/home/dbadmin/lakehouse_parquet/*/*/*.parquet' PARQUET;
\o

-- ----------------------------------------------------------------------------
-- OPTIONAL ICEBERG VARIANT
-- If your Vertica 26.2 build supports writing Iceberg tables, add the Iceberg
-- table over the same data here and duplicate the LH_PQ_* queries below with
-- LH_ICE_* labels. The Parquet numbers already approximate the Iceberg data
-- plane (same files, plus a metadata layer).
-- ----------------------------------------------------------------------------

\echo
\echo 'PARITY CHECK - both storages must hold identical data'
SELECT r.rows_ros,p.rows_pq,r.sum_ros,p.sum_pq,
       (CASE WHEN r.rows_ros=p.rows_pq AND r.sum_ros=p.sum_pq
             THEN 'PASS' ELSE 'CHECK' END)::CHAR(6) AS status
FROM (SELECT COUNT(*) AS rows_ros,SUM(amount) AS sum_ros
      FROM banking_fraud_demo.banking_events) r
CROSS JOIN
     (SELECT COUNT(*) AS rows_pq,SUM(amount) AS sum_pq
      FROM lakehouse_bench.banking_events_pq) p;

-- ============================================================================
-- 2) THE DEMO QUERIES AGAINST PARQUET - same SQL, storage swapped
--    Each runs twice (cold, then warm). The demo steps that operate on the
--    tiny extracted result sets (waves, TIMESERIES grid, ML training, PL/vSQL
--    scans) are storage-independent and are not repeated here.
-- ============================================================================
\echo
\echo '2) Re-executing the demo analytics against the Parquet copy...'
\o /dev/null

-- Demo step: monthly aggregation (BFD_04_LAP - served by the LAP on ROS).
SELECT /*+LABEL(LH_PQ_LAP)*/
       DATE_PART('year',event_ts)::INT,DATE_PART('month',event_ts)::INT,COUNT(*)
FROM lakehouse_bench.banking_events_pq
GROUP BY 1,2 ORDER BY 1,2;
SELECT /*+LABEL(LH_PQ_LAP)*/
       DATE_PART('year',event_ts)::INT,DATE_PART('month',event_ts)::INT,COUNT(*)
FROM lakehouse_bench.banking_events_pq
GROUP BY 1,2 ORDER BY 1,2;

-- Demo step: MATCH fraud-journey reconstruction (BFD_05_MATCH).
WITH m AS (
  SELECT account_id,event_id,event_ts,event_type,amount,
         EVENT_NAME() AS matched_event,PATTERN_ID() AS pattern_id,MATCH_ID() AS match_position
  FROM (
    SELECT * FROM lakehouse_bench.banking_events_pq
    WHERE account_id<10000000
      AND event_ts>=TIMESTAMP '2026-08-01 08:00:00'
      AND event_ts< TIMESTAMP '2026-09-01 00:00:00'
  ) x
  MATCH(
    PARTITION BY account_id ORDER BY event_ts
    DEFINE Login       AS event_type='LOGIN_SUCCESS',
           Context     AS event_type='BALANCE_CHECK',
           Profile     AS event_type='PROFILE_CHANGE',
           Beneficiary AS event_type='BENEFICIARY_ADD',
           Test        AS event_type='TEST_TRANSFER',
           Large       AS event_type='LARGE_TRANSFER',
           Complaint   AS event_type='FRAUD_COMPLAINT'
    PATTERN FraudSequence AS (Login Context Profile Beneficiary Test+ Large Complaint)
    ROWS MATCH FIRST EVENT
  )
), w AS (
  SELECT m.*,
         MIN(event_ts) OVER(PARTITION BY account_id,pattern_id) AS start_ts,
         MAX(event_ts) OVER(PARTITION BY account_id,pattern_id) AS end_ts
  FROM m
)
SELECT /*+LABEL(LH_PQ_MATCH)*/ COUNT(DISTINCT account_id),COUNT(*)
FROM w WHERE DATEDIFF('minute',start_ts,end_ts)<=45;

WITH m AS (
  SELECT account_id,event_id,event_ts,event_type,amount,
         EVENT_NAME() AS matched_event,PATTERN_ID() AS pattern_id,MATCH_ID() AS match_position
  FROM (
    SELECT * FROM lakehouse_bench.banking_events_pq
    WHERE account_id<10000000
      AND event_ts>=TIMESTAMP '2026-08-01 08:00:00'
      AND event_ts< TIMESTAMP '2026-09-01 00:00:00'
  ) x
  MATCH(
    PARTITION BY account_id ORDER BY event_ts
    DEFINE Login       AS event_type='LOGIN_SUCCESS',
           Context     AS event_type='BALANCE_CHECK',
           Profile     AS event_type='PROFILE_CHANGE',
           Beneficiary AS event_type='BENEFICIARY_ADD',
           Test        AS event_type='TEST_TRANSFER',
           Large       AS event_type='LARGE_TRANSFER',
           Complaint   AS event_type='FRAUD_COMPLAINT'
    PATTERN FraudSequence AS (Login Context Profile Beneficiary Test+ Large Complaint)
    ROWS MATCH FIRST EVENT
  )
), w AS (
  SELECT m.*,
         MIN(event_ts) OVER(PARTITION BY account_id,pattern_id) AS start_ts,
         MAX(event_ts) OVER(PARTITION BY account_id,pattern_id) AS end_ts
  FROM m
)
SELECT /*+LABEL(LH_PQ_MATCH)*/ COUNT(DISTINCT account_id),COUNT(*)
FROM w WHERE DATEDIFF('minute',start_ts,end_ts)<=45;

-- Demo step: point-in-time features + network degrees (BFD_08_FEATURES).
WITH
scans AS (
  SELECT TIMESTAMP '2026-08-05 18:05:00' AS scan_ts
  UNION ALL SELECT TIMESTAMP '2026-08-05 18:10:00'
),
case_data AS (
  SELECT * FROM lakehouse_bench.banking_events_pq
  WHERE account_id<10000000
    AND event_ts>=TIMESTAMP '2026-08-01 00:00:00'
    AND event_ts< TIMESTAMP '2026-09-01 00:00:00'
),
accounts AS (
  SELECT account_id,MAX(rule_risk)::FLOAT AS rule_risk FROM case_data GROUP BY account_id
),
asof AS (
  SELECT s.scan_ts,e.* FROM scans s JOIN case_data e ON e.event_ts<=s.scan_ts
),
a AS (
  SELECT scan_ts,account_id,
    MIN(CASE WHEN event_ts>=TIMESTAMP '2026-08-05 00:00:00' AND event_type='LOGIN_SUCCESS'   THEN event_ts END) AS login_ts,
    MIN(CASE WHEN event_ts>=TIMESTAMP '2026-08-05 00:00:00' AND event_type='PROFILE_CHANGE'  THEN event_ts END) AS profile_ts,
    MIN(CASE WHEN event_ts>=TIMESTAMP '2026-08-05 00:00:00' AND event_type='BENEFICIARY_ADD' THEN event_ts END) AS beneficiary_ts,
    MIN(CASE WHEN event_ts>=TIMESTAMP '2026-08-05 00:00:00' AND event_type='TEST_TRANSFER'   THEN event_ts END) AS test_ts,
    MIN(CASE WHEN event_ts>=TIMESTAMP '2026-08-05 00:00:00' AND event_type='LARGE_TRANSFER'  THEN event_ts END) AS large_ts,
    MIN(CASE WHEN event_ts>=TIMESTAMP '2026-08-05 00:00:00' AND event_type='FRAUD_COMPLAINT' THEN event_ts END) AS complaint_ts
  FROM asof GROUP BY scan_ts,account_id
),
edges AS (
  SELECT DISTINCT scan_ts,account_id,'D' AS kind,device_id AS edge_key FROM asof WHERE device_id IS NOT NULL
  UNION ALL
  SELECT DISTINCT scan_ts,account_id,'I',ip_address FROM asof WHERE ip_address IS NOT NULL
  UNION ALL
  SELECT DISTINCT scan_ts,account_id,'B',beneficiary_id FROM asof WHERE beneficiary_id IS NOT NULL
),
deg AS (
  SELECT scan_ts,account_id,kind,
         COUNT(*) OVER(PARTITION BY scan_ts,kind,edge_key)::FLOAT AS degree
  FROM edges
),
net AS (
  SELECT scan_ts,account_id,
    MAX(CASE WHEN kind='D' THEN degree END) AS device_degree,
    MAX(CASE WHEN kind='I' THEN degree END) AS ip_degree,
    MAX(CASE WHEN kind='B' THEN degree END) AS beneficiary_degree
  FROM deg GROUP BY scan_ts,account_id
)
SELECT /*+LABEL(LH_PQ_FEATURES)*/ COUNT(*) AS feature_rows,
       SUM(CASE WHEN COALESCE(n.device_degree,1)>=4 THEN 1 ELSE 0 END+
           CASE WHEN COALESCE(n.ip_degree,1)>=4 THEN 1 ELSE 0 END+
           CASE WHEN COALESCE(n.beneficiary_degree,1)>=2 THEN 1 ELSE 0 END) AS total_signals,
       SUM(CASE WHEN a.login_ts IS NOT NULL AND a.profile_ts>a.login_ts
                 AND a.beneficiary_ts>a.profile_ts THEN 1 ELSE 0 END) AS stage3_plus
FROM accounts ac CROSS JOIN scans s
LEFT JOIN a     ON a.scan_ts=s.scan_ts AND a.account_id=ac.account_id
LEFT JOIN net n ON n.scan_ts=s.scan_ts AND n.account_id=ac.account_id;

WITH
scans AS (
  SELECT TIMESTAMP '2026-08-05 18:05:00' AS scan_ts
  UNION ALL SELECT TIMESTAMP '2026-08-05 18:10:00'
),
case_data AS (
  SELECT * FROM lakehouse_bench.banking_events_pq
  WHERE account_id<10000000
    AND event_ts>=TIMESTAMP '2026-08-01 00:00:00'
    AND event_ts< TIMESTAMP '2026-09-01 00:00:00'
),
accounts AS (
  SELECT account_id,MAX(rule_risk)::FLOAT AS rule_risk FROM case_data GROUP BY account_id
),
asof AS (
  SELECT s.scan_ts,e.* FROM scans s JOIN case_data e ON e.event_ts<=s.scan_ts
),
a AS (
  SELECT scan_ts,account_id,
    MIN(CASE WHEN event_ts>=TIMESTAMP '2026-08-05 00:00:00' AND event_type='LOGIN_SUCCESS'   THEN event_ts END) AS login_ts,
    MIN(CASE WHEN event_ts>=TIMESTAMP '2026-08-05 00:00:00' AND event_type='PROFILE_CHANGE'  THEN event_ts END) AS profile_ts,
    MIN(CASE WHEN event_ts>=TIMESTAMP '2026-08-05 00:00:00' AND event_type='BENEFICIARY_ADD' THEN event_ts END) AS beneficiary_ts,
    MIN(CASE WHEN event_ts>=TIMESTAMP '2026-08-05 00:00:00' AND event_type='TEST_TRANSFER'   THEN event_ts END) AS test_ts,
    MIN(CASE WHEN event_ts>=TIMESTAMP '2026-08-05 00:00:00' AND event_type='LARGE_TRANSFER'  THEN event_ts END) AS large_ts,
    MIN(CASE WHEN event_ts>=TIMESTAMP '2026-08-05 00:00:00' AND event_type='FRAUD_COMPLAINT' THEN event_ts END) AS complaint_ts
  FROM asof GROUP BY scan_ts,account_id
),
edges AS (
  SELECT DISTINCT scan_ts,account_id,'D' AS kind,device_id AS edge_key FROM asof WHERE device_id IS NOT NULL
  UNION ALL
  SELECT DISTINCT scan_ts,account_id,'I',ip_address FROM asof WHERE ip_address IS NOT NULL
  UNION ALL
  SELECT DISTINCT scan_ts,account_id,'B',beneficiary_id FROM asof WHERE beneficiary_id IS NOT NULL
),
deg AS (
  SELECT scan_ts,account_id,kind,
         COUNT(*) OVER(PARTITION BY scan_ts,kind,edge_key)::FLOAT AS degree
  FROM edges
),
net AS (
  SELECT scan_ts,account_id,
    MAX(CASE WHEN kind='D' THEN degree END) AS device_degree,
    MAX(CASE WHEN kind='I' THEN degree END) AS ip_degree,
    MAX(CASE WHEN kind='B' THEN degree END) AS beneficiary_degree
  FROM deg GROUP BY scan_ts,account_id
)
SELECT /*+LABEL(LH_PQ_FEATURES)*/ COUNT(*) AS feature_rows,
       SUM(CASE WHEN COALESCE(n.device_degree,1)>=4 THEN 1 ELSE 0 END+
           CASE WHEN COALESCE(n.ip_degree,1)>=4 THEN 1 ELSE 0 END+
           CASE WHEN COALESCE(n.beneficiary_degree,1)>=2 THEN 1 ELSE 0 END) AS total_signals,
       SUM(CASE WHEN a.login_ts IS NOT NULL AND a.profile_ts>a.login_ts
                 AND a.beneficiary_ts>a.profile_ts THEN 1 ELSE 0 END) AS stage3_plus
FROM accounts ac CROSS JOIN scans s
LEFT JOIN a     ON a.scan_ts=s.scan_ts AND a.account_id=ac.account_id
LEFT JOIN net n ON n.scan_ts=s.scan_ts AND n.account_id=ac.account_id;

-- Demo step: geospatial impossible travel (BFD_10_GEO).
WITH placed AS (
  SELECT account_id,event_ts,event_city,event_lat,event_lon,
         LAG(event_ts)   OVER(PARTITION BY account_id ORDER BY event_ts) AS prev_ts,
         LAG(event_city) OVER(PARTITION BY account_id ORDER BY event_ts) AS prev_city,
         LAG(event_lat)  OVER(PARTITION BY account_id ORDER BY event_ts) AS prev_lat,
         LAG(event_lon)  OVER(PARTITION BY account_id ORDER BY event_ts) AS prev_lon
  FROM lakehouse_bench.banking_events_pq
  WHERE account_id BETWEEN 7000000 AND 7299999
    AND event_ts>=TIMESTAMP '2026-08-01 00:00:00'
    AND event_ts< TIMESTAMP '2026-09-01 00:00:00'
    AND event_lat IS NOT NULL
), moved AS (
  SELECT ST_Distance(
           ST_GeographyFromText('POINT('||TO_CHAR(prev_lon,'FM9990.0000')||' '||TO_CHAR(prev_lat,'FM990.0000')||')'),
           ST_GeographyFromText('POINT('||TO_CHAR(event_lon,'FM9990.0000')||' '||TO_CHAR(event_lat,'FM990.0000')||')')
         )/1000.0 AS distance_km,
         DATEDIFF('minute',prev_ts,event_ts) AS travel_min
  FROM placed
  WHERE prev_city IS NOT NULL AND prev_city<>event_city
)
SELECT /*+LABEL(LH_PQ_GEO)*/ COUNT(*) AS movements,
       SUM(CASE WHEN distance_km/(travel_min/60.0)>=900 THEN 1 ELSE 0 END) AS impossible
FROM moved;

WITH placed AS (
  SELECT account_id,event_ts,event_city,event_lat,event_lon,
         LAG(event_ts)   OVER(PARTITION BY account_id ORDER BY event_ts) AS prev_ts,
         LAG(event_city) OVER(PARTITION BY account_id ORDER BY event_ts) AS prev_city,
         LAG(event_lat)  OVER(PARTITION BY account_id ORDER BY event_ts) AS prev_lat,
         LAG(event_lon)  OVER(PARTITION BY account_id ORDER BY event_ts) AS prev_lon
  FROM lakehouse_bench.banking_events_pq
  WHERE account_id BETWEEN 7000000 AND 7299999
    AND event_ts>=TIMESTAMP '2026-08-01 00:00:00'
    AND event_ts< TIMESTAMP '2026-09-01 00:00:00'
    AND event_lat IS NOT NULL
), moved AS (
  SELECT ST_Distance(
           ST_GeographyFromText('POINT('||TO_CHAR(prev_lon,'FM9990.0000')||' '||TO_CHAR(prev_lat,'FM990.0000')||')'),
           ST_GeographyFromText('POINT('||TO_CHAR(event_lon,'FM9990.0000')||' '||TO_CHAR(event_lat,'FM990.0000')||')')
         )/1000.0 AS distance_km,
         DATEDIFF('minute',prev_ts,event_ts) AS travel_min
  FROM placed
  WHERE prev_city IS NOT NULL AND prev_city<>event_city
)
SELECT /*+LABEL(LH_PQ_GEO)*/ COUNT(*) AS movements,
       SUM(CASE WHEN distance_km/(travel_min/60.0)>=900 THEN 1 ELSE 0 END) AS impossible
FROM moved;
\o

-- ============================================================================
-- 3) CONTROLLED CROSS-CHECK - generic shapes on both storages, this session
-- ============================================================================
\echo '3) Running the same-session cross-check on both storages...'
\o /dev/null

SELECT /*+LABEL(LH_ROS_Q1)*/ DATE_PART('year',event_ts)::INT,DATE_PART('month',event_ts)::INT,COUNT(*)
FROM banking_fraud_demo.banking_events
GROUP BY 1,2 ORDER BY 1,2;
SELECT /*+LABEL(LH_ROS_Q1)*/ DATE_PART('year',event_ts)::INT,DATE_PART('month',event_ts)::INT,COUNT(*)
FROM banking_fraud_demo.banking_events
GROUP BY 1,2 ORDER BY 1,2;

SELECT /*+LABEL(LH_PQ_Q1)*/ event_year,event_month,COUNT(*)
FROM lakehouse_bench.banking_events_pq
GROUP BY 1,2 ORDER BY 1,2;
SELECT /*+LABEL(LH_PQ_Q1)*/ event_year,event_month,COUNT(*)
FROM lakehouse_bench.banking_events_pq
GROUP BY 1,2 ORDER BY 1,2;

SELECT /*+LABEL(LH_ROS_Q2)*/ DATE_PART('year',event_ts)::INT,DATE_PART('month',event_ts)::INT,
       COUNT(*),SUM(amount),AVG(amount)
FROM banking_fraud_demo.banking_events
GROUP BY 1,2 ORDER BY 1,2;
SELECT /*+LABEL(LH_ROS_Q2)*/ DATE_PART('year',event_ts)::INT,DATE_PART('month',event_ts)::INT,
       COUNT(*),SUM(amount),AVG(amount)
FROM banking_fraud_demo.banking_events
GROUP BY 1,2 ORDER BY 1,2;

SELECT /*+LABEL(LH_PQ_Q2)*/ event_year,event_month,COUNT(*),SUM(amount),AVG(amount)
FROM lakehouse_bench.banking_events_pq
GROUP BY 1,2 ORDER BY 1,2;
SELECT /*+LABEL(LH_PQ_Q2)*/ event_year,event_month,COUNT(*),SUM(amount),AVG(amount)
FROM lakehouse_bench.banking_events_pq
GROUP BY 1,2 ORDER BY 1,2;

SELECT /*+LABEL(LH_ROS_Q3)*/ COUNT(*),MIN(event_ts),MAX(event_ts),MAX(amount)
FROM banking_fraud_demo.banking_events
WHERE account_id=7000001
  AND event_ts>=TIMESTAMP '2026-08-01 00:00:00'
  AND event_ts< TIMESTAMP '2026-09-01 00:00:00';
SELECT /*+LABEL(LH_ROS_Q3)*/ COUNT(*),MIN(event_ts),MAX(event_ts),MAX(amount)
FROM banking_fraud_demo.banking_events
WHERE account_id=7000001
  AND event_ts>=TIMESTAMP '2026-08-01 00:00:00'
  AND event_ts< TIMESTAMP '2026-09-01 00:00:00';

SELECT /*+LABEL(LH_PQ_Q3)*/ COUNT(*),MIN(event_ts),MAX(event_ts),MAX(amount)
FROM lakehouse_bench.banking_events_pq
WHERE account_id=7000001
  AND event_year=2026 AND event_month=8;
SELECT /*+LABEL(LH_PQ_Q3)*/ COUNT(*),MIN(event_ts),MAX(event_ts),MAX(amount)
FROM lakehouse_bench.banking_events_pq
WHERE account_id=7000001
  AND event_year=2026 AND event_month=8;

SELECT /*+LABEL(LH_ROS_Q4)*/ COUNT(*),SUM(amount),AVG(amount)
FROM banking_fraud_demo.banking_events
WHERE event_ts>=TIMESTAMP '2026-08-01 00:00:00'
  AND event_ts< TIMESTAMP '2026-09-01 00:00:00';
SELECT /*+LABEL(LH_ROS_Q4)*/ COUNT(*),SUM(amount),AVG(amount)
FROM banking_fraud_demo.banking_events
WHERE event_ts>=TIMESTAMP '2026-08-01 00:00:00'
  AND event_ts< TIMESTAMP '2026-09-01 00:00:00';

SELECT /*+LABEL(LH_PQ_Q4)*/ COUNT(*),SUM(amount),AVG(amount)
FROM lakehouse_bench.banking_events_pq
WHERE event_year=2026 AND event_month=8;
SELECT /*+LABEL(LH_PQ_Q4)*/ COUNT(*),SUM(amount),AVG(amount)
FROM lakehouse_bench.banking_events_pq
WHERE event_year=2026 AND event_month=8;
\o

-- ============================================================================
-- 4) RESULTS
-- ============================================================================
\echo
\echo '================================================================================'
\echo 'HEADLINE - THE DEMO QUERIES: ROS TIMING FROM THE DEMO RUN vs PARQUET NOW'
\echo 'Same SQL, same 800M rows, different storage. ros_demo_ms is read from the'
\echo 'monitoring tables for the latest demo session; pq timings are from this run.'
\echo '================================================================================'
\unset ON_ERROR_STOP
WITH demo_session AS (
  SELECT session_id
  FROM v_monitor.query_requests
  WHERE request_label='BFD_04_LAP' AND is_executing=FALSE
  ORDER BY start_timestamp DESC LIMIT 1
), demo AS (
  SELECT request_label,MAX(request_duration_ms) AS ms
  FROM v_monitor.query_requests
  WHERE is_executing=FALSE
    AND session_id=(SELECT session_id FROM demo_session)
    AND request_label IN ('BFD_04_LAP','BFD_05_MATCH','BFD_08_FEATURES','BFD_10_GEO')
  GROUP BY request_label
), pq AS (
  SELECT request_label,request_duration_ms,
         ROW_NUMBER() OVER(PARTITION BY request_label ORDER BY start_timestamp) AS rn
  FROM v_monitor.query_requests
  WHERE session_id=CURRENT_SESSION() AND is_executing=FALSE
    AND request_label IN ('LH_PQ_LAP','LH_PQ_MATCH','LH_PQ_FEATURES','LH_PQ_GEO')
), q AS (
  SELECT 1 AS ord,'Monthly aggregation over 800M (LAP)' AS demo_step,
         'BFD_04_LAP' AS ros_label,'LH_PQ_LAP' AS pq_label
  UNION ALL SELECT 2,'MATCH - fraud journeys (August)','BFD_05_MATCH','LH_PQ_MATCH'
  UNION ALL SELECT 3,'Point-in-time features + network','BFD_08_FEATURES','LH_PQ_FEATURES'
  UNION ALL SELECT 4,'Geospatial impossible travel','BFD_10_GEO','LH_PQ_GEO'
)
SELECT q.demo_step::CHAR(36) AS demo_step,
       MAX(d.ms) AS ros_demo_ms,
       MAX(CASE WHEN p.rn=1 THEN p.request_duration_ms END) AS pq_cold_ms,
       MAX(CASE WHEN p.rn=2 THEN p.request_duration_ms END) AS pq_warm_ms,
       COALESCE(TO_CHAR(ROUND(
          MAX(CASE WHEN p.rn=2 THEN p.request_duration_ms END)/
          NULLIF(MAX(d.ms),0)::FLOAT,1),'FM999,990.0')||'x','-')::CHAR(10) AS pq_vs_ros
FROM q
LEFT JOIN demo d ON d.request_label=q.ros_label
LEFT JOIN pq p   ON p.request_label=q.pq_label
GROUP BY q.ord,q.demo_step
ORDER BY q.ord;
\set ON_ERROR_STOP ON
\echo 'Storage-independent demo steps (waves, TIMESERIES grid, ML training, PL/vSQL'
\echo 'scans) operate on the tiny extracted result sets and are identical on both.'

\echo
\echo '================================================================================'
\echo 'CROSS-CHECK - GENERIC SHAPES, BOTH STORAGES MEASURED IN THIS SESSION'
\echo '================================================================================'
WITH runs AS (
  SELECT request_label,request_duration_ms,
         ROW_NUMBER() OVER(PARTITION BY request_label ORDER BY start_timestamp) AS rn
  FROM v_monitor.query_requests
  WHERE session_id=CURRENT_SESSION() AND is_executing=FALSE
    AND (request_label LIKE 'LH_ROS_Q%' OR request_label LIKE 'LH_PQ_Q%')
), q AS (
  SELECT 1 AS ord,'Q1' AS q,'Monthly COUNT (LAP-eligible)' AS description
  UNION ALL SELECT 2,'Q2','Monthly COUNT+SUM+AVG (base scan)'
  UNION ALL SELECT 3,'Q3','Jordan Blake account slice'
  UNION ALL SELECT 4,'Q4','August-only aggregation'
)
SELECT q.q AS query,
       q.description::CHAR(34) AS description,
       MAX(CASE WHEN r.request_label='LH_ROS_'||q.q AND rn=1 THEN r.request_duration_ms END) AS ros_cold,
       MAX(CASE WHEN r.request_label='LH_ROS_'||q.q AND rn=2 THEN r.request_duration_ms END) AS ros_warm,
       MAX(CASE WHEN r.request_label='LH_PQ_'||q.q  AND rn=1 THEN r.request_duration_ms END) AS pq_cold,
       MAX(CASE WHEN r.request_label='LH_PQ_'||q.q  AND rn=2 THEN r.request_duration_ms END) AS pq_warm,
       (TO_CHAR(ROUND(
          MAX(CASE WHEN r.request_label='LH_PQ_'||q.q  AND rn=2 THEN r.request_duration_ms END)/
          NULLIF(MAX(CASE WHEN r.request_label='LH_ROS_'||q.q AND rn=2 THEN r.request_duration_ms END),0)::FLOAT
        ,1),'FM999,990.0')||'x')::CHAR(10) AS warm_ratio
FROM q LEFT JOIN runs r ON r.request_label IN ('LH_ROS_'||q.q,'LH_PQ_'||q.q)
GROUP BY q.ord,q.q,q.description
ORDER BY q.ord;

\echo
\echo 'PROJECTION PROOF - what served the warm ROS Q1'
WITH q AS (
  SELECT transaction_id,statement_id
  FROM v_monitor.query_requests
  WHERE session_id=CURRENT_SESSION() AND request_label='LH_ROS_Q1' AND is_executing=FALSE
  ORDER BY start_timestamp DESC LIMIT 1
)
SELECT COALESCE(MIN(projection_name),'NOT CAPTURED')::CHAR(40) AS selected_projection
FROM v_monitor.projection_usage JOIN q USING(transaction_id,statement_id)
WHERE anchor_table_schema='banking_fraud_demo' AND anchor_table_name='banking_events';

\echo
\echo 'BUILD AND STORAGE COMPARISON - one-time cost and footprint of each storage'
\echo 'ROS build time is taken from the demo run (label BFD_02_BACKGROUND); if the'
\echo 'database was restarted since, it shows NOT CAPTURED.'
\unset ON_ERROR_STOP
SELECT storage,build_method,build_time,size_mb
FROM (
  SELECT 1 AS ord,
         'ROS (native)'::CHAR(14) AS storage,
         'Direct load, sorted, LAP maintained'::CHAR(36) AS build_method,
         COALESCE(TO_CHAR((
             SELECT SUM(request_duration_ms)
             FROM v_monitor.query_requests
             WHERE request_label='BFD_02_BACKGROUND' AND is_executing=FALSE
               AND session_id=(SELECT session_id FROM v_monitor.query_requests
                               WHERE request_label='BFD_02_BACKGROUND' AND is_executing=FALSE
                               ORDER BY start_timestamp DESC LIMIT 1)
           )/1000.0,'FM999,990.0')||' s','NOT CAPTURED')::CHAR(13) AS build_time,
         (SELECT TO_CHAR(ROUND(SUM(used_bytes)/1048576.0),'FM999,999')
          FROM v_monitor.projection_storage
          WHERE anchor_table_schema='banking_fraud_demo'
            AND anchor_table_name='banking_events')::CHAR(10) AS size_mb
  UNION ALL
  SELECT 2,
         'PARQUET (lake)'::CHAR(14),
         'EXPORT TO PARQUET, month partitions'::CHAR(36),
         COALESCE(TO_CHAR((
             SELECT MAX(request_duration_ms)
             FROM v_monitor.query_requests
             WHERE session_id=CURRENT_SESSION() AND is_executing=FALSE
               AND request LIKE 'EXPORT TO PARQUET%'
           )/1000.0,'FM999,990.0')||' s','NOT CAPTURED')::CHAR(13),
         'du below'::CHAR(10)
) t
ORDER BY ord;
\set ON_ERROR_STOP ON
\echo 'Parquet size on disk (cross-check):'
\! du -sm /home/dbadmin/lakehouse_parquet

-- ============================================================================
-- 5) CLEANUP - remove everything this benchmark created
--    (comment this section out to keep the Parquet copy for further testing)
-- ============================================================================
\echo
\echo 'Cleaning up: dropping the external table and removing the Parquet files...'
\o /dev/null
DROP SCHEMA lakehouse_bench CASCADE;
\o
\! rm -rf /home/dbadmin/lakehouse_parquet
\echo 'Cleanup complete. The demo schema and its 800M-row table were not touched.'
\echo
\echo '================================================================================'
\echo 'HOW TO READ THE RESULTS'
\echo 'The headline matrix answers the audience question directly: the same demo'
\echo 'analytics, on the same 800M rows, in open Parquet vs native ROS. The cross-'
\echo 'check matrix repeats generic shapes with both storages measured in this'
\echo 'session, so cache conditions cannot be blamed for the gap. One engine reads'
\echo 'both storages; native ROS + LAP is where the milliseconds live.'
\echo '================================================================================'
