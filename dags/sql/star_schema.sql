-- Processed table -> star schema for Power BI.
-- Grain of fact_requests: ONE ROW PER HTTP REQUEST.
-- Every dimension is DISTINCT on exactly the columns used to join back, so each
-- request matches one dimension row and the fact table can never fan out.

CREATE OR REPLACE TABLE `{{ params.project }}.{{ params.dataset }}.dim_user` AS
SELECT
  ROW_NUMBER() OVER (ORDER BY c_ip) AS user_key,
  c_ip,
  LOGICAL_OR(is_crawler)    AS is_crawler,
  ANY_VALUE(os)             AS os,
  ANY_VALUE(browser)        AS browser,
  ANY_VALUE(postal_code)    AS postal_code,
  ANY_VALUE(geo_city)       AS geo_city,
  ANY_VALUE(geo_state)      AS geo_state,
  ANY_VALUE(geo_country)    AS geo_country
FROM `{{ params.project }}.{{ params.dataset }}.processed`
GROUP BY c_ip;

CREATE OR REPLACE TABLE `{{ params.project }}.{{ params.dataset }}.dim_time` AS
SELECT
  ROW_NUMBER() OVER (ORDER BY date, hour) AS time_key,
  date, hour,
  EXTRACT(DAY FROM date)        AS day,
  EXTRACT(ISOWEEK FROM date)    AS week_of_year,
  FORMAT_DATE('%B', date)       AS month_name,
  EXTRACT(QUARTER FROM date)    AS quarter,
  EXTRACT(YEAR FROM date)       AS year
FROM (
  SELECT DISTINCT date, EXTRACT(HOUR FROM time) AS hour
  FROM `{{ params.project }}.{{ params.dataset }}.processed`
);

CREATE OR REPLACE TABLE `{{ params.project }}.{{ params.dataset }}.dim_request` AS
SELECT
  ROW_NUMBER() OVER (ORDER BY s_ip, sc_status, extension) AS request_key,
  s_ip, sc_status, extension
FROM (
  SELECT DISTINCT s_ip, sc_status, extension
  FROM `{{ params.project }}.{{ params.dataset }}.processed`
);

CREATE OR REPLACE TABLE `{{ params.project }}.{{ params.dataset }}.fact_requests` AS
SELECT
  u.user_key,
  t.time_key,
  r.request_key,
  p.cs_method,
  p.time_taken,
  p.total_bytes
FROM `{{ params.project }}.{{ params.dataset }}.processed` AS p
JOIN `{{ params.project }}.{{ params.dataset }}.dim_user`    AS u USING (c_ip)
JOIN `{{ params.project }}.{{ params.dataset }}.dim_time`    AS t
  ON t.date = p.date AND t.hour = EXTRACT(HOUR FROM p.time)
JOIN `{{ params.project }}.{{ params.dataset }}.dim_request` AS r
  ON r.s_ip = p.s_ip
 AND r.sc_status IS NOT DISTINCT FROM p.sc_status
 AND r.extension = p.extension;

-- Data-quality gate: the fact table must have exactly as many rows as the source.
SELECT IF(
  (SELECT COUNT(*) FROM `{{ params.project }}.{{ params.dataset }}.fact_requests`) =
  (SELECT COUNT(*) FROM `{{ params.project }}.{{ params.dataset }}.processed`),
  'ok',
  ERROR('fact_requests row count does not match processed: join fan-out or dropped rows')
);
