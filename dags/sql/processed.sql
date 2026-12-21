-- Staging -> processed: derive total bytes, OS, browser and file extension from raw fields.
CREATE OR REPLACE TABLE `{{ params.project }}.{{ params.dataset }}.processed` AS
SELECT
  *,
  IFNULL(cs_bytes, 0) + IFNULL(sc_bytes, 0) AS total_bytes,
  CASE
    WHEN REGEXP_CONTAINS(cs_user_agent, r'(?i)bot|crawl|spider|slurp') THEN 'Known robots'
    WHEN cs_user_agent LIKE '%Windows%'                                THEN 'Windows'
    WHEN cs_user_agent LIKE '%Mac OS X%' OR cs_user_agent LIKE '%Macintosh%' THEN 'Macintosh'
    WHEN cs_user_agent LIKE '%Linux%'                                  THEN 'Linux'
    ELSE 'Other'
  END AS os,
  CASE
    WHEN cs_user_agent LIKE '%Edge%'                                   THEN 'Edge'
    WHEN cs_user_agent LIKE '%MSIE%' OR cs_user_agent LIKE '%Trident%' THEN 'Internet Explorer'
    WHEN cs_user_agent LIKE '%Firefox%'                                THEN 'Firefox'
    WHEN cs_user_agent LIKE '%OPR%'  OR cs_user_agent LIKE '%Opera%'   THEN 'Opera'
    WHEN cs_user_agent LIKE '%Chrome%'                                 THEN 'Chrome'
    WHEN cs_user_agent LIKE '%Safari%'                                 THEN 'Safari'
    ELSE 'Other'
  END AS browser,
  -- Extension after the last dot of the final path segment; '(none)' for paths like '/'.
  IFNULL(LOWER(REGEXP_EXTRACT(cs_uri_stem, r'\.([A-Za-z0-9]+)$')), '(none)') AS extension
FROM `{{ params.project }}.{{ params.dataset }}.staging`;
