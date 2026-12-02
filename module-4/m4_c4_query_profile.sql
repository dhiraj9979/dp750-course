-- M4-C4, optional Take 8: run in the SQL Editor on the Serverless Starter Warehouse,
-- then open its query profile from Query History.
SELECT d.attr,
       COUNT(*)       AS cnt,
       MAX(f.payload) AS max_payload
FROM dbw_dp750_course.skew_demo.facts f
JOIN dbw_dp750_course.skew_demo.dims  d
  ON f.key = d.key
GROUP BY d.attr;
