-- Databricks notebook source
-- MAGIC %md
-- MAGIC ### Analysis 1: Number of Vulnerabilities by their severity level
-- MAGIC This query aggregates the number of vulnerabilities by their severity level.
-- MAGIC
-- MAGIC It provides a high-level overview of the threat landscape for 2024.

-- COMMAND ----------

-- Risk Distribution

SELECT
  base_severity,
  COUNT(cve_id) AS vulnerability_count
FROM
  cve_silver_core
WHERE
  base_severity IS NOT NULL
  AND LOWER(base_severity) NOT IN ('unknown', 'na', 'n/a')
GROUP BY
  base_severity
ORDER BY
  vulnerability_count DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Analysis 2: Monthly vulnerability trends
-- MAGIC This query tracks the number of CVEs published each month.
-- MAGIC
-- MAGIC It helps analysts spot trends, such as an increase in disclosures over time.

-- COMMAND ----------

-- Monthly Vulnerability Trends

SELECT
  -- TRUNC(date, 'MM') is a clean way to get the first day of the month for grouping
  TRUNC(publication_date, 'MM') AS publication_month,
  COUNT(cve_id) AS vulnerability_count
FROM
  cve_silver_core
GROUP BY
  publication_month
ORDER BY
  publication_month;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Analysis 3: Publication Latency Analysis
-- MAGIC
-- MAGIC This query calculates the average number of days between when a CVE is reserved and when it is officially published.
-- MAGIC

-- COMMAND ----------

SELECT
  -- Calculate the average difference in days
  AVG(DATEDIFF(publication_date, date_reserved)) AS avg_days_to_publish,
  
  -- Also find the min and max for context
  MIN(DATEDIFF(publication_date, date_reserved)) AS min_days_to_publish,
  MAX(DATEDIFF(publication_date, date_reserved)) AS max_days_to_publish
FROM
  cve_silver_core
WHERE
  -- Ensure both dates are valid for an accurate calculation
  publication_date IS NOT NULL AND date_reserved IS NOT NULL
  AND publication_date >= date_reserved;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Analysis 4: Vendor risk summary view
-- MAGIC This is a business-ready analytics view.
-- MAGIC
-- MAGIC It joins the Silver tables to create an aggregated summary of which vendors are associated with the most unique vulnerabilities.

-- COMMAND ----------

-- Vendor Risk Summary View

SELECT
  vendor,
  COUNT(DISTINCT cve_id) AS unique_vulnerability_count
FROM
  cve_silver_affected_products
WHERE
  vendor IS NOT NULL
  AND vendor != '' -- Also good practice to remove empty strings
  AND LOWER(vendor) NOT IN ('unknown', 'na', 'n/a')
GROUP BY
  vendor
ORDER BY
  unique_vulnerability_count DESC
LIMIT 20;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Analysis 5: Severity trends over time
-- MAGIC This query tracks the composition of vulnerability severities for each month.
-- MAGIC
-- MAGIC It helps answer the question: "Are we seeing more critical vulnerabilities now than at the start of the year?"

-- COMMAND ----------

-- Severity Trends Over Time

SELECT
  TRUNC(publication_date, 'MM') AS publication_month,
  base_severity,
  COUNT(cve_id) AS vulnerability_count
FROM
  cve_silver_core
WHERE
  base_severity IS NOT NULL
GROUP BY
  publication_month,
  base_severity
ORDER BY
  publication_month,
  base_severity;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Analysis 6: Unknown and Unscored Vulnerability Analysis
-- MAGIC
-- MAGIC This query quantifies data quality issues by counting records that are missing a severity score or are explicitly marked as 'unknown'.

-- COMMAND ----------

SELECT
  'Unscored (NULL)' AS category,
  COUNT(*) AS vulnerability_count
FROM
  cve_silver_core
WHERE
  base_severity IS NULL

UNION ALL

SELECT
  'Marked as Unknown/NA' AS category,
  COUNT(*) AS vulnerability_count
FROM
  cve_silver_core
WHERE
  LOWER(base_severity) IN ('unknown', 'na', 'n/a');

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Analysis 7: Top 25 vendors by Vulnerability Count
-- MAGIC
-- MAGIC This query identifies the software vendors associated with the most unique vulnerabilities.

-- COMMAND ----------


SELECT
  vendor,
  COUNT(DISTINCT cve_id) AS unique_vulnerability_count
FROM
  cve_silver_affected_products
WHERE
  vendor IS NOT NULL AND vendor != '' AND LOWER(vendor) NOT IN ('unknown', 'na', 'n/a')
GROUP BY
  vendor
ORDER BY
  unique_vulnerability_count DESC
LIMIT 25;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Analysis 8: Top CVE Assigning Authorities 
-- MAGIC
-- MAGIC This query correctly identifies the organizations (CNAs CVE Numbering Authorities) that are publishing the most vulnerabilities.

-- COMMAND ----------

SELECT
  assigner,
  COUNT(cve_id) AS cve_count
FROM
  cve_silver_core
WHERE
  assigner IS NOT NULL
GROUP BY
  assigner
ORDER BY
  cve_count DESC
LIMIT 15;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Analysis 9: Market Concentration Analysis
-- MAGIC
-- MAGIC This query calculates what percentage of the total vulnerabilities are attributed to the Top 10 vendors.

-- COMMAND ----------

WITH VendorCounts AS (
  -- First, count vulnerabilities for every vendor
  SELECT
    vendor,
    COUNT(DISTINCT cve_id) AS vuln_count
  FROM
    cve_silver_affected_products
  WHERE
    vendor IS NOT NULL AND vendor != '' AND LOWER(vendor) NOT IN ('unknown', 'na', 'n/a')
  GROUP BY vendor
)

SELECT
  -- Calculate the sum of vulns from the Top 10
  (SELECT SUM(vuln_count) FROM (SELECT vuln_count FROM VendorCounts ORDER BY vuln_count DESC LIMIT 10)) AS top_10_vendor_vulns,
  
  -- Calculate the total number of vulns from all vendors
  (SELECT SUM(vuln_count) FROM VendorCounts) AS total_vendor_vulns,
  
  -- Calculate the concentration percentage
  (top_10_vendor_vulns / total_vendor_vulns) * 100 AS concentration_percentage

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Analysis 10: Severity Profile of Top 10 Vendors
-- MAGIC
-- MAGIC This query provides a more nuanced view of vendor risk. Instead of just total count, it shows the distribution of severities for the most frequently affected vendors.

-- COMMAND ----------

-- Severity Profile of Top 10 Vendors

WITH CleanedData AS (
  SELECT
    p.vendor,
    c.base_severity,
    c.cve_id
  FROM
    cve_silver_affected_products AS p
  JOIN
    cve_silver_core AS c ON p.cve_id = c.cve_id
  WHERE
    -- Filter out all unwanted values from both tables at the start
    p.vendor IS NOT NULL
    AND p.vendor != ''
    AND LOWER(p.vendor) NOT IN ('unknown', 'na', 'n/a')
    AND c.base_severity IS NOT NULL
    AND LOWER(c.base_severity) NOT IN ('unknown', 'na', 'n/a')
),

-- Step 2: Using the clean data, identify the top 10 vendors by unique vulnerability count.
Top10Vendors AS (
  SELECT
    vendor
  FROM
    CleanedData
  GROUP BY
    vendor
  ORDER BY
    COUNT(DISTINCT cve_id) DESC
  LIMIT 10
)

-- Step 3: Now, aggregate the clean data to get the severity breakdown for only the top 10 vendors.
SELECT
  vendor,
  base_severity,
  COUNT(DISTINCT cve_id) AS vulnerability_count
FROM
  CleanedData
WHERE
  -- Filter the main dataset to include only the vendors identified in the step above
  vendor IN (SELECT vendor FROM Top10Vendors)
GROUP BY
  vendor,
  base_severity
ORDER BY
  vendor,
  -- A more insightful final sort order might be by severity level
  CASE
    WHEN base_severity = 'CRITICAL' THEN 1
    WHEN base_severity = 'HIGH' THEN 2
    WHEN base_severity = 'MEDIUM' THEN 3
    WHEN base_severity = 'LOW' THEN 4
    ELSE 5
  END;