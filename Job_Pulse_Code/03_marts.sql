-- Marts: small summary tables built from stg_jobs, ready for charts.
-- Each one answers one question. Rebuilt from scratch on every run.

-- 1) How many jobs per source, and how complete is each source?
DROP TABLE IF EXISTS mart_jobs_by_source;
CREATE TABLE mart_jobs_by_source AS
SELECT
    source,
    COUNT(*)                                        AS jobs,
    COUNT(DISTINCT company)                         AS companies,
    COUNT(*) FILTER (WHERE salary_min IS NOT NULL)  AS jobs_with_salary,
    MIN(posted_at)                                  AS first_posted,
    MAX(posted_at)                                  AS last_posted
FROM stg_jobs
GROUP BY source;

-- 2) Jobs per city
DROP TABLE IF EXISTS mart_jobs_by_city;
CREATE TABLE mart_jobs_by_city AS
SELECT
    country,
    city,
    COUNT(*)                      AS jobs,
    COUNT(DISTINCT company)       AS companies
FROM stg_jobs
WHERE city IS NOT NULL AND country IS NOT NULL
GROUP BY 1, 2
ORDER BY jobs DESC;

-- 3) Jobs per category (department / industry / job category)
DROP TABLE IF EXISTS mart_jobs_by_category;
CREATE TABLE mart_jobs_by_category AS
SELECT
    source,
    category,
    COUNT(*)                      AS jobs
FROM stg_jobs
WHERE category IS NOT NULL
GROUP BY 1, 2
ORDER BY jobs DESC;

-- 4) Salary by category (only rows that have a salary range)
DROP TABLE IF EXISTS mart_salary_by_category;
CREATE TABLE mart_salary_by_category AS
SELECT
    category,
    currency,
    COUNT(*)                                        AS jobs_with_salary,
    ROUND(AVG(salary_min))                          AS avg_min,
    ROUND(AVG(salary_max))                          AS avg_max,
    ROUND(AVG((salary_min + salary_max) / 2.0))     AS avg_midpoint
FROM stg_jobs
WHERE salary_min IS NOT NULL
  AND salary_max IS NOT NULL
  AND salary_min > 0
  AND category IS NOT NULL
GROUP BY 1, 2
ORDER BY jobs_with_salary DESC;

-- 5) Postings over time (monthly)
DROP TABLE IF EXISTS mart_postings_over_time;
CREATE TABLE mart_postings_over_time AS
SELECT
    DATE_TRUNC('month', posted_at)::date AS month,
    source,
    COUNT(*)                             AS jobs
FROM stg_jobs
WHERE posted_at IS NOT NULL
GROUP BY 1, 2
ORDER BY 1, 2;

-- 6) Top hiring companies
DROP TABLE IF EXISTS mart_top_companies;
CREATE TABLE mart_top_companies AS
SELECT
    company,
    COUNT(*)                 AS jobs,
    COUNT(DISTINCT source)   AS sources
FROM stg_jobs
WHERE company IS NOT NULL
GROUP BY company
ORDER BY jobs DESC
LIMIT 200;

-- 7) Top skills. Only dataset.txt has a real skills column, so this
--    one reads stg_dataset instead of stg_jobs.
DROP TABLE IF EXISTS mart_top_skills;
CREATE TABLE mart_top_skills AS
SELECT
    TRIM(skill) AS skill,
    COUNT(*)    AS jobs
FROM stg_dataset,
     LATERAL REGEXP_SPLIT_TO_TABLE(
         REGEXP_REPLACE(COALESCE(skills, ''), '[\[\]'']', '', 'g'), ','
     ) AS skill
WHERE LOWER(TRIM(skill)) NOT IN ('', 'none')
GROUP BY 1
ORDER BY jobs DESC;