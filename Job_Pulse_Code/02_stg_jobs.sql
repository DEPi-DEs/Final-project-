-- ============ WORKABLE ============
-- Remove duplicate ids, keeping the most recently updated row
-- Missing values stay NULL (never the text 'Unknown'), so charts can skip them.
DROP TABLE IF EXISTS stg_workable;
CREATE TABLE stg_workable AS
SELECT DISTINCT ON (id)
    'workable'::text                                       AS source,
    id                                                     AS source_job_id,
    INITCAP(TRIM(title))                                   AS title,
    NULLIF(TRIM(company), '')                              AS company,
    NULLIF(TRIM(city), '')                                 AS city,
    NULLIF(TRIM(country), '')                              AS country,
    NULLIF(TRIM(workplace), '')                            AS workplace,
    NULLIF(TRIM(employment_type), '')                      AS employment_type,
    NULLIF(TRIM(department), '')                           AS category,
    NULL::int                                              AS salary_min,
    NULL::int                                              AS salary_max,
    NULL::text                                             AS currency,
    created::timestamptz::date                             AS posted_at,
    url
FROM raw_workable
WHERE id IS NOT NULL
ORDER BY id, updated::timestamptz DESC;

-- ============ WUZZUF ============
-- Columns in this file are shifted:
--   "company" holds the job type, "skills" holds the industry.
-- City and country are read from the end of the link.
DROP TABLE IF EXISTS stg_wuzzuf;
CREATE TABLE stg_wuzzuf AS
WITH w AS (
    SELECT *, REGEXP_REPLACE(link, '^.*/', '') AS slug
    FROM raw_wuzzuf
    WHERE link IS NOT NULL
),
t AS (
    SELECT *,
        CASE
            WHEN slug ~ '-saudi-arabia$'   THEN 'Saudi Arabia'
            WHEN slug ~ '-united-kingdom$' THEN 'United Kingdom'
            ELSE INITCAP((REGEXP_MATCH(slug, '-([a-z]+)$'))[1])
        END AS country_name,
        REGEXP_REPLACE(slug, '-(saudi-arabia|united-kingdom|[a-z]+)$', '') AS rest
    FROM w
)
SELECT DISTINCT ON (link)
    'wuzzuf'::text                                         AS source,
    link                                                   AS source_job_id,
    INITCAP(TRIM(job_title))                               AS title,
    NULL::text                                             AS company,
    INITCAP((REGEXP_MATCH(rest, '-([a-z]+)$'))[1])         AS city,
    country_name                                           AS country,
    LOWER(REPLACE(NULLIF(TRIM(work_mode), ''), '-', '_'))  AS workplace,
    NULLIF(TRIM(company), '')                              AS employment_type,
    NULLIF(TRIM(skills), '')                               AS category,
    (REGEXP_MATCH(salary, '^(\d+) To (\d+)'))[1]::int      AS salary_min,
    (REGEXP_MATCH(salary, '^(\d+) To (\d+)'))[2]::int      AS salary_max,
    CASE WHEN salary ~ 'EGP' THEN 'EGP' END                AS currency,
    NULLIF(posted_approx_date, '')::timestamp::date        AS posted_at,
    link                                                   AS url
FROM t
ORDER BY link;

-- ============ ARAB JOBS ============
-- No id column, so duplicates = same title + location + description
DROP TABLE IF EXISTS stg_arab_jobs;
CREATE TABLE stg_arab_jobs AS
SELECT DISTINCT ON (job_title, location, description_requirements)
    'arab_jobs'::text                                      AS source,
    NULL::text                                             AS source_job_id,
    TRIM(job_title)                                        AS title,
    NULL::text                                             AS company,
    TRIM((STRING_TO_ARRAY(location, ' - '))[
        ARRAY_LENGTH(STRING_TO_ARRAY(location, ' - '), 1)]) AS city,
    NULLIF(TRIM(country), '')                              AS country,
    NULL::text                                             AS workplace,
    NULL::text                                             AS employment_type,
    NULLIF(TRIM(job_category), '')                         AS category,
    (REGEXP_MATCH(salary_description, '^(\d+)\s*-\s*(\d+)'))[1]::int AS salary_min,
    (REGEXP_MATCH(salary_description, '^(\d+)\s*-\s*(\d+)'))[2]::int AS salary_max,
    CASE WHEN salary_description ~ 'EGP' THEN 'EGP' END    AS currency,
    NULL::date                                             AS posted_at,
    NULL::text                                             AS url
FROM raw_arab_jobs;

-- ============ DATASET (Egypt only) ============
-- Separates the title from location, company, schedule, skills, etc.
DROP TABLE IF EXISTS stg_dataset;
CREATE TABLE stg_dataset AS
SELECT DISTINCT ON (job_title, company_name, job_location, job_posted_date)
    'dataset'::text                                        AS source,
    NULL::text                                             AS source_job_id,
    TRIM(job_title)                                        AS title,
    NULLIF(TRIM(company_name), '')                         AS company,
    NULLIF(NULLIF(TRIM(SPLIT_PART(
        REGEXP_REPLACE(job_location, '\s*\(\+\d+ others\)', ''), ',', 1)), 'Egypt'), '') AS city,
    'Egypt'::text                                          AS country,
    CASE WHEN LOWER(job_work_from_home) = 'true' THEN 'remote' ELSE 'on_site' END AS workplace,
    NULLIF(TRIM(job_schedule_type), '')                    AS employment_type,
    NULLIF(TRIM(job_title_short), '')                      AS category,
    NULL::int                                              AS salary_min,
    NULL::int                                              AS salary_max,
    NULL::text                                             AS currency,
    NULLIF(job_posted_date, '')::timestamp::date           AS posted_at,
    NULL::text                                             AS url,
    -- extra detail columns that only this source has
    REGEXP_REPLACE(job_via, '^via\s+', '')                 AS posted_via,
    job_skills                                             AS skills,
    NULLIF(salary_year_avg, '')::numeric                   AS salary_year_avg_usd
FROM raw_dataset_egypt;

-- ============ COMBINED ============
-- Same 14 columns as before, but cleaned so the dashboard can trust them:
--   * missing / "unknown" values become NULL (charts skip them)
--   * Arabic city names are mapped to English, so "الشرقية" and "Sharqia" are one city
--   * job types are standardised ("Full Time" and "Full-time" become "Full-time")
DROP TABLE IF EXISTS stg_jobs;
CREATE TABLE stg_jobs AS
WITH u AS (
    SELECT source, source_job_id, title, company, city, country, workplace,
           employment_type, category, salary_min, salary_max, currency, posted_at, url
    FROM stg_workable
    UNION ALL
    SELECT source, source_job_id, title, company, city, country, workplace,
           employment_type, category, salary_min, salary_max, currency, posted_at, url
    FROM stg_wuzzuf
    UNION ALL
    SELECT source, source_job_id, title, company, city, country, workplace,
           employment_type, category, salary_min, salary_max, currency, posted_at, url
    FROM stg_arab_jobs
    UNION ALL
    SELECT source, source_job_id, title, company, city, country, workplace,
           employment_type, category, salary_min, salary_max, currency, posted_at, url
    FROM stg_dataset
),
c AS (
    SELECT u.*,
        CASE WHEN LOWER(TRIM(u.city)) IN ('', 'unknown', 'n/a', 'none', '-') THEN NULL
             ELSE TRIM(REGEXP_REPLACE(u.city, '\s+Governorate$', '', 'i')) END AS city_clean
    FROM u
),
city_map (raw_city, clean_city) AS (
    VALUES
    ('القاهرة', 'Cairo'), ('القاهره', 'Cairo'),
    ('الجيزة', 'Giza'), ('الجيزه', 'Giza'),
    ('الإسكندرية', 'Alexandria'), ('الاسكندرية', 'Alexandria'), ('اسكندرية', 'Alexandria'),
    ('الإسكندريه', 'Alexandria'), ('الاسكندريه', 'Alexandria'),
    ('الشرقية', 'Sharqia'), ('الشرقيه', 'Sharqia'),
    ('الدقهلية', 'Dakahlia'), ('الدقهليه', 'Dakahlia'),
    ('القليوبية', 'Qalyubia'), ('القليوبيه', 'Qalyubia'),
    ('الغربية', 'Gharbia'), ('الغربيه', 'Gharbia'),
    ('المنوفية', 'Monufia'), ('المنوفيه', 'Monufia'),
    ('البحيرة', 'Beheira'), ('البحيره', 'Beheira'),
    ('كفر الشيخ', 'Kafr El Sheikh'),
    ('دمياط', 'Damietta'),
    ('بورسعيد', 'Port Said'),
    ('السويس', 'Suez'),
    ('الإسماعيلية', 'Ismailia'), ('الاسماعيلية', 'Ismailia'),
    ('الفيوم', 'Faiyum'),
    ('بني سويف', 'Beni Suef'),
    ('المنيا', 'Minya'),
    ('أسيوط', 'Asyut'), ('اسيوط', 'Asyut'),
    ('سوهاج', 'Sohag'),
    ('قنا', 'Qena'),
    ('الأقصر', 'Luxor'), ('الاقصر', 'Luxor'),
    ('أسوان', 'Aswan'), ('اسوان', 'Aswan'),
    ('البحر الأحمر', 'Red Sea'), ('البحر الاحمر', 'Red Sea'),
    ('جنوب سيناء', 'South Sinai'),
    ('شمال سيناء', 'North Sinai'),
    ('مطروح', 'Matrouh'),
    ('الوادي الجديد', 'New Valley'),
    ('السادس من أكتوبر', '6th of October'), ('6 أكتوبر', '6th of October')
)
SELECT
    c.source, c.source_job_id, c.title, c.company,
    COALESCE(m.clean_city, c.city_clean)                   AS city,
    NULLIF(TRIM(c.country), '')                            AS country,
    CASE
        WHEN LOWER(TRIM(c.workplace)) IN ('', 'unknown', 'n/a', 'none', '-') THEN NULL
        WHEN LOWER(c.workplace) ~ 'remote'        THEN 'Remote'
        WHEN LOWER(c.workplace) ~ 'hybrid'        THEN 'Hybrid'
        WHEN LOWER(c.workplace) ~ 'on[ _-]?site'  THEN 'On-site'
        ELSE INITCAP(REPLACE(TRIM(c.workplace), '_', ' '))
    END                                                    AS workplace,
    CASE
        WHEN LOWER(TRIM(c.employment_type)) IN ('', 'unknown', 'n/a', 'none', '-') THEN NULL
        WHEN LOWER(c.employment_type) ~ 'full'      THEN 'Full-time'
        WHEN LOWER(c.employment_type) ~ 'part'      THEN 'Part-time'
        WHEN LOWER(c.employment_type) ~ 'contract'  THEN 'Contract'
        WHEN LOWER(c.employment_type) ~ 'intern'    THEN 'Internship'
        WHEN LOWER(c.employment_type) ~ 'temp'      THEN 'Temporary'
        WHEN LOWER(c.employment_type) ~ 'freelanc'  THEN 'Freelance'
        ELSE INITCAP(TRIM(c.employment_type))
    END                                                    AS employment_type,
    CASE WHEN LOWER(TRIM(c.category)) IN ('', 'unknown', 'n/a', 'none', '-') THEN NULL
         ELSE TRIM(c.category) END                         AS category,
    c.salary_min, c.salary_max, c.currency, c.posted_at, c.url
FROM c
LEFT JOIN city_map m ON TRIM(c.city_clean) = m.raw_city;