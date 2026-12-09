import os
from datetime import date, datetime
from decimal import Decimal

import psycopg2
from psycopg2.extras import RealDictCursor
from flask import Flask, jsonify, request

app = Flask(__name__, static_folder="static", static_url_path="/static")


def connect():
    return psycopg2.connect(
        host=os.getenv("DB_HOST", "warehouse"),
        port=int(os.getenv("DB_PORT", "5432")),
        dbname=os.getenv("DB_NAME", "jobpulse"),
        user=os.getenv("DB_USER", "jobpulse"),
        password=os.getenv("DB_PASSWORD", "jobpulse"),
    )


def clean(v):
    if isinstance(v, Decimal):
        return float(v)
    if isinstance(v, (date, datetime)):
        return v.isoformat()
    if isinstance(v, dict):
        return {k: clean(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        return [clean(x) for x in v]
    return v


def read_filters():
    return {
        "source": request.args.get("source", "all"),
        "country": request.args.get("country", "all"),
        "text": request.args.get("q", "").strip(),
    }


def where(f, extra=None, dataset=False):
    """Build a WHERE clause from the filters. Returns (sql, params)."""
    parts, params = [], []
    if not dataset and f["source"] != "all":
        parts.append("source = %s")
        params.append(f["source"])
    if f["country"] != "all":
        parts.append("country = %s")
        params.append(f["country"])
    if f["text"]:
        parts.append("title ILIKE %s")
        params.append("%" + f["text"] + "%")
    if extra:
        parts.append(extra)
    return ("WHERE " + " AND ".join(parts)) if parts else "", params


def rows(cur, sql, params=()):
    cur.execute(sql, params)
    return cur.fetchall()


def top_with_other(items, n=5):
    items = sorted(items, key=lambda r: -r["n"])
    top = items[:n]
    rest = sum(r["n"] for r in items[n:])
    if rest:
        top.append({"label": "Other", "n": rest})
    return top


@app.route("/")
def index():
    return app.send_static_file("index.html")


@app.route("/api/options")
def api_options():
    con = connect()
    try:
        with con.cursor(cursor_factory=RealDictCursor) as cur:
            sources = [r["source"] for r in rows(cur, "SELECT DISTINCT source FROM stg_jobs ORDER BY 1")]
            countries = [r["country"] for r in rows(
                cur, "SELECT DISTINCT country FROM stg_jobs WHERE country IS NOT NULL ORDER BY 1")]
        return jsonify({"sources": sources, "countries": countries})
    finally:
        con.close()


@app.route("/api/data")
def api_data():
    f = read_filters()
    con = connect()
    try:
        with con.cursor(cursor_factory=RealDictCursor) as cur:
            out = {}

            # KPIs
            w, p = where(f)
            out["kpis"] = rows(cur, f"""
                SELECT COUNT(*) AS total,
                       COUNT(DISTINCT company) AS companies,
                       COUNT(DISTINCT source) AS sources,
                       COUNT(*) FILTER (WHERE salary_min IS NOT NULL) AS with_salary,
                       ROUND(AVG((salary_min + salary_max) / 2.0)
                             FILTER (WHERE currency = 'EGP' AND salary_min > 0
                                     AND salary_max IS NOT NULL)) AS avg_salary_egp
                FROM stg_jobs {w}""", p)[0]

            # Postings per month
            w, p = where(f, "posted_at IS NOT NULL")
            out["trend"] = rows(cur, f"""
                SELECT TO_CHAR(DATE_TRUNC('month', posted_at), 'YYYY-MM') AS label, COUNT(*) AS n
                FROM stg_jobs {w} GROUP BY 1 ORDER BY 1""", p)

            # Job types: leave out jobs with no type, report how many
            w, p = where(f)
            wt, pt = where(f, "employment_type IS NOT NULL AND employment_type <> 'Unknown'")
            types = rows(cur, f"""
                SELECT employment_type AS label, COUNT(*) AS n
                FROM stg_jobs {wt} GROUP BY 1""", pt)
            out["types"] = top_with_other(types, 5)
            wn, pn = where(f, "(employment_type IS NULL OR employment_type = 'Unknown')")
            out["unknown_types"] = rows(
                cur, f"SELECT COUNT(*) AS n FROM stg_jobs {wn}", pn)[0]["n"]

            # Workplace (on-site / remote / hybrid), shown through the same card
            ww, pw = where(f, "workplace IS NOT NULL")
            wp_rows = rows(cur, f"""
                SELECT workplace AS label, COUNT(*) AS n
                FROM stg_jobs {ww} GROUP BY 1""", pw)
            out["workplaces"] = top_with_other(wp_rows, 5)
            wx, px = where(f, "workplace IS NULL")
            out["unknown_workplaces"] = rows(
                cur, f"SELECT COUNT(*) AS n FROM stg_jobs {wx}", px)[0]["n"]

            # Locations: leave out unknown cities, report how many are missing
            wl, pl = where(f, "city IS NOT NULL AND city <> 'Unknown'")
            cities = rows(cur, f"""
                SELECT city AS label, COUNT(*) AS n
                FROM stg_jobs {wl} GROUP BY 1""", pl)
            out["locations"] = top_with_other(cities, 5)
            wu, pu = where(f, "(city IS NULL OR city = 'Unknown')")
            out["unknown_locations"] = rows(
                cur, f"SELECT COUNT(*) AS n FROM stg_jobs {wu}", pu)[0]["n"]

            # Jobs by source
            out["sources"] = rows(cur, f"""
                SELECT source AS label, COUNT(*) AS n FROM stg_jobs {w}
                GROUP BY 1 ORDER BY 2 DESC""", p)

            # Salary by category (EGP only)
            w2, p2 = where(f, "currency = 'EGP' AND salary_min > 0 AND salary_max IS NOT NULL AND category IS NOT NULL")
            out["salary"] = rows(cur, f"""
                SELECT category AS label,
                       ROUND(AVG((salary_min + salary_max) / 2.0)) AS avg_mid,
                       COUNT(*) AS n
                FROM stg_jobs {w2} GROUP BY 1 HAVING COUNT(*) >= 2
                ORDER BY n DESC LIMIT 8""", p2)

            # Category trend (top 4 categories, monthly)
            w3, p3 = where(f, "category IS NOT NULL")
            cats = [r["label"] for r in rows(cur, f"""
                SELECT category AS label, COUNT(*) AS n FROM stg_jobs {w3}
                GROUP BY 1 ORDER BY 2 DESC LIMIT 4""", p3)]
            cat_trend = []
            if cats:
                w4, p4 = where(f, "category = ANY(%s) AND posted_at IS NOT NULL")
                cat_trend = rows(cur, f"""
                    SELECT TO_CHAR(DATE_TRUNC('month', posted_at), 'YYYY-MM') AS month,
                           category, COUNT(*) AS n
                    FROM stg_jobs {w4} GROUP BY 1, 2 ORDER BY 1""", p4 + [cats])
            out["category_trend"] = cat_trend
            out["categories"] = cats

            # Top companies
            w5, p5 = where(f, "company IS NOT NULL")
            out["companies"] = rows(cur, f"""
                SELECT company AS label, COUNT(*) AS n FROM stg_jobs {w5}
                GROUP BY 1 ORDER BY 2 DESC LIMIT 5""", p5)

            # Recent jobs
            w6, p6 = where(f, "posted_at IS NOT NULL")
            out["recent"] = rows(cur, f"""
                SELECT title, company, city, source, url, posted_at
                FROM stg_jobs {w6} ORDER BY posted_at DESC LIMIT 5""", p6)

            # Skills (only dataset.txt has a skills column)
            skills, skills_total = [], 0
            if f["source"] in ("all", "dataset"):
                wd, pd_ = where(f, dataset=True)
                skills_total = rows(cur, f"SELECT COUNT(*) AS n FROM stg_dataset {wd}", pd_)[0]["n"]
                skills = rows(cur, rf"""
                    SELECT TRIM(skill) AS label, COUNT(*) AS n
                    FROM stg_dataset,
                         LATERAL REGEXP_SPLIT_TO_TABLE(
                             REGEXP_REPLACE(COALESCE(skills, ''), '[\[\]'']', '', 'g'), ',') AS skill
                    {wd + (' AND ' if wd else 'WHERE ')}LOWER(TRIM(skill)) NOT IN ('', 'none')
                    GROUP BY 1 ORDER BY 2 DESC LIMIT 8""", pd_)
            out["skills"] = skills
            out["skills_total"] = skills_total
        return jsonify(clean(out))
    finally:
        con.close()


@app.route("/api/jobs")
def api_jobs():
    f = read_filters()
    con = connect()
    try:
        with con.cursor(cursor_factory=RealDictCursor) as cur:
            w, p = where(f)
            data = rows(cur, f"""
                SELECT source, title, company, city, country, employment_type,
                       category, posted_at, url
                FROM stg_jobs {w}
                ORDER BY posted_at DESC NULLS LAST, title LIMIT 100""", p)
        return jsonify(clean(data))
    finally:
        con.close()


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8050)