import ast
import csv
import io
import re
from datetime import datetime

from airflow.sdk import dag, task
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

CONN_ID = "warehouse_db"
DATA = "/opt/airflow/data"

# table -> (files, delimiter)
SOURCES = {
    "raw_workable": (["workable_Api.csv", "workable.csv"], ","),
    "raw_wuzzuf": (["Wuzzuf_jobs.csv"], ","),
    "raw_arab_jobs": (["Arab_jobs.tsv"], "\t"),  # tab separated
}

DATASET_FILE = "dataset.txt"
DATASET_COLS = [
    "job_title_short", "job_title", "job_location", "job_via",
    "job_schedule_type", "job_work_from_home", "search_location",
    "job_posted_date", "job_no_degree_mention", "job_health_insurance",
    "job_country", "salary_rate", "salary_year_avg", "salary_hour_avg",
    "company_name", "job_skills", "job_type_skills",
]

CHECKS = [
    ("stg_jobs is not empty",
     "SELECT CASE WHEN COUNT(*) = 0 THEN 1 ELSE 0 END FROM stg_jobs", "error"),
    ("all 4 sources are present",
     "SELECT 4 - COUNT(DISTINCT source) FROM stg_jobs", "error"),
    ("no NULL or blank titles",
     "SELECT COUNT(*) FROM stg_jobs WHERE title IS NULL OR TRIM(title) = ''", "error"),
    ("no duplicate (source, source_job_id)",
     "SELECT COUNT(*) FROM (SELECT 1 FROM stg_jobs WHERE source_job_id IS NOT NULL "
     "GROUP BY source, source_job_id HAVING COUNT(*) > 1) d", "error"),
    ("salary_min is not above salary_max",
     "SELECT COUNT(*) FROM stg_jobs WHERE salary_min > salary_max", "error"),
    ("no posting dates in the future",
     "SELECT COUNT(*) FROM stg_jobs WHERE posted_at > CURRENT_DATE", "warn"),
    ("country is filled in",
     "SELECT COUNT(*) FROM stg_jobs WHERE country IS NULL", "warn"),
]

def clean_cols(header):
    """Snake_case, non-empty, unique, <=63 chars (Postgres identifier limit)."""
    out, seen = [], {}
    for i, name in enumerate(header):
        c = re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_") or f"col_{i}"
        if c[0].isdigit():
            c = "c_" + c
        c = c[:55]
        n = seen.get(c, 0)
        seen[c] = n + 1
        out.append(c if n == 0 else f"{c}_{n}")
    return out


def detect_encoding(path):
    """Return the first encoding that decodes the whole file without errors."""
    with open(path, "rb") as fb:
        head = fb.read(4)
    if head[:2] in (b"\xff\xfe", b"\xfe\xff"):
        return "utf-16"  # BOM present; Python strips it
    for enc in ("utf-8-sig", "cp1252"):
        try:
            with open(path, encoding=enc, newline="") as f:
                while f.read(1 << 20):
                    pass
            return enc
        except UnicodeDecodeError:
            continue
    return "latin-1"  # decodes any byte sequence


def read_header(path, delimiter):
    with open(path, encoding=detect_encoding(path), newline="") as f:
        return next(csv.reader(f, delimiter=delimiter))


def copy_file(conn, cur, table, cols, path, delimiter):
    """COPY one file into table, working with psycopg3 or psycopg2."""
    # Parse in Python (more forgiving than Postgres about stray quotes and
    # ragged rows), then feed Postgres clean, re-quoted CSV in chunks.
    csv.field_size_limit(10**9)
    col_list = ", ".join(f'"{c}"' for c in cols)
    sql = f"COPY {table} ({col_list}) FROM STDIN WITH (FORMAT csv, HEADER false)"
    n = len(cols)
    enc = detect_encoding(path)
    loaded = ragged = 0

    def flush(rows):
        buf = io.StringIO()
        csv.writer(buf, lineterminator="\n").writerows(rows)
        if hasattr(cur, "copy"):  # psycopg3
            with cur.copy(sql) as cp:
                cp.write(buf.getvalue())
        else:  # psycopg2
            buf.seek(0)
            cur.copy_expert(sql, buf)

    with open(path, encoding=enc, newline="") as f:
        reader = csv.reader(f, delimiter=delimiter)
        next(reader)  # header
        rows = []
        for row in reader:
            if not row:
                continue
            if len(row) != n:
                ragged += 1
                row = (row + [""] * n)[:n]  # pad short rows, trim long ones
            rows.append([v if v != "" else None for v in row])
            if len(rows) >= 5000:
                flush(rows)
                loaded += len(rows)
                rows = []
        if rows:
            flush(rows)
            loaded += len(rows)
    print(f"{path}: encoding {enc}, {loaded} rows loaded, {ragged} rows had a wrong column count")


def parse_record(text: str):
    """Turn one "{'a': 1, ...}" cell into a dict. Returns None if it can't."""
    try:
        return ast.literal_eval(text)
    except Exception:
        # some exports contain datetime.datetime(...) which literal_eval rejects
        fixed = re.sub(r"datetime\.datetime\(([^)]*)\)", r"'\1'", text)
        try:
            return ast.literal_eval(fixed)
        except Exception:
            return None


def to_text(v):
    if v is None:
        return None
    if isinstance(v, (list, tuple, set)):
        return ";".join(str(x) for x in v)
    return str(v)


@dag(
    dag_id="job_pulse",
    start_date=datetime(2026, 11, 1),
    schedule="@daily",
    catchup=False,
    tags=["job_pulse"],
)
def job_pulse():
    @task
    def load_raw():
        hook = PostgresHook(postgres_conn_id=CONN_ID)
        conn = hook.get_conn()
        cur = conn.cursor()
        for table, (files, delim) in SOURCES.items():
            # Union of columns across all files for this table, in first-seen order
            headers = {name: clean_cols(read_header(f"{DATA}/{name}", delim)) for name in files}
            all_cols = []
            for name in files:
                for c in headers[name]:
                    if c not in all_cols:
                        all_cols.append(c)

            cur.execute(f"DROP TABLE IF EXISTS {table}")
            cur.execute(
                f"CREATE TABLE {table} ("
                + ", ".join(f'"{c}" TEXT' for c in all_cols) + ")"
            )
            # Each file is loaded using its own header, so differing layouts are fine
            for name in files:
                copy_file(conn, cur, table, headers[name], f"{DATA}/{name}", delim)

            cur.execute(f"SELECT COUNT(*) FROM {table}")
            print(f"{table}: {cur.fetchone()[0]} rows from {files}, {len(all_cols)} columns")
        conn.commit()
        conn.close()

    @task
    def load_dataset():
        csv.field_size_limit(10**9)
        kept, seen, bad, skipped = [], 0, 0, []
        ds_path = f"{DATA}/{DATASET_FILE}"
        print(f"{ds_path}: encoding {detect_encoding(ds_path)}")
        with open(ds_path, encoding=detect_encoding(ds_path), newline="") as f:
            for row in csv.reader(f):
                if not row:
                    continue
                # Normal case: whole dict is one quoted cell. If the line was
                # split on commas (unquoted), stitch it back together.
                text = row[0] if len(row) == 1 else ",".join(row)
                text = text.strip()
                if "{" in text:
                    text = text[text.index("{"):]  # drop any prefix such as an index
                else:
                    if len(skipped) < 5:
                        skipped.append(text[:200])
                    continue  # header line ("train") or junk
                seen += 1
                if "Egypt" not in text:
                    continue  # cheap skip before parsing
                rec = parse_record(text)
                if rec is None:
                    bad += 1
                    continue
                if rec.get("job_country") == "Egypt" or "Egypt" in str(rec.get("job_location", "")):
                    kept.append([to_text(rec.get(c)) for c in DATASET_COLS])

        hook = PostgresHook(postgres_conn_id=CONN_ID)
        conn = hook.get_conn()
        cur = conn.cursor()
        cur.execute("DROP TABLE IF EXISTS raw_dataset_egypt")
        cur.execute(
            "CREATE TABLE raw_dataset_egypt ("
            + ", ".join(f'"{c}" TEXT' for c in DATASET_COLS) + ")"
        )
        if kept:
            placeholders = ", ".join(["%s"] * len(DATASET_COLS))
            cur.executemany(f"INSERT INTO raw_dataset_egypt VALUES ({placeholders})", kept)
        conn.commit()
        conn.close()
        print(f"{DATASET_FILE}: {seen} records read, {len(kept)} in Egypt, {bad} unreadable")
        if seen == 0:
            print("No records found. First lines that were skipped:")
            for s in skipped:
                print("  ", repr(s))

    build_stg = SQLExecuteQueryOperator(
        task_id="build_stg_jobs", conn_id=CONN_ID, sql="sql/02_stg_jobs.sql"
    )

    @task
    def quality_checks():
        hook = PostgresHook(postgres_conn_id=CONN_ID)
        failed = []
        for name, sql, severity in CHECKS:
            bad = hook.get_first(sql)[0]
            if bad == 0:
                print(f"PASS  {name}")
            elif severity == "error":
                print(f"FAIL  {name}: {bad} bad rows")
                failed.append(name)
            else:
                print(f"WARN  {name}: {bad} rows")
        if failed:
            raise ValueError("Data quality checks failed: " + "; ".join(failed))

    build_marts = SQLExecuteQueryOperator(
        task_id="build_marts", conn_id=CONN_ID, sql="sql/03_marts.sql"
    )

    [load_raw(), load_dataset()] >> build_stg >> quality_checks() >> build_marts


job_pulse()