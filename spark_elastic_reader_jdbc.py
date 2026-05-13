"""Read data from Elasticsearch 8.15.4 using the official Elastic SQL JDBC driver.

Uses the x-pack-sql-jdbc-8.15.4.jar downloaded from the official Elastic Maven
repository:
  https://artifacts.elastic.co/maven/org/elasticsearch/plugin/x-pack-sql-jdbc/
      8.15.4/x-pack-sql-jdbc-8.15.4.jar

The JAR is passed to spark-submit via --jars and registered in SparkSession via
spark.jars so Spark can load the JDBC driver class at runtime.

Driver class : org.elasticsearch.xpack.sql.jdbc.EsDriver
JDBC URL     : jdbc:es://<host>:<port>?ssl=true   (HTTPS endpoints)
               jdbc:es://<host>:<port>             (plain HTTP)
"""

import logging
import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
MAX_RETRIES = 3
RETRY_DELAY_SECS = 60

# Rows per ES SQL cursor page.  The JDBC driver fetches this many rows per
# round-trip using ES SQL cursors, so ES never has to materialise the full
# result set in memory at once.  10 000 is the ES default page size and a
# safe upper bound before memory pressure increases on the cluster.
JDBC_FETCH_SIZE = 5000

# Rows-per-day threshold above which the day is automatically split into
# hourly windows to keep each individual query small.
HOURLY_SPLIT_THRESHOLD = 50_000

ES_JDBC_DRIVER = "org.elasticsearch.xpack.sql.jdbc.EsDriver"
JAR_FILENAME = "x-pack-sql-jdbc-8.15.4.jar"
# Default JAR location: ./jars/ relative to this script (mounted at the same
# path inside Docker via the jars volume).
_DEFAULT_JAR = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "jars", JAR_FILENAME
)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def build_jdbc_url(endpoint: str) -> str:
    """Convert an https:// or http:// Elasticsearch endpoint to a JDBC URL.

    network.timeout and connect.timeout (ms) are appended so the JDBC driver
    does not leave the TCP socket idle long enough to be killed by AWS NLB
    (default idle-timeout ~350s).  connect.timeout=600000ms (10 min),
    network.timeout=3600000ms (1 hour).

    Examples
    --------
    >>> build_jdbc_url("https://my-cluster.elastic.cloud:443")
    'jdbc:es://my-cluster.elastic.cloud:443?ssl=true&...'
    >>> build_jdbc_url("http://localhost:9200")
    'jdbc:es://localhost:9200?...'
    """
    # ES JDBC URL timeout params (milliseconds)
    _TIMEOUT_PARAMS = "connect.timeout=600000&network.timeout=3600000"
    url = endpoint.strip().rstrip("/")
    if url.startswith("https://"):
        host_port = url[len("https://") :]
        return f"jdbc:es://{host_port}?ssl=true&{_TIMEOUT_PARAMS}"
    if url.startswith("http://"):
        host_port = url[len("http://") :]
        return f"jdbc:es://{host_port}?{_TIMEOUT_PARAMS}"
    return f"jdbc:es://{url}?{_TIMEOUT_PARAMS}"

# ---------------------------------------------------------------------------
# JDBC read
# ---------------------------------------------------------------------------

def _jdbc_read(
    spark: SparkSession,
    jdbc_url: str,
    index: str,
    user: str,
    password: str,
    ts_start: str,
    ts_end: str,
    fetch_size: int = JDBC_FETCH_SIZE,
) -> DataFrame:
    """Execute a single bounded JDBC query with cursor-based pagination.

    ``fetchsize`` activates ES SQL cursor pagination: instead of returning the
    full result in one HTTP response, Elasticsearch pages through it in chunks
    of ``fetch_size`` rows.  This avoids OOM and shard-level query failures on
    large time windows.
    """
    sql = (
        f'SELECT * FROM "{index}" '
        f"WHERE \"@timestamp\" >= '{ts_start}' "
        f"AND \"@timestamp\" < '{ts_end}'"
    )
    log.debug("JDBC query (fetchsize=%d): %s", fetch_size, sql)
    return (
        spark.read.format("jdbc")
        .option("url", jdbc_url)
        .option("driver", ES_JDBC_DRIVER)
        .option("query", sql)
        .option("user", user)
        .option("password", password)
        # Cursor-based pagination: ES returns fetch_size rows per page and
        # keeps a server-side cursor open between pages.  Prevents the cluster
        # from materialising the full result set in memory at once.
        .option("fetchsize", str(fetch_size))
        # Let Spark wait up to 1 hour per JDBC operation before timing out.
        .option("queryTimeout", "3600")
        .load()
    )

def _needs_hourly_split(
    spark: SparkSession,
    jdbc_url: str,
    index: str,
    user: str,
    password: str,
    ts_start: str,
    ts_end: str,
    fetch_size: int = JDBC_FETCH_SIZE,
) -> bool:
    """Return True if the day should be written hour-by-hour.

    Strategy (avoids a full COUNT(*) scan that can take >350s on 5M-row days
    and get killed by the AWS NLB idle-connection timeout):

    1. If ALWAYS_HOURLY_SPLIT=true in the environment, always return True.
    2. Otherwise fetch exactly 1 row for the window.  If the JDBC driver can
       deliver even a single row the index is readable; for very large indices
       (where COUNT would be slow) we fall back to the env-based override.
       For small indices (< HOURLY_SPLIT_THRESHOLD) we read the whole day.
       The 1-row probe is essentially free compared to COUNT(*).
    """
    # Fast-path: operator knows this index is large, skip the probe entirely.
    if os.environ.get("ALWAYS_HOURLY_SPLIT", "").lower() in ("1", "true", "yes"):
        log.info("ALWAYS_HOURLY_SPLIT=true — using hourly writes.")
        return True

    # Lightweight probe: fetch HOURLY_SPLIT_THRESHOLD + 1 rows maximum.
    # If we get that many rows back the day is large enough to split.
    probe_sql = (
        f'SELECT 1 FROM "{index}" '
        f"WHERE \"@timestamp\" >= '{ts_start}' "
        f"AND \"@timestamp\" < '{ts_end}' "
        f"LIMIT {HOURLY_SPLIT_THRESHOLD + 1}"
    )
    log.debug("Hourly-split probe: %s", probe_sql)
    probe_df = (
        spark.read.format("jdbc")
        .option("url", jdbc_url)
        .option("driver", ES_JDBC_DRIVER)
        .option("query", probe_sql)
        .option("user", user)
        .option("password", password)
        .option("fetchsize", str(fetch_size))
        .option("queryTimeout", "3600")
        .load()
    )
    row_count = probe_df.count()
    if row_count >= HOURLY_SPLIT_THRESHOLD:
        log.warning(
            "[%s\u2013%s] probe returned %d+ rows \u2014 will use hourly writes.",
            ts_start,
            ts_end,
            row_count,
        )
        return True
    return False

def read_partition_jdbc(
    spark: SparkSession,
    jdbc_url: str,
    index: str,
    user: str,
    password: str,
    ts_start: str,
    ts_end: str,
    fetch_size: int = JDBC_FETCH_SIZE,
) -> DataFrame:
    """Read one time-range slice (day or smaller) and return a DataFrame."""
    return _jdbc_read(
        spark, jdbc_url, index, user, password, ts_start, ts_end, fetch_size
    )

def write_hourly(
    spark: SparkSession,
    jdbc_url: str,
    index: str,
    user: str,
    password: str,
    ts_start: str,
    ts_end: str,
    day_csv_out: str,
    fetch_size: int = JDBC_FETCH_SIZE,
) -> int:
    """Split a day into 1-hour slices and write each directly to CSV.

    Each hourly slice is written immediately after fetching, so only one
    hour of data lives in Spark memory at a time.  Returns total row count.
    """
    fmt = "%Y-%m-%dT%H:%M:%SZ"
    lo = datetime.strptime(ts_start, fmt).replace(tzinfo=timezone.utc)
    hi = datetime.strptime(ts_end, fmt).replace(tzinfo=timezone.utc)

    total = 0
    hour = lo
    while hour < hi:
        hour_end = min(hour + timedelta(hours=1), hi)
        h_start = hour.strftime(fmt)
        h_end = hour_end.strftime(fmt)
        h_label = hour.strftime("%H")
        hour_csv_out = f"{day_csv_out}/h{h_label}"
        log.info("  Hourly slice: %s -> %s", h_start, h_end)
        h_t0 = time.monotonic()
        df = _jdbc_read(
            spark, jdbc_url, index, user, password, h_start, h_end, fetch_size
        )
        df.coalesce(1).write.mode("overwrite").option("header", "true").csv(
            hour_csv_out
        )
        h_rows = count_csv_rows(hour_csv_out)
        h_elapsed = time.monotonic() - h_t0
        log.info(
            "  Hourly slice: %s done — %s rows in %.1fs",
            h_label,
            f"{h_rows:,}",
            h_elapsed,
        )
        total += h_rows
        hour += timedelta(hours=1)

    return total

def count_csv_rows(csv_dir: str) -> int:
    """Count data rows in CSV files written by Spark (skips header line)."""
    total = 0
    csv_path = Path(csv_dir)
    if not csv_path.exists():
        return 0
    for f in csv_path.glob("part-*.csv"):
        with open(f, encoding="utf-8") as fh:
            line_count = sum(1 for _ in fh)
            total += max(line_count - 1, 0)  # subtract header
    return total

def export_day(
    spark: SparkSession,
    jdbc_url: str,
    index: str,
    user: str,
    password: str,
    ts_start: str,
    ts_end: str,
    part_idx: int,
    day_csv_out: str,
    print_schema: bool,
) -> int:
    """Read one day from Elasticsearch via JDBC and write to CSV. Returns row count.

    If the day exceeds HOURLY_SPLIT_THRESHOLD rows, each hour is written to a
    separate sub-folder (h00/ … h23/) so Spark never holds the full day in memory.
    """
    # Quick count to decide write strategy (uses cursor pagination, low cost).
    if _needs_hourly_split(spark, jdbc_url, index, user, password, ts_start, ts_end):
        return write_hourly(
            spark, jdbc_url, index, user, password, ts_start, ts_end, day_csv_out
        )

    df = read_partition_jdbc(spark, jdbc_url, index, user, password, ts_start, ts_end)
    if print_schema:
        df.printSchema()
    df.coalesce(1).write.mode("overwrite").option("header", "true").csv(day_csv_out)
    return count_csv_rows(day_csv_out)

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    endpoint = os.environ["ELASTIC_ENDPOINT"]
    index = os.environ["ELASTIC_INDEX"]
    user = os.environ["ELASTIC_USER"]
    password = os.environ["ELASTIC_PASSWORD"]
    spark_master = os.environ.get("SPARK_MASTER", "local[*]")
    output_dir = os.environ.get(
        "OUTPUT_PATH", os.path.join(os.path.dirname(__file__), "output")
    )
    jar_path = os.environ.get("JDBC_JAR_PATH", _DEFAULT_JAR)

    lower_bound = os.environ.get("JDBC_LOWER_BOUND", "")
    upper_bound = os.environ.get("JDBC_UPPER_BOUND", "")

    csv_out = os.path.join(output_dir, "output_csv")
    jdbc_url = build_jdbc_url(endpoint)

    # Add a file handler so the summary is also written to a log file
    log_file = os.path.join(output_dir, "export_summary.log")
    file_handler = logging.FileHandler(log_file, mode="w", encoding="utf-8")
    file_handler.setLevel(logging.INFO)
    file_handler.setFormatter(
        logging.Formatter(
            "%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%d %H:%M:%S"
        )
    )
    log.addHandler(file_handler)

    log.info("Elasticsearch JDBC URL : %s", jdbc_url)
    log.info("JDBC JAR               : %s", jar_path)

    spark = (
        SparkSession.builder.appName("ElasticToCSV_JDBC")
        .master(spark_master)
        # Register the JAR so the driver class is available when running locally.
        # When launched via spark-submit --jars the JAR is already on the classpath;
        # setting spark.jars here is a no-op in that case.
        .config("spark.jars", jar_path)
        .getOrCreate()
    )

    if lower_bound and upper_bound:
        fmt = "%Y-%m-%d %H:%M:%S"
        lo = datetime.strptime(lower_bound, fmt).replace(tzinfo=timezone.utc)
        hi = datetime.strptime(upper_bound, fmt).replace(tzinfo=timezone.utc)

        # Align to start-of-day
        day = lo.replace(hour=0, minute=0, second=0, microsecond=0)
        days = []
        while day < hi:
            day_end = min(day + timedelta(days=1), hi)
            days.append((day, day_end))
            day += timedelta(days=1)

        total_days = len(days)
        log.info("Daily export: %d days from %s to %s", total_days, lo, hi)

        # Track results: list of (day_label, status, row_count, elapsed_sec, error_msg)
        day_results = []
        for i, (day_start, day_end) in enumerate(days):
            ts_start = day_start.strftime("%Y-%m-%dT%H:%M:%SZ")
            ts_end = day_end.strftime("%Y-%m-%dT%H:%M:%SZ")
            day_label = day_start.strftime("%Y-%m-%d")
            day_csv_out = os.path.join(csv_out, day_label)

            log.info(
                "Day %d/%d [%s]: %s -> %s",
                i + 1,
                total_days,
                day_label,
                ts_start,
                ts_end,
            )

            last_err = ""
            succeeded = False
            t0 = time.monotonic()
            for attempt in range(1, MAX_RETRIES + 1):
                try:
                    row_count = export_day(
                        spark,
                        jdbc_url,
                        index,
                        user,
                        password,
                        ts_start,
                        ts_end,
                        i,
                        day_csv_out,
                        print_schema=(i == 0 and attempt == 1),
                    )
                    elapsed = time.monotonic() - t0
                    log.info(
                        "Day %d [%s] SUCCESS - %s rows written in %.1fs (attempt %d/%d)",
                        i + 1,
                        day_label,
                        f"{row_count:,}",
                        elapsed,
                        attempt,
                        MAX_RETRIES,
                    )
                    day_results.append((day_label, "SUCCESS", row_count, elapsed, ""))
                    succeeded = True
                    break
                except Exception as exc:
                    last_err = str(exc)
                    elapsed_so_far = time.monotonic() - t0
                    if attempt < MAX_RETRIES:
                        log.warning(
                            "Day %d [%s] attempt %d/%d failed after %.1fs, retrying in %ds: %s",
                            i + 1,
                            day_label,
                            attempt,
                            MAX_RETRIES,
                            elapsed_so_far,
                            RETRY_DELAY_SECS,
                            exc,
                        )
                        time.sleep(RETRY_DELAY_SECS)
                    else:
                        elapsed = time.monotonic() - t0
                        log.error(
                            "Day %d [%s] FAILED after %d attempts (%.1fs): %s",
                            i + 1,
                            day_label,
                            MAX_RETRIES,
                            elapsed,
                            exc,
                        )

            if not succeeded:
                elapsed = time.monotonic() - t0
                day_results.append((day_label, "FAILED", 0, elapsed, last_err))

        # ----- Summary log -----
        total_rows = sum(r[2] for r in day_results)
        total_elapsed = sum(r[3] for r in day_results)
        success_count = sum(1 for r in day_results if r[1] == "SUCCESS")
        fail_count = total_days - success_count

        def fmt_duration(secs):
            m, s = divmod(int(secs), 60)
            return f"{m}m{s:02d}s"

        summary_lines = [
            "",
            "=" * 80,
            "DAILY EXPORT SUMMARY",
            "=" * 80,
            f"{'Day':<14} {'Status':<10} {'Rows':>10} {'Time':>8}  Error",
            "-" * 80,
        ]
        for day_label, status, row_count, elapsed, err in day_results:
            err_short = err[:50] if err else ""
            summary_lines.append(
                f"{day_label:<14} {status:<10} {row_count:>10,} {fmt_duration(elapsed):>8}  {err_short}"
            )
        summary_lines += [
            "-" * 80,
            f"{'TOTAL':<14} {'':10} {total_rows:>10,} {fmt_duration(total_elapsed):>8}",
            "",
            f"Days succeeded: {success_count}/{total_days}",
            f"Days failed:    {fail_count}/{total_days}",
            "=" * 80,
        ]
        log.info("\n".join(summary_lines))

        if fail_count:
            log.warning(
                "Failed days: %s",
                ", ".join(d[0] for d in day_results if d[1] == "FAILED"),
            )
        log.info("Total wall time: %s", fmt_duration(total_elapsed))
    else:
        # No time bounds supplied — read the full index in a single JDBC query.
        sql = f'SELECT * FROM "{index}"'
        log.info("No time bounds set; reading full index with: %s", sql)
        df = (
            spark.read.format("jdbc")
            .option("url", jdbc_url)
            .option("driver", ES_JDBC_DRIVER)
            .option("query", sql)
            .option("user", user)
            .option("password", password)
            .load()
        )
        df.printSchema()
        df.write.mode("overwrite").option("header", "true").csv(csv_out)

    log.info("Done. CSV written to: %s", csv_out)
    spark.stop()

if __name__ == "__main__":
    main()


