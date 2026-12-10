"""Phase 0, Step 0.3: ground-truth probe on real Spark + JVM Iceberg.

Creates two identical Iceberg tables that differ only in format version
(v2 and v3) and applies the same deterministic workload to both:

    1. N small appends (default 50), each one commit with one data file,
       streaming into the "latest" day partition (10 commits per day).
    2. One row-level DELETE touching many data files.
         v2 -> writes positional delete files (Parquet)
         v3 -> writes Deletion Vectors (Puffin files)
    3. One MERGE (updates existing rows + inserts new rows).
    4. Two read queries (a selective filter and a full scan).

Both tables use merge-on-read for row-level operations, which is the mode
that creates delete files / DVs instead of rewriting data files.

Outputs (written to /results/phase0 inside the container, which is
results/phase0/ on the host):
    probe_steps.jsonl      one line per operation: timing, snapshot id,
                           catalog pointer, snapshot summary
    iceberg_metrics.jsonl  Iceberg ScanReport / CommitReport JSON lines from
                           our JsonLinesMetricsReporter
    probe_run.json         run configuration, versions, table properties,
                           verification results

Every query result is checked against an in-memory reference model of the
data, and v2 results must equal v3 results. Any mismatch fails the run.

Run inside the container:
    docker compose exec spark spark-submit /lab/phase0_ground_truth/spark_probe.py
    docker compose exec spark spark-submit /lab/phase0_ground_truth/spark_probe.py --seed 7 --appends 150
"""

from __future__ import annotations

import argparse
import json
import random
import shutil
import sqlite3
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import LongType, IntegerType, StructField, StructType, TimestampType

# ---------------------------------------------------------------------------
# Fixed locations (defined by docker-compose.yml and spark-defaults.conf)
# ---------------------------------------------------------------------------
CATALOG_DB = Path("/catalog/iceberg_catalog.db")
WAREHOUSE = Path("/warehouse")
NAMESPACE = "probe"

REPORTER_CLASS = "lab.v4tree.metrics.JsonLinesMetricsReporter"

# First day partition; commit i lands in day (i // COMMITS_PER_DAY).
BASE_DAY = datetime(2026, 12, 1, tzinfo=timezone.utc)
COMMITS_PER_DAY = 10

# Row-level operation parameters.
DELETE_MODULUS = 97          # DELETE removes every row whose id % 97 == 0
MERGE_UPDATES = 20           # existing rows updated by MERGE
MERGE_INSERTS = 10           # new rows inserted by MERGE

# Selective query: one day partition and one tenant.
QUERY_DAY_INDEX = 2
QUERY_TENANT = 7

# Table schema shared by Spark and the reference model.
# amount_cents is an integer so sums are exact (no floating point drift).
SCHEMA = StructType(
    [
        StructField("id", LongType()),
        StructField("ts", TimestampType()),
        StructField("user_id", LongType()),
        StructField("tenant_id", IntegerType()),
        StructField("amount_cents", LongType()),
    ]
)


@dataclass
class ProbeConfig:
    """Command-line configuration, recorded verbatim in probe_run.json."""

    seed: int
    appends: int
    rows_per_append: int
    format_versions: list[int]
    output_dir: str


@dataclass
class Row:
    """One logical table row, mirrored in the reference model."""

    id: int
    ts: datetime
    user_id: int
    tenant_id: int
    amount_cents: int

    def as_tuple(self) -> tuple:
        return (self.id, self.ts, self.user_id, self.tenant_id, self.amount_cents)


@dataclass
class Workload:
    """The full deterministic workload, generated once and applied to every table."""

    append_batches: list[list[Row]] = field(default_factory=list)
    merge_rows: list[Row] = field(default_factory=list)


# ---------------------------------------------------------------------------
# Workload generation and reference model
# ---------------------------------------------------------------------------
def generate_workload(cfg: ProbeConfig) -> Workload:
    """Build all append batches and the MERGE source from a seeded RNG."""
    rng = random.Random(cfg.seed)
    workload = Workload()
    next_id = 1

    for commit_index in range(cfg.appends):
        day_start = BASE_DAY + timedelta(days=commit_index // COMMITS_PER_DAY)
        batch = []
        for _ in range(cfg.rows_per_append):
            batch.append(
                Row(
                    id=next_id,
                    ts=day_start + timedelta(seconds=rng.randrange(86_400)),
                    user_id=rng.randint(1, 1_000_000),
                    tenant_id=rng.randint(1, 50),
                    amount_cents=rng.randint(100, 100_000),
                )
            )
            next_id += 1
        workload.append_batches.append(batch)

    # MERGE source: updates for rows that survive the DELETE, plus new rows.
    all_rows = [r for batch in workload.append_batches for r in batch]
    survivors = [r for r in all_rows if r.id % DELETE_MODULUS != 0]
    for original in rng.sample(survivors, MERGE_UPDATES):
        workload.merge_rows.append(
            Row(original.id, original.ts, original.user_id, original.tenant_id,
                rng.randint(100, 100_000))
        )
    last_day = BASE_DAY + timedelta(days=(cfg.appends - 1) // COMMITS_PER_DAY)
    for _ in range(MERGE_INSERTS):
        workload.merge_rows.append(
            Row(next_id, last_day + timedelta(seconds=rng.randrange(86_400)),
                rng.randint(1, 1_000_000), rng.randint(1, 50), rng.randint(100, 100_000))
        )
        next_id += 1

    return workload


def expected_results(workload: Workload) -> dict[str, tuple[int, int]]:
    """Apply the workload to a plain Python dict and return expected query results.

    Returns {"selective": (count, sum), "full": (count, sum)}.
    """
    table: dict[int, Row] = {}
    for batch in workload.append_batches:
        for row in batch:
            table[row.id] = row
    for row_id in [i for i in table if i % DELETE_MODULUS == 0]:
        del table[row_id]
    for row in workload.merge_rows:
        table[row.id] = row  # MERGE: update if present, insert otherwise

    query_day = (BASE_DAY + timedelta(days=QUERY_DAY_INDEX)).date()
    selective = [r for r in table.values()
                 if r.ts.date() == query_day and r.tenant_id == QUERY_TENANT]
    return {
        "selective": (len(selective), sum(r.amount_cents for r in selective)),
        "full": (len(table), sum(r.amount_cents for r in table.values())),
    }


# ---------------------------------------------------------------------------
# Catalog and metadata helpers (pure Python, no Spark involved)
# ---------------------------------------------------------------------------
def catalog_pointer(table_name: str) -> str:
    """Return the current metadata.json location from the JDBC catalog's SQLite table."""
    with sqlite3.connect(CATALOG_DB) as conn:
        row = conn.execute(
            "SELECT metadata_location FROM iceberg_tables "
            "WHERE table_namespace = ? AND table_name = ?",
            (NAMESPACE, table_name),
        ).fetchone()
    if row is None:
        raise RuntimeError(f"No catalog entry for {NAMESPACE}.{table_name}")
    return row[0]


def current_snapshot(metadata_location: str) -> dict | None:
    """Read metadata.json directly and return the current snapshot object, if any."""
    metadata = json.loads(Path(metadata_location.removeprefix("file:")).read_text())
    snapshot_id = metadata.get("current-snapshot-id")
    if snapshot_id is None or snapshot_id == -1:
        return None
    for snapshot in metadata.get("snapshots", []):
        if snapshot["snapshot-id"] == snapshot_id:
            return snapshot
    raise RuntimeError(f"current-snapshot-id {snapshot_id} not found in {metadata_location}")


class StepLogger:
    """Appends one JSON line per probe operation to probe_steps.jsonl."""

    def __init__(self, path: Path) -> None:
        self.path = path

    def log(self, table_name: str, fmt: int, step: int, operation: str,
            rows: int, wall_ms: float, extra: dict | None = None) -> None:
        pointer = catalog_pointer(table_name)
        snapshot = current_snapshot(pointer)
        record = {
            "table": f"{NAMESPACE}.{table_name}",
            "format_version": fmt,
            "step": step,
            "operation": operation,
            "rows_in_operation": rows,
            "wall_ms": round(wall_ms, 3),
            "metadata_location": pointer,
            "metadata_file": Path(pointer).name,
            "snapshot_id": snapshot["snapshot-id"] if snapshot else None,
            "sequence_number": snapshot.get("sequence-number") if snapshot else None,
            "manifest_list": Path(snapshot["manifest-list"]).name if snapshot else None,
            "summary": snapshot.get("summary") if snapshot else None,
        }
        if extra:
            record.update(extra)
        with self.path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(record) + "\n")


# ---------------------------------------------------------------------------
# Spark operations
# ---------------------------------------------------------------------------
def reset_table(spark: SparkSession, table_name: str) -> None:
    """Drop the table (with its files) and remove leftover empty directories."""
    spark.sql(f"DROP TABLE IF EXISTS lab.{NAMESPACE}.{table_name} PURGE")
    table_dir = WAREHOUSE / NAMESPACE / table_name
    if table_dir.exists():
        shutil.rmtree(table_dir)


def create_table(spark: SparkSession, table_name: str, fmt: int) -> None:
    """Create a day-partitioned table using merge-on-read for all row-level ops."""
    spark.sql(
        f"""
        CREATE TABLE lab.{NAMESPACE}.{table_name} (
            id           BIGINT,
            ts           TIMESTAMP,
            user_id      BIGINT,
            tenant_id    INT,
            amount_cents BIGINT
        )
        USING iceberg
        PARTITIONED BY (days(ts))
        TBLPROPERTIES (
            'format-version'     = '{fmt}',
            'write.delete.mode'  = 'merge-on-read',
            'write.update.mode'  = 'merge-on-read',
            'write.merge.mode'   = 'merge-on-read'
        )
        """
    )


def timed(fn) -> tuple[object, float]:
    """Run fn() and return (result, elapsed milliseconds)."""
    start = time.perf_counter()
    result = fn()
    return result, (time.perf_counter() - start) * 1000.0


def run_table(spark: SparkSession, fmt: int, workload: Workload,
              logger: StepLogger) -> dict[str, tuple[int, int]]:
    """Apply the whole workload to one table and return its query results."""
    table_name = f"events_v{fmt}"
    full_name = f"lab.{NAMESPACE}.{table_name}"
    print(f"\n=== {full_name} (format-version {fmt}) ===")

    reset_table(spark, table_name)
    _, ms = timed(lambda: create_table(spark, table_name, fmt))
    logger.log(table_name, fmt, 0, "create", 0, ms)
    step = 1

    # 1. Small appends: one commit and one data file each (coalesce(1)).
    for i, batch in enumerate(workload.append_batches):
        df = spark.createDataFrame([r.as_tuple() for r in batch], SCHEMA).coalesce(1)
        _, ms = timed(lambda: df.writeTo(full_name).append())
        logger.log(table_name, fmt, step, "append", len(batch), ms)
        step += 1
        if (i + 1) % 10 == 0:
            print(f"  appended {i + 1}/{len(workload.append_batches)} commits")

    # 2. Row-level DELETE spread across many data files.
    _, ms = timed(lambda: spark.sql(f"DELETE FROM {full_name} WHERE id % {DELETE_MODULUS} = 0"))
    logger.log(table_name, fmt, step, "delete", -1, ms)
    step += 1
    print("  DELETE committed")

    # 3. MERGE: update existing rows and insert new ones.
    source = spark.createDataFrame([r.as_tuple() for r in workload.merge_rows], SCHEMA)
    source.createOrReplaceTempView("merge_source")
    merge_sql = f"""
        MERGE INTO {full_name} t
        USING merge_source s
        ON t.id = s.id
        WHEN MATCHED THEN UPDATE SET t.amount_cents = s.amount_cents
        WHEN NOT MATCHED THEN INSERT *
    """
    _, ms = timed(lambda: spark.sql(merge_sql))
    logger.log(table_name, fmt, step, "merge", len(workload.merge_rows), ms)
    step += 1
    print("  MERGE committed")

    # 4. Read queries. These do not create snapshots but produce ScanReports.
    query_day = (BASE_DAY + timedelta(days=QUERY_DAY_INDEX)).date()
    selective_sql = f"""
        SELECT COUNT(*) AS n, COALESCE(SUM(amount_cents), 0) AS s
        FROM {full_name}
        WHERE ts >= TIMESTAMP '{query_day} 00:00:00'
          AND ts <  TIMESTAMP '{query_day + timedelta(days=1)} 00:00:00'
          AND tenant_id = {QUERY_TENANT}
    """
    full_sql = f"SELECT COUNT(*) AS n, COALESCE(SUM(amount_cents), 0) AS s FROM {full_name}"

    results = {}
    for name, sql in (("selective", selective_sql), ("full", full_sql)):
        row, ms = timed(lambda: spark.sql(sql).collect()[0])
        results[name] = (int(row["n"]), int(row["s"]))
        logger.log(table_name, fmt, step, f"query_{name}", results[name][0], ms,
                   extra={"result_count": results[name][0], "result_sum": results[name][1]})
        step += 1
    print(f"  queries: {results}")
    return results


def table_properties(spark: SparkSession, full_name: str) -> dict[str, str]:
    """Return all table properties (defaults made explicit by Iceberg included)."""
    return {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {full_name}").collect()}


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
def parse_args() -> ProbeConfig:
    parser = argparse.ArgumentParser(description="Phase 0 Spark + JVM Iceberg ground-truth probe")
    parser.add_argument("--seed", type=int, default=42, help="RNG seed for the workload")
    parser.add_argument("--appends", type=int, default=50, help="number of small append commits")
    parser.add_argument("--rows-per-append", type=int, default=20, help="rows per append commit")
    parser.add_argument("--format-versions", default="2,3", help="comma-separated, e.g. 2,3")
    parser.add_argument("--output-dir", default="/results/phase0", help="output directory")
    args = parser.parse_args()
    return ProbeConfig(
        seed=args.seed,
        appends=args.appends,
        rows_per_append=args.rows_per_append,
        format_versions=[int(v) for v in args.format_versions.split(",")],
        output_dir=args.output_dir,
    )


def main() -> None:
    cfg = parse_args()
    out_dir = Path(cfg.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    steps_path = out_dir / "probe_steps.jsonl"
    metrics_path = out_dir / "iceberg_metrics.jsonl"
    # Start every run from empty output files so results are not mixed across runs.
    for path in (steps_path, metrics_path):
        path.unlink(missing_ok=True)

    # Register our Java metrics reporter on the "lab" catalog for this run only.
    spark = (
        SparkSession.builder.appName("v4lab-phase0-probe")
        .config("spark.sql.catalog.lab.metrics-reporter-impl", REPORTER_CLASS)
        .config("spark.sql.catalog.lab.metrics-reporter.jsonl-path", str(metrics_path))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lab.{NAMESPACE}")

    workload = generate_workload(cfg)
    expected = expected_results(workload)
    logger = StepLogger(steps_path)

    results, properties = {}, {}
    for fmt in cfg.format_versions:
        results[fmt] = run_table(spark, fmt, workload, logger)
        properties[fmt] = table_properties(spark, f"lab.{NAMESPACE}.events_v{fmt}")

    # Verification: every table must match the reference model (and thus each other).
    failures = [
        f"v{fmt} {query}: got {results[fmt][query]}, expected {expected[query]}"
        for fmt in cfg.format_versions
        for query in expected
        if results[fmt][query] != expected[query]
    ]

    run_record = {
        "config": asdict(cfg),
        "spark_version": spark.version,
        "iceberg_version": spark._jvm.org.apache.iceberg.IcebergBuild.fullVersion(),
        "expected": expected,
        "results": {f"v{k}": v for k, v in results.items()},
        "table_properties": {f"v{k}": v for k, v in properties.items()},
        "verification_passed": not failures,
        "verification_failures": failures,
    }
    (out_dir / "probe_run.json").write_text(json.dumps(run_record, indent=2))
    spark.stop()

    if failures:
        raise RuntimeError("PROBE VERIFICATION FAILED:\n  " + "\n  ".join(failures))
    print(f"\nPROBE PASSED. Expected = {expected}; all tables match.")
    print(f"Outputs written to {out_dir}\n")


if __name__ == "__main__":
    main()
