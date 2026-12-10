"""Smoke test for the v4-tree-lab Spark + JVM Iceberg stack.

Verifies, end to end, that:
  1. Spark starts and the Iceberg runtime jar is on the JVM classpath.
  2. The JDBC (SQLite) catalog can create a namespace and a v3 table.
  3. A write commits a snapshot and the data reads back correctly.
  4. The catalog pointer in SQLite references a metadata.json that exists
     in the bind-mounted warehouse.

Run inside the container:
    docker compose exec spark spark-submit /lab/docker/smoke_test.py [--keep]

By default the test table is dropped with PURGE at the end, leaving the
warehouse empty for ground-truth experiments. Pass --keep to leave it in place
for manual inspection.
"""

from __future__ import annotations

import argparse
import sqlite3
from pathlib import Path

from pyspark.sql import SparkSession

# Locations fixed by docker-compose.yml and spark-defaults.conf.
CATALOG_DB = Path("/catalog/iceberg_catalog.db")
WAREHOUSE = Path("/warehouse")

NAMESPACE = "smoke"
TABLE = f"lab.{NAMESPACE}.events"


def check(condition: bool, message: str) -> None:
    """Fail loudly if a condition does not hold.

    A plain `assert` is avoided because Python strips asserts when run
    with -O, which would silently disable the test.
    """
    if not condition:
        raise RuntimeError(f"SMOKE TEST FAILED: {message}")
    print(f"  [ok] {message}")


def read_catalog_pointer(namespace: str, table: str) -> tuple[str, str | None]:
    """Return (metadata_location, previous_metadata_location) from SQLite.

    This reads the JdbcCatalog's own bookkeeping table directly, showing the
    "pointer" that every Iceberg catalog maintains.
    """
    with sqlite3.connect(CATALOG_DB) as conn:
        row = conn.execute(
            "SELECT metadata_location, previous_metadata_location "
            "FROM iceberg_tables WHERE table_namespace = ? AND table_name = ?",
            (namespace, table),
        ).fetchone()
    if row is None:
        raise RuntimeError(f"No catalog row for {namespace}.{table}")
    return row[0], row[1]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--keep", action="store_true", help="do not drop the test table")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("v4lab-smoke-test").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    # --- 1. Versions -------------------------------------------------------
    # spark._jvm is the Py4J gateway into the JVM: Python calls a Java class
    # directly. This proves the Iceberg jar is actually loaded.
    iceberg_version = spark._jvm.org.apache.iceberg.IcebergBuild.fullVersion()
    print(f"\nSpark version  : {spark.version}")
    print(f"Iceberg version: {iceberg_version}\n")
    check(spark.version.startswith("4.1"), "Spark 4.1.x is running")
    check("1.12.0" in iceberg_version, "Iceberg 1.12.0 runtime is on the classpath")

    # --- 2. Namespace and table --------------------------------------------
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lab.{NAMESPACE}")
    spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE")
    spark.sql(
        f"""
        CREATE TABLE {TABLE} (
            id      BIGINT,
            ts      TIMESTAMP,
            user_id STRING
        )
        USING iceberg
        PARTITIONED BY (days(ts))
        TBLPROPERTIES ('format-version' = '3')
        """
    )
    fmt = spark.sql(f"SHOW TBLPROPERTIES {TABLE} ('format-version')").collect()[0]["value"]
    check(fmt == "3", "table created with format-version 3")

    # --- 3. Write and read back --------------------------------------------
    spark.sql(
        f"""
        INSERT INTO {TABLE} VALUES
            (1, TIMESTAMP '2026-12-01 10:00:00', 'u-001'),
            (2, TIMESTAMP '2026-12-01 11:30:00', 'u-002'),
            (3, TIMESTAMP '2026-12-02 09:15:00', 'u-003')
        """
    )
    ids = sorted(r["id"] for r in spark.sql(f"SELECT id FROM {TABLE}").collect())
    check(ids == [1, 2, 3], "inserted rows read back exactly")

    snapshots = spark.sql(f"SELECT snapshot_id, operation FROM {TABLE}.snapshots").collect()
    check(len(snapshots) == 1 and snapshots[0]["operation"] == "append",
          "one 'append' snapshot was committed")

    data_files = spark.sql(f"SELECT file_path, record_count FROM {TABLE}.files").collect()
    check(len(data_files) == 2, "two data files written (one per day partition)")

    # --- 4. Catalog pointer -> metadata.json on disk ------------------------
    current, previous = read_catalog_pointer(NAMESPACE, "events")
    print(f"\n  catalog pointer (current) : {current}")
    print(f"  catalog pointer (previous): {previous}")
    current_path = Path(current.removeprefix("file:"))
    check(current_path.is_file(), "current metadata.json exists in the warehouse")

    # Show the on-disk layout the commit produced. Hadoop's local filesystem
    # adds a hidden ".<name>.crc" checksum file per written file; those are
    # not Iceberg files (they do not exist on object stores), so skip them.
    table_dir = WAREHOUSE / NAMESPACE / "events"
    all_files = sorted(p for p in table_dir.rglob("*") if p.is_file())
    iceberg_files = [p for p in all_files if not p.name.endswith(".crc")]
    print(f"\n  Iceberg files under {table_dir}:")
    for path in iceberg_files:
        print(f"    {path.relative_to(table_dir)}  ({path.stat().st_size} bytes)")
    print(f"  (plus {len(all_files) - len(iceberg_files)} Hadoop .crc side files, ignored)")
    check(any(p.name.endswith(".metadata.json") for p in iceberg_files),
          "metadata.json files present on disk")
    check(any(p.name.startswith("snap-") for p in iceberg_files),
          "manifest list (snap-*.avro) present on disk")

    # --- 5. Cleanup ----------------------------------------------------------
    if args.keep:
        print(f"\n--keep set: leaving {TABLE} in place.")
    else:
        spark.sql(f"DROP TABLE {TABLE} PURGE")
        spark.sql(f"DROP NAMESPACE lab.{NAMESPACE}")
        print(f"\nDropped {TABLE} (PURGE) and namespace lab.{NAMESPACE}.")

    print("\nSMOKE TEST PASSED\n")
    spark.stop()


if __name__ == "__main__":
    main()
