"""Restore all core Paimon databases and reconcile existing recovered MySQL and Doris data."""
import argparse
import json
import os
import re
import subprocess
from collections import defaultdict
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from tarfile import open as open_tar
from urllib.parse import urlsplit

from . import acceptance, semantic, source_backup, warehouse
from .a_rebuild import fingerprint
from .audit import EXPECTED
from .compatibility import admin
from .flink import Flink
from .model import MODELS
from .paimon_backup import catalog
from .quality_reconciliation import pinned
from .source import TABLES, checksum


LAYERS = ("ods", "dim", "dwd", "dws", "quality", "audit")
NODE = "ecommerce-lakehouse-namenode-1"
DOCKER_EXEC = ["docker", "--context", "default", "exec", "-i"]
EXPORT = """
temp=$(mktemp -d)
trap 'rm -rf -- "$temp"' EXIT
base=$1
shift
for layer in "$@"; do hdfs dfs -get "$base/$layer.db" "$temp"; done
tar -C "$temp" -cf - .
"""
RESTORE = """
temp=$(mktemp -d)
trap 'rm -rf -- "$temp"' EXIT
destination=$1
shift
tar -C "$temp" -xf -
for layer in "$@"; do test -d "$temp/$layer.db"; done
if hdfs dfs -test -e "$destination"; then exit 1; fi
hdfs dfs -put "$temp" "$destination"
"""


def hdfs(*arguments):
    return subprocess.check_output([*DOCKER_EXEC, NODE, "hdfs", *arguments], text=True, timeout=90).strip()


def path_exists(path):
    return subprocess.run([*DOCKER_EXEC, NODE, "hdfs", "dfs", "-test", "-e", path], timeout=60).returncode == 0


def storage_profile(root):
    listing = hdfs("dfs", "-count", *(f"{root}/{layer}.db" for layer in LAYERS))
    profile = {}
    for line in listing.splitlines():
        directories, files, size, path = line.split(maxsplit=3)
        profile[path.rsplit("/", 1)[1]] = {"directories": int(directories), "files": int(files), "bytes": int(size)}
    if set(profile) != {layer + ".db" for layer in LAYERS}:
        raise RuntimeError("Core HDFS storage inventory is incomplete")
    return profile


def run_shell(script, path, **streams):
    subprocess.run([*DOCKER_EXEC, "-e", "HADOOP_USER_NAME=flink", NODE, "bash", "-ec", script, "warehouse-recovery",
                    path, *LAYERS], check=True, timeout=900, **streams)


def assets():
    result = {f"ods.{spec['asset']}": warehouse.flink_fields(name) for name, spec in TABLES.items()}
    result.update({ref: model.columns for ref, model in MODELS.items()})
    result["audit.replay_event"] = warehouse.REPLAY_COLUMNS
    return result


def archive_snapshots(archive):
    snapshots = {}
    with open_tar(archive, "r:") as contents:
        names = set(contents.getnames())
        for ref in assets():
            layer, table = ref.split(".")
            directory = f"./{layer}.db/{table}"
            if directory not in names:
                raise RuntimeError(f"Archived table directory is missing: {ref}")
            pointer = directory + "/snapshot/LATEST"
            if pointer not in names:
                if any(name.startswith(directory + "/snapshot/snapshot-") for name in names):
                    raise RuntimeError(f"Archived table has snapshots with no LATEST pointer: {ref}")
                snapshots[ref] = None
                continue
            with contents.extractfile(pointer) as data:
                snapshot = int(data.read(128).strip())
            if snapshot < 1 or f"{directory}/snapshot/snapshot-{snapshot}" not in names:
                raise RuntimeError(f"Archived snapshot pointer is invalid: {ref}")
            snapshots[ref] = snapshot
    return snapshots


def table_counts(flink, session, catalog_name, snapshots):
    signed = list(assets())
    totals = {}
    for at in range(0, len(signed), 3):
        queries = []
        for ref in signed[at:at + 3]:
            relation = f"{catalog_name}.{ref}"
            if snapshots[ref] is not None:
                relation = pinned(relation, {relation: snapshots[ref]})
            queries.append(f"SELECT '{ref}', COUNT(*) FROM {relation}")
        rows = flink.sql(session, " UNION ALL ".join(queries), timeout=330)["rows"]
        totals.update({ref: int(count) for ref, count in rows})
    if set(totals) != set(signed):
        raise RuntimeError("Core table inventory is incomplete")
    return totals


def recovered_ods(flink, session):
    baseline = json.loads(EXPECTED.read_text(encoding="utf-8"))
    rules = {"order_items": (("price", "item_centavos"), ("freight_value", "freight_centavos")),
             "order_payments": (("payment_value", "payment_centavos"),)}
    result = {}
    for name, metrics in rules.items():
        columns = ", ".join(f"CAST(SUM({field})*100 AS BIGINT)" for field, _ in metrics)
        table = TABLES[name]["asset"]
        record = flink.sql(session, f"SELECT {columns} FROM lake_restored.ods.{table}")["rows"][0]
        for (_, metric), value in zip(metrics, record, strict=True):
            if value != baseline[metric]:
                raise RuntimeError(f"Restored Paimon amount differs: {metric}")
            result[metric] = value
    return result


def recovered_serving(flink, session, database):
    result = {}
    with admin(os.environ["DORIS_HOST"], os.getenv("DORIS_PORT", "9030"), os.environ["DORIS_ADMIN_USER"],
               os.environ["DORIS_ADMIN_PASSWORD"]) as connection, connection.cursor() as cursor:
        for ref, model in MODELS.items():
            if model.layer != "dws":
                continue
            # Preserve full decimal precision when the Flink JSON result is decoded.
            columns = ", ".join(f"CAST(`{name}` AS STRING)" if kind.startswith("DECIMAL") else f"`{name}`"
                                for name, kind in model.columns.items())
            lake = flink.sql(session, f"SELECT {columns} FROM lake_restored.{ref}", timeout=330)["rows"]
            cursor.execute(f"SELECT {', '.join(model.columns)} FROM {database}.{model.name}")
            profile = fingerprint(lake, model.columns.values())
            serving = fingerprint(cursor.fetchall(), model.columns.values())
            result[ref] = {"paimon": profile, "doris": serving, "matched": profile == serving}
            del lake
    return result


def reopen_reports(name, warehouse_receipt):
    if not re.fullmatch(r"[a-z][a-z0-9_]{2,22}", name) or not os.environ["DORIS_DATABASE"].endswith("_test"):
        raise ValueError("Use a new recovery reporting name in the test environment")
    report = json.loads(warehouse_receipt.read_text(encoding="utf-8-sig"))
    location = report["restored_warehouse"]
    if report["status"] != "PASS" or not re.fullmatch(r"/backfill/warehouse_[a-z0-9_]+_restore", location):
        raise ValueError("Serving recovery requires a verified isolated warehouse receipt")
    physical = warehouse.identifier(report["serving_restore"])
    if not physical.endswith("_restore"):
        raise ValueError("Serving recovery requires restored physical tables")
    endpoint = urlsplit(os.environ["PAIMON_WAREHOUSE"])
    fs = f"hdfs://{endpoint.netloc}"
    database, external = f"reporting_{name}_restore", f"paimon_{name}_restore"
    names = {model.name for model in MODELS.values() if model.layer == "dws"}
    pattern = re.compile(r"\b(?:" + "|".join(sorted(names)) + r")\b")
    with admin(os.environ["DORIS_HOST"], os.getenv("DORIS_PORT", "9030"), os.environ["DORIS_ADMIN_USER"],
               os.environ["DORIS_ADMIN_PASSWORD"]) as connection, connection.cursor() as cursor:
        cursor.execute(f"CREATE DATABASE {database}")
        cursor.execute(f"CREATE CATALOG {external} PROPERTIES ("
                       "'type'='paimon','paimon.catalog.type'='filesystem',"
                       f"'warehouse'={warehouse.literal(fs + location)}, 'fs.defaultFS'={warehouse.literal(fs)})")
        for table in sorted(names):
            cursor.execute(f"CREATE VIEW {database}.{table} AS SELECT * FROM {physical}.{table}")
        for view, sql in warehouse.ADS_VIEWS.items():
            definition = pattern.sub(lambda match: physical + "." + match[0], sql)
            cursor.execute(f"CREATE VIEW {database}.{view} AS {definition.strip()}")
        cursor.execute(f"CREATE VIEW {database}.ads_customer_rfm AS SELECT * FROM {physical}.ads_customer_rfm")
        for db in (database, physical):
            cursor.execute(f"GRANT SELECT_PRIV ON internal.{db}.* TO %s@'%%'", (os.environ["DORIS_QUERY_USER"],))
        cursor.execute(f"GRANT SELECT_PRIV ON {external}.*.* TO %s@'%%'", (os.environ["DORIS_QUERY_USER"],))
    trade = acceptance.validate_doris(database, external)
    extensions = acceptance.validate_extensions("C", database, external)
    metrics = restored_metrics(database, external)
    passed = not (trade["differences"] or extensions["differences"]) and all(row["matched"] for row in metrics.values())
    return {"status": "PASS" if passed else "FAILED",
            "reporting_database": database, "paimon_catalog": external, "views": sorted([*warehouse.ADS_VIEWS, "ads_customer_rfm"]),
            "serving_aliases": sorted(names), "trade_checks": trade, "extension_checks": extensions,
            "semantic_metrics": metrics}


def restored_metrics(database, external):
    result = {}
    groups = defaultdict(list)
    for name, definition in semantic.METRICS.items():
        groups[definition.relation].append(name)
    with semantic.connect() as conn, conn.cursor() as cursor:
        primary = warehouse.identifier(os.environ["DORIS_DATABASE"])
        cursor.execute(f"SELECT MIN(DATE(replay_minute)) AS first_day, MAX(DATE(replay_minute)) AS last_day "
                       f"FROM {primary}.ads_replay_overview")
        span = cursor.fetchone()
        if not span["first_day"] or not span["last_day"]:
            raise RuntimeError("Replay monitoring has no reference dates")
        for relation, metrics in groups.items():
            dates = (span["first_day"], span["last_day"] + timedelta(days=1)) if relation == "ads_replay_overview" else (
                date(2016, 9, 1), date(2018, 11, 1))
            sql, params, _ = semantic.compile_query(metrics, [], *dates)
            cursor.execute(sql, params)
            expected = cursor.fetchone()
            sql, params, _ = semantic.compile_query(metrics, [], *dates, database=database, external_catalog=external)
            cursor.execute(sql, params)
            actual = cursor.fetchone()
            for metric in metrics:
                observed, baseline = actual[metric], expected[metric]
                result[metric] = {"actual": str(observed), "expected": str(baseline),
                                  "matched": observed is not None and observed == baseline}
    return result


def rehearse(name, archive, output, mysql_report, doris_report, receipt=None):
    if not re.fullmatch(r"[a-z][a-z0-9_]{2,22}", name):
        raise ValueError("Use a new lowercase test recovery identity")
    root = urlsplit(os.environ["PAIMON_WAREHOUSE"])
    if (root.scheme != "hdfs" or not root.netloc or not root.path.rstrip("/").endswith("/test")
            or not os.environ["MYSQL_DATABASE"].endswith("_test") or not os.environ["DORIS_DATABASE"].endswith("_test")):
        raise ValueError("Use an isolated test warehouse")
    source_evidence = json.loads(mysql_report.read_text(encoding="utf-8-sig"))
    serving_evidence = json.loads(doris_report.read_text(encoding="utf-8-sig"))
    mysql_db, doris_db = (warehouse.identifier(report["restore_database"]) for report in (source_evidence, serving_evidence))
    if not all(db.endswith("_restore") for db in (mysql_db, doris_db)):
        raise ValueError("Use separate recovered MySQL and Doris databases")
    if output.exists() or (receipt is None and archive.exists()):
        raise FileExistsError("Use a new result path and a new archive path for an original capture")
    base = root.path.rstrip("/")
    snapshot_name = "recovery_" + name
    frozen = f"{base}/.snapshot/{snapshot_name}"
    recovered = f"/backfill/warehouse_{name}_restore"
    endpoint = f"hdfs://{root.netloc}"
    report = {"status": "RUNNING", "source_hdfs_snapshot": frozen, "restored_warehouse": recovered,
              "layers": LAYERS, "source_restore": mysql_db, "serving_restore": doris_db}
    try:
        phase = "source_baseline"
        baseline = acceptance.validate_lake("C")
        mysql = source_backup.fingerprint(mysql_db)
        if baseline["differences"] or mysql != source_evidence["restored_fingerprint"]:
            raise RuntimeError("The source recovery table totals or live ODS baseline differ")
        report["ods_baseline_snapshot_ids"] = baseline["snapshot_ids"]
        report["mysql_fingerprint"] = mysql
        phase = "hdfs_archive_restore"
        report["reused_hdfs_snapshot"] = path_exists(frozen)
        if receipt is None:
            if not report["reused_hdfs_snapshot"]:
                if base not in {line.split()[-1] for line in hdfs("lsSnapshottableDir").splitlines() if line.split()}:
                    hdfs("dfsadmin", "-allowSnapshot", base)
                hdfs("dfs", "-createSnapshot", base, snapshot_name)
            with archive.open("xb") as stream:
                run_shell(EXPORT, frozen, stdout=stream)
        report["archive_bytes"] = archive.stat().st_size
        report["archive_sha256"] = checksum(archive)
        if receipt is None:
            with archive.open("rb") as stream:
                run_shell(RESTORE, recovered, stdin=stream)
        else:
            previous = json.loads(receipt.read_text(encoding="utf-8-sig"))
            match = ("archive_bytes", "archive_sha256", "source_hdfs_snapshot", "restored_warehouse")
            if any(previous.get(key) != report[key] for key in match):
                raise ValueError("Archive or HDFS paths differ from the recovery receipt")
            report["verified_existing_restore"] = True
        if "Status: HEALTHY" not in hdfs("fsck", recovered):
            raise RuntimeError("Restored HDFS files are unhealthy")
        storage = storage_profile(recovered)
        if storage != storage_profile(frozen):
            raise RuntimeError("Restored HDFS file counts or sizes differ from the source snapshot")
        report["restored_storage_profile"] = storage
        phase = "reconcile_paimon"
        snapshots = archive_snapshots(archive)
        report["archived_table_snapshot_ids"] = snapshots
        flink = Flink()
        with flink.session() as session:
            for statement in warehouse.catalog():
                flink.sql(session, statement)
            flink.sql(session, catalog("lake_restored", endpoint + recovered))
            flink.sql(session, "SET 'execution.runtime-mode' = 'batch'")
            flink.sql(session, "SET 'table.dynamic-table-options.enabled' = 'true'")
            expected = table_counts(flink, session, warehouse.identifier(os.environ["LAKEHOUSE_CATALOG"]), snapshots)
            actual = table_counts(flink, session, "lake_restored", snapshots)
            report["restored_table_counts"] = actual
            expected_ods = {f"ods.{TABLES[table]['asset']}": int(mysql[table]) for table in TABLES}
            if (actual != expected or any(actual[ref] != total for ref, total in expected_ods.items())
                    or actual["audit.replay_event"] != int(mysql["replay_events"])):
                raise RuntimeError("Recovered Paimon row counts differ from the archive or recovered MySQL")
            amounts = recovered_ods(flink, session)
            if any(Decimal(mysql[metric]) != value for metric, value in amounts.items()):
                raise RuntimeError("Recovered MySQL and Paimon currency totals differ")
            report["restored_amount_centavos"] = amounts
            phase = "reconcile_doris"
            report["restored_doris_fingerprints"] = recovered_serving(flink, session, doris_db)
            differences = [ref for ref, detail in report["restored_doris_fingerprints"].items()
                           if not detail["matched"]]
            if differences:
                raise RuntimeError("Paimon and recovered Doris differ: " + ", ".join(differences))
        report.update(status="PASS", phase="verified")
    except Exception as error:
        report.update(status="FAILED", phase=phase, error_type=type(error).__name__)
        raise
    finally:
        with output.open("x", encoding="utf-8") as stream:
            json.dump(report, stream, indent=2, ensure_ascii=False)
            stream.write("\n")
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--name", required=True)
    parser.add_argument("--archive", type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--mysql-report", type=Path)
    parser.add_argument("--doris-report", type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--verify-existing", type=Path, metavar="RECEIPT")
    mode.add_argument("--reopen-reports", type=Path, metavar="VERIFIED_WAREHOUSE_RECEIPT")
    args = parser.parse_args()
    if args.reopen_reports:
        if args.output.exists():
            parser.error("Use a new evidence file")
        evidence = reopen_reports(args.name, args.reopen_reports)
        with args.output.open("x", encoding="utf-8") as stream:
            json.dump(evidence, stream, indent=2, ensure_ascii=False)
            stream.write("\n")
        print(json.dumps({"status": evidence["status"], "views": len(evidence["views"])}))
        if evidence["status"] != "PASS":
            raise SystemExit(20)
        raise SystemExit(0)
    if not all((args.archive, args.mysql_report, args.doris_report)):
        parser.error("A warehouse recovery requires the archive, MySQL evidence and Doris evidence paths")
    evidence = rehearse(args.name, args.archive, args.output, args.mysql_report, args.doris_report, args.verify_existing)
    print(json.dumps({"status": evidence["status"], "paimon_tables": len(evidence["restored_table_counts"]),
                      "serving_tables": len(evidence["restored_doris_fingerprints"]),
                      "archive_bytes": evidence["archive_bytes"]}))
