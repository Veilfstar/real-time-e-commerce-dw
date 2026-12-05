"""Archive a fixed Paimon trade snapshot and verify a separate restored warehouse."""
import argparse
import hashlib
import json
import os
import re
import subprocess
from pathlib import Path
from urllib.parse import urlsplit

from . import warehouse
from .backfill import SOURCE
from .flink import Flink
from .model import MODELS


EXPORT = """
temp=$(mktemp -d)
trap 'rm -rf -- "$temp"' EXIT
hdfs dfs -get "$1" "$temp"
tar -C "$temp/$(basename "$1")" -cf - .
"""
RESTORE = """
temp=$(mktemp -d)
trap 'rm -rf -- "$temp"' EXIT
tar -C "$temp" -xf -
test -d "$temp/recovery.db"
if hdfs dfs -test -e "$1"; then exit 1; fi
hdfs dfs -put "$temp" "$1"
"""


def catalog(name, path):
    options = warehouse.options({"type": "paimon", "warehouse": path})
    return f"CREATE CATALOG {name} WITH ({options})"


def fingerprint(flink, session, source, model):
    order_by = ", ".join(model.key)
    rows = flink.sql(session, f"SELECT * FROM {source} ORDER BY {order_by}", timeout=240)["rows"]
    if not rows:
        raise RuntimeError("The selected recovery boundary contains no trade data")
    digest = hashlib.sha256()
    for row in rows:
        digest.update(json.dumps(row, ensure_ascii=False, separators=(",", ":")).encode())
        digest.update(b"\n")
    return {"rows": len(rows), "sha256": digest.hexdigest()}


def rehearse(name, snapshot, archive):
    if not re.fullmatch(r"[a-z][a-z0-9_]{1,24}", name) or snapshot < 1:
        raise ValueError("Use a short lowercase rehearsal name and a positive snapshot ID")
    root = urlsplit(os.environ["PAIMON_WAREHOUSE"])
    if root.scheme != "hdfs" or not root.netloc or not root.path.rstrip("/").endswith("/test"):
        raise ValueError("Use the test Paimon warehouse on HDFS")
    from_path = f"hdfs://{root.netloc}/backfill/paimon_{name}_export"
    to_path = f"hdfs://{root.netloc}/backfill/paimon_{name}_restore"
    docker = ["docker", "compose", "-f", "infra/compose.lakehouse.yaml", "exec", "-T",
              "-e", "HADOOP_USER_NAME=flink", "namenode"]
    if archive.exists():
        raise FileExistsError(archive)
    subprocess.run([*docker, "bash", "-ec", 'for p in "$@"; do if hdfs dfs -test -e "$p"; then exit 1; fi; done',
                    "check-paths", from_path, to_path], check=True, timeout=60)
    model = MODELS[SOURCE]
    flink = Flink()
    staged, restored = f"backup_export.recovery.{model.name}", f"backup_restore.recovery.{model.name}"
    source = f"{SOURCE} /*+ OPTIONS('scan.snapshot-id' = '{snapshot}') */"
    with flink.session() as session:
        for statement in [*warehouse.catalog(), "SET 'execution.runtime-mode' = 'batch'",
                          "SET 'table.dynamic-table-options.enabled' = 'true'"]:
            flink.sql(session, statement)
        flink.sql(session, catalog("backup_export", from_path))
        flink.sql(session, "CREATE DATABASE backup_export.recovery")
        expected = fingerprint(flink, session, source, model)
        flink.sql(session, warehouse.paimon(staged, model.columns, model.key, "none"))
        job = flink.sql(session, f"INSERT INTO {staged} SELECT * FROM {source}")["job_id"]
        flink.wait_finished(job, 240)
        if fingerprint(flink, session, staged, model) != expected:
            raise RuntimeError("Export materialization differs from the fixed source snapshot")
        with archive.open("xb") as output:
            subprocess.run([*docker, "bash", "-ec", EXPORT, "export", from_path],
                           stdout=output, check=True, timeout=300)
        with archive.open("rb") as data:
            checksum = hashlib.file_digest(data, "sha256").hexdigest()
            data.seek(0)
            subprocess.run([*docker, "bash", "-ec", RESTORE, "restore", to_path],
                           stdin=data, check=True, timeout=300)
        flink.sql(session, catalog("backup_restore", to_path))
        actual = fingerprint(flink, session, restored, model)
        if actual != expected:
            raise RuntimeError("Restored rows differ from the fixed source snapshot")
    return {"source": SOURCE, "source_snapshot": snapshot, "export_job": job, "restore_path": to_path,
            "archive_bytes": archive.stat().st_size, "archive_sha256": checksum,
            "source_fingerprint": expected, "restored_fingerprint": actual}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--name", required=True)
    parser.add_argument("--snapshot", type=int, required=True)
    parser.add_argument("archive", type=Path)
    args = parser.parse_args()
    print(json.dumps(rehearse(args.name, args.snapshot, args.archive), indent=2))
