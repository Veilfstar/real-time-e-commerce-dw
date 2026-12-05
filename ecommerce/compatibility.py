"""Exercise insert, update, delete, retraction and savepoint restore in an isolated test namespace."""
import argparse
import hashlib
import json
import os
import re
import subprocess
import tarfile
import time
from decimal import Decimal
from pathlib import Path, PurePosixPath
from urllib.parse import urlsplit

from . import control, warehouse
from .flink import Flink, FlinkError, request


def admin(host, port, user, password):
    import pymysql

    return pymysql.connect(host=host, port=int(port), user=user, password=password,
                           autocommit=True, connect_timeout=5, read_timeout=15)


def wait_for(fn, description, seconds=210):
    until = time.monotonic() + seconds
    while time.monotonic() < until:
        value = fn()
        if value is not None:
            return value
        time.sleep(3)
    raise TimeoutError(description)


def archive_savepoint(run_id, source_uri):
    from .paimon_backup import EXPORT
    from .source import ROOT, checksum

    source = urlsplit(source_uri)
    root = urlsplit(os.environ["SAVEPOINT_URI"])
    directory = PurePosixPath(source.path)
    if ((source.scheme, source.netloc) != ("hdfs", root.netloc)
            or directory.parent.as_posix() != root.path.rstrip("/")
            or not re.fullmatch(r"savepoint-[0-9a-f]{6}-[0-9a-f]+", directory.name)):
        raise ValueError("Savepoint does not belong to the test HDFS state path")
    destination = ROOT / "local-state" / "recovery-state" / run_id
    destination.mkdir(parents=True, exist_ok=True)
    archive = destination / f"{directory.name}.tar"
    with archive.open("xb") as stream:
        subprocess.run(["docker", "--context", "default", "exec", "-i", "ecommerce-lakehouse-namenode-1",
                        "bash", "-ec", EXPORT, "savepoint-export", source_uri],
                       check=True, stdout=stream, timeout=180)
    restored = destination / directory.name
    restored.mkdir()
    with tarfile.open(archive, "r:") as contents:
        if any(not (entry.isdir() or entry.isfile()) for entry in contents.getmembers()):
            raise RuntimeError("Unexpected non-regular member in the Savepoint archive")
        contents.extractall(restored, filter="data")
    if not (restored / "_metadata").is_file():
        raise RuntimeError("The archived Savepoint has no metadata")
    files = {file.relative_to(restored).as_posix(): checksum(file)
             for file in sorted(restored.rglob("*")) if file.is_file()}
    return {"path": str(archive.relative_to(ROOT)), "bytes": archive.stat().st_size,
            "sha256": checksum(archive), "files": files,
            "target_uri": f"file:///recovery-state/{run_id}/{directory.name}"}


def drill(run_id, report_path=None, *, recovery=None):
    if not re.fullmatch(r"[a-z][a-z0-9]{1,18}", run_id):
        raise ValueError("Use a short lowercase run identifier")
    if not os.environ["MYSQL_DATABASE"].endswith("_test") or not os.environ["DORIS_DATABASE"].endswith("_test"):
        raise ValueError("Compatibility drill requires dedicated _test service databases")
    namespace = "compat_" + run_id
    cdc_table = namespace + ".line_change"
    total_table = namespace + ".line_total"
    restore_steps = ("restore_cdc", "restore_aggregate") if recovery else ("restore",)
    job_names = {kind: f"compat:{run_id}:{kind}" for kind in ("cdc", "aggregate", "doris", *restore_steps)}
    flink = Flink()

    def available(client):
        try:
            jobs = client.overview()
            client.run(["SHOW CATALOGS"])
            return jobs
        except (OSError, FlinkError):
            return None

    existing = wait_for(lambda: available(flink), "Flink REST and SQL Gateway did not become ready", 120)
    target = recovery or flink
    if recovery:
        if target.jobs.rstrip("/") == flink.jobs.rstrip("/") or target.gateway.rstrip("/") == flink.gateway.rstrip("/"):
            raise ValueError("Recovery requires a separate Flink REST and SQL Gateway")
        existing += wait_for(lambda: available(target), "Recovery Flink REST and SQL Gateway did not become ready", 120)
        source_workers = {row["id"] for row in request(flink.jobs, "/taskmanagers")["taskmanagers"]}
        target_workers = {row["id"] for row in request(target.jobs, "/taskmanagers")["taskmanagers"]}
        if not target_workers or source_workers & target_workers:
            raise RuntimeError("Recovery TaskManagers are unavailable or shared with the source")
    if set(job_names.values()) & {job["name"] for job in existing}:
        raise ValueError("Use a fresh run identifier")
    mysql = admin(os.getenv("MYSQL_HOST", "127.0.0.1"), os.getenv("MYSQL_PORT", "3306"),
                  "root", os.environ["MYSQL_ROOT_PASSWORD"])
    doris = admin(os.environ["DORIS_HOST"], os.getenv("DORIS_PORT", "9030"),
                  os.environ["DORIS_ADMIN_USER"], os.environ["DORIS_ADMIN_PASSWORD"])
    fields = {"line_id": "INT", "amount": "DECIMAL(18,2)"}
    total_fields = {"bucket_id": "INT", "amount": "DECIMAL(38,2)", "line_count": "BIGINT"}
    lake = warehouse.catalog()
    streaming = lake + warehouse.streaming() + ["SET 'table.exec.sink.upsert-materialize' = 'NONE'"]
    if recovery:
        streaming += ["SET 'execution.checkpointing.interval' = '15 s'",
                      "SET 'execution.checkpointing.min-pause' = '5 s'"]
    report = {"namespace": namespace, "jobs": {}, "observations": []}
    if recovery:
        report["cluster_workers"] = {"source": sorted(source_workers), "recovery": sorted(target_workers)}
    active = []

    def record(status):
        report["status"] = status
        if report_path:
            report_path.parent.mkdir(parents=True, exist_ok=True)
            report_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")

    def launch(kind, statements, savepoint=None, *, client=flink):
        name = job_names[kind]
        result = client.run(statements, name, savepoint)
        job_id = result["job_id"]
        if not job_id:
            raise RuntimeError(f"Job ID missing for {name}")
        active.append((client, job_id))
        report["jobs"][kind] = job_id
        record("RUNNING")
        return job_id

    with mysql, doris, mysql.cursor() as source, doris.cursor() as serving:
        source.execute(f"CREATE DATABASE {namespace}")
        source.execute(f"CREATE TABLE {cdc_table} (line_id INT NOT NULL PRIMARY KEY,amount DECIMAL(18,2))")
        source.execute(f"GRANT SELECT, SHOW VIEW ON {namespace}.* TO %s@'%%'", (os.environ["CDC_USER"],))
        serving.execute(f"CREATE DATABASE {namespace}")
        serving.execute(f"""CREATE TABLE {total_table} (bucket_id INT NOT NULL,amount DECIMAL(38,2),line_count BIGINT)
                        UNIQUE KEY(bucket_id) DISTRIBUTED BY HASH(bucket_id) BUCKETS 1
                        PROPERTIES ("replication_num"="1","enable_unique_key_merge_on_write"="true")""")
        serving.execute(f"GRANT LOAD_PRIV, SELECT_PRIV ON internal.{namespace}.* TO %s@'%%'",
                        (os.environ["DORIS_LOAD_USER"],))
        flink.run(lake + [f"CREATE DATABASE {namespace}",
                          warehouse.paimon(cdc_table, fields, ["line_id"], "input"),
                          warehouse.paimon(total_table, total_fields, ["bucket_id"], "lookup")])
        start_server_id = 10000 + int(hashlib.sha256(run_id.encode()).hexdigest()[:4], 16) * 16
        cdc_options = warehouse.options({
            "connector": "mysql-cdc", "hostname": os.environ["CDC_HOST"], "port": os.getenv("CDC_PORT", "3306"),
            "username": os.environ["CDC_USER"], "password": os.environ["CDC_PASSWORD"],
            "database-name": namespace, "table-name": "line_change",
            "server-id": f"{start_server_id}-{start_server_id+15}",
            "server-time-zone": "UTC", "scan.startup.mode": "initial",
        })
        cdc = streaming + [
            f"CREATE TEMPORARY TABLE cdc_line ({warehouse.key_columns(fields, ['line_id'])}) WITH ({cdc_options})",
            f"INSERT INTO {cdc_table} SELECT line_id,amount FROM cdc_line",
        ]
        aggregate = streaming + [f"""INSERT INTO {total_table}
            SELECT bucket_id,SUM(amount),COUNT(*) FROM (SELECT 1 AS bucket_id,amount FROM {cdc_table})
            GROUP BY bucket_id"""]
        sink = {"connector": "doris", "fenodes": os.environ["DORIS_LOAD_ENDPOINT"],
                "username": os.environ["DORIS_LOAD_USER"], "password": os.environ["DORIS_LOAD_PASSWORD"],
                "table.identifier": total_table, "sink.enable-2pc": "true", "sink.enable-delete": "true",
                "sink.label-prefix": namespace, "sink.properties.format": "json", "sink.properties.read_json_by_line": "true"}
        if os.getenv("DORIS_BE_ENDPOINT"):
            sink.update({"benodes": os.environ["DORIS_BE_ENDPOINT"], "auto-redirect": "false"})
        try:
            source.execute(f"INSERT INTO {cdc_table} VALUES (1,25.30)")
            source_job = launch("cdc", cdc)
            aggregate_job = launch("aggregate", aggregate)
            launch("doris", streaming + [
                f"CREATE TEMPORARY TABLE doris_total ({warehouse.key_columns(total_fields, ['bucket_id'])}) "
                + f"WITH ({warehouse.options(sink)})",
                f"INSERT INTO doris_total SELECT bucket_id,amount,line_count FROM {total_table}",
            ])
            external = warehouse.identifier(os.environ["DORIS_EXTERNAL_CATALOG"])
            serving.execute(f"REFRESH CATALOG {external}")

            def check(step, amount):
                expected = () if amount is None else ((Decimal(amount), 1),)

                def observed():
                    serving.execute(f"SELECT amount,line_count FROM {total_table} WHERE bucket_id=1")
                    if serving.fetchall() != expected:
                        return None
                    serving.execute(f"REFRESH TABLE {external}.{total_table}")
                    serving.execute(f"SELECT amount,line_count FROM {external}.{total_table} WHERE bucket_id=1")
                    return True if serving.fetchall() == expected else None

                wait_for(observed, f"Mismatch in Doris and Paimon during {step}")
                report["observations"].append({"step": step, "amount": amount, "line_count": int(amount is not None)})
                record("RUNNING")

            check("insert", "25.30")
            source.execute(f"UPDATE {cdc_table} SET amount=31.90 WHERE line_id=1")
            check("update", "31.90")
            savepoint = flink.stop(source_job, os.environ["SAVEPOINT_URI"], format_type="CANONICAL") if recovery else (
                flink.stop(source_job, os.environ["SAVEPOINT_URI"]))
            report["savepoint_uri"] = savepoint
            record("RUNNING")
            wait_for(lambda: True if flink.status(source_job)["state"] in control.TERMINAL else None,
                     "Source still scheduled after stop", 60)
            restored_jobs = {}
            if recovery:
                aggregate_savepoint = flink.stop(aggregate_job, os.environ["SAVEPOINT_URI"], format_type="CANONICAL")
                wait_for(lambda: True if flink.status(aggregate_job)["state"] in control.TERMINAL else None,
                         "Source aggregate still scheduled after stop", 60)
                report["archives"] = {"cdc": archive_savepoint(run_id, savepoint),
                                      "aggregate": archive_savepoint(run_id, aggregate_savepoint)}
                report["aggregate_savepoint_uri"] = aggregate_savepoint
                record("RUNNING")
            source.execute(f"DELETE FROM {cdc_table} WHERE line_id=1")
            if not recovery:
                launch("restore", cdc, savepoint)
            else:
                local_checkpoint = f"SET 'state.checkpoints.dir' = 'file:///recovery-state/{run_id}/checkpoints'"
                for kind, statements in (("aggregate", aggregate), ("cdc", cdc)):
                    uri = report["archives"][kind]["target_uri"]
                    job = launch(f"restore_{kind}", [*statements[:-1], local_checkpoint, statements[-1]], uri, client=target)
                    restored_jobs[kind] = (job, uri)
            check("delete_after_restore", None)
            if recovery:
                source.execute(f"INSERT INTO {cdc_table} VALUES (2,7.75)")
                check("insert_after_restore", "7.75")
                def state_evidence():
                    results = {}
                    for kind, (job, uri) in restored_jobs.items():
                        latest = target.checkpoints(job)["latest"]
                        restored, completed = latest.get("restored") or {}, latest.get("completed") or {}
                        restored_uri = urlsplit(restored.get("external_path") or "")
                        checkpoint = urlsplit(completed.get("external_path") or "")
                        if (restored_uri != urlsplit(uri) or checkpoint.scheme != "file" or checkpoint.netloc
                                or not checkpoint.path.startswith(f"/recovery-state/{run_id}/checkpoints/")
                                or target.status(job)["state"] != "RUNNING"):
                            return None
                        results[kind] = {"restored": restored, "completed": completed}
                    return results

                report["target_state"] = wait_for(state_evidence, "Expected archived Savepoints and new local Checkpoints", 90)
                migrated = {job for job, _ in restored_jobs.values()}
                if migrated & {row["jid"] for row in flink.overview()}:
                    raise RuntimeError("Recovery job was submitted to the source cluster")
        except Exception as error:
            report["failed_at"] = type(error).__name__
            record("FAILED")
            raise
        finally:
            for client, job_id in reversed(active):
                try:
                    if client.status(job_id)["state"] not in control.TERMINAL:
                        client.cancel(job_id)
                except (OSError, FlinkError) as error:
                    report.setdefault("cleanup_errors", {})[job_id] = type(error).__name__
                    record(report["status"])
    if recovery and report.get("cleanup_errors"):
        record("FAILED")
        raise RuntimeError("Recovery drill jobs did not shut down cleanly")
    record("PASS")
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_id")
    parser.add_argument("--report", type=Path)
    parser.add_argument("--recovery-gateway")
    parser.add_argument("--recovery-rest")
    args = parser.parse_args()
    if bool(args.recovery_gateway) != bool(args.recovery_rest):
        parser.error("Set both recovery endpoints")
    if args.recovery_gateway and (not args.report or args.report.exists()):
        parser.error("Recovery requires a new evidence file")
    recovery = Flink(gateway=args.recovery_gateway, jobs=args.recovery_rest) if args.recovery_gateway else None
    print(json.dumps(drill(args.run_id, args.report, recovery=recovery), indent=2))
