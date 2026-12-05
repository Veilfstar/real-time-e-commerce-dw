"""Create verifiable control database backups and restore them into a drill database."""
import argparse
import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

from .source import checksum
from .warehouse import identifier


def inherit_mysql(password):
    return {**os.environ, "MYSQL_PWD": password}


def command(executable, user):
    return [executable, f"--host={os.getenv('MYSQL_HOST', '127.0.0.1')}",
            f"--port={int(os.getenv('MYSQL_PORT', '3306'))}", f"--user={user}", "--protocol=TCP"]


def backup(target):
    database = identifier(os.environ["CONTROL_DATABASE"])
    metadata = target.with_suffix(target.suffix + ".json")
    if target.exists() or metadata.exists():
        raise FileExistsError("Backup and report paths must be new")
    target.parent.mkdir(exist_ok=True, parents=True)
    with tempfile.TemporaryDirectory(dir=target.parent) as tmp:
        pending = Path(tmp) / target.name
        dump = shutil.which("mariadb-dump")
        vendor_args = [] if dump else ["--set-gtid-purged=OFF"]
        with pending.open("wb") as stream:
            subprocess.run(command(dump or "mysqldump", os.environ["CONTROL_USER"]) +
                           ["--single-transaction", "--skip-lock-tables", "--no-tablespaces",
                            "--skip-triggers", *vendor_args, database], stdout=stream, check=True,
                           env=inherit_mysql(os.environ["CONTROL_PASSWORD"]))
        report = {"database": database, "sha256": checksum(pending), "bytes": pending.stat().st_size}
        pending.replace(target)
        metadata.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    return report


def verify(source):
    report = json.loads(source.with_suffix(source.suffix + ".json").read_text(encoding="utf-8"))
    if report["sha256"] != checksum(source) or report["bytes"] != source.stat().st_size:
        raise ValueError("Backup size or checksum mismatch")
    return report


def restore(source, target, *, mysql_container=None):
    target = identifier(target)
    if not target.endswith("_restore"):
        raise ValueError("Restore target must be a new name ending in _restore")
    report = verify(source)
    user = os.environ["RESTORE_USER"]
    args = command("mysql", user)
    if mysql_container:
        args = ["docker", "--context", "default", "exec", "-i", "-e", "MYSQL_PWD", mysql_container,
                "mysql", "--host=127.0.0.1", f"--user={user}", "--protocol=TCP"]
    env = inherit_mysql(os.environ["RESTORE_PASSWORD"])
    subprocess.run(args + ["-e", f"CREATE DATABASE {target}"], check=True, env=env)
    with source.open("rb") as stream:
        subprocess.run(args + [target], stdin=stream, check=True, env=env)
    output = subprocess.run(args + ["-N", "-e", f"SHOW TABLES FROM {target}"], check=True, env=env,
                            capture_output=True, text=True)
    tables = output.stdout.splitlines()
    if not {"job_instance", "active_job", "operation_audit"} <= set(tables):
        raise RuntimeError("Control tables missing after restore")
    return {"target": target, "tables": tables, "sha256": report["sha256"]}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("file", type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--restore-to")
    mode.add_argument("--verify", action="store_true")
    parser.add_argument("--mysql-container", help="Use the named MySQL Docker container for an isolated restore")
    args = parser.parse_args()
    if args.mysql_container and not args.restore_to:
        parser.error("--mysql-container requires --restore-to")
    if args.restore_to:
        result = restore(args.file, args.restore_to, mysql_container=args.mysql_container)
    else:
        result = verify(args.file) if args.verify else backup(args.file)
    print(json.dumps(result, indent=2))
