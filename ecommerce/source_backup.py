"""Verify a native MySQL source backup in an isolated test restore database."""
import argparse
import json
import os
import subprocess
from pathlib import Path

from .source import TABLES, checksum
from .warehouse import identifier


NATIVE = ["docker", "--context", "default", "exec", "-i", "ecommerce-lakehouse-mysql-1", "sh", "-ec"]
AUTH = 'export MYSQL_PWD="$MYSQL_ROOT_PASSWORD"; exec '
MYSQL = AUTH + 'mysql -uroot --batch --skip-column-names "$@"'
DUMP = AUTH + ('mysqldump -uroot --single-transaction --skip-lock-tables --no-tablespaces '
               '--set-gtid-purged=OFF --hex-blob "$@"')


def mysql(*args, **kwargs):
    return subprocess.run([*NATIVE, MYSQL, "source-backup", *args], check=True, **kwargs)


def fingerprint(database):
    metrics = {table: f"COUNT(*) FROM {database}.{table}" for table in TABLES}
    metrics.update(item_centavos=f"SUM(price)*100 FROM {database}.order_items",
                   freight_centavos=f"SUM(freight_value)*100 FROM {database}.order_items",
                   payment_centavos=f"SUM(payment_value)*100 FROM {database}.order_payments",
                   replay_events=f"COUNT(*) FROM {database}.replay_event")
    statement = "SELECT " + ",".join(f"(SELECT {query})" for query in metrics.values())
    values = mysql("-e", statement, capture_output=True, text=True).stdout.strip().split("\t")
    return dict(zip(metrics, values, strict=True))


def rehearse(artifact, destination):
    source = identifier(os.environ["MYSQL_DATABASE"])
    destination = identifier(destination)
    if not source.endswith("_test") or not destination.endswith("_restore"):
        raise ValueError("The drill requires a test source and a new restore database")
    expected = fingerprint(source)
    with artifact.open("xb") as stream:
        subprocess.run([*NATIVE, DUMP, "source-backup", source], stdout=stream, check=True)
    size, digest = artifact.stat().st_size, checksum(artifact)
    if not size:
        raise RuntimeError("MySQL supplied an empty backup")
    mysql("-e", f"CREATE DATABASE {destination} CHARACTER SET utf8mb4")
    with artifact.open("rb") as stream:
        mysql(destination, stdin=stream)
    actual = fingerprint(destination)
    if actual != expected or fingerprint(source) != expected:
        raise RuntimeError("Source snapshot or restored results differ")
    return {"source": source, "restore_database": destination, "bytes": size, "sha256": digest,
            "source_fingerprint": expected, "restored_fingerprint": actual}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("artifact", type=Path)
    parser.add_argument("--restore-database", required=True)
    args = parser.parse_args()
    print(json.dumps(rehearse(args.artifact, args.restore_database), indent=2))
