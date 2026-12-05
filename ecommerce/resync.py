"""Repopulate empty test serving tables from an existing reconciled Paimon data snapshot."""
import argparse
import json
import os

from . import control, warehouse
from .compatibility import admin
from .flink import Flink
from .model import MODELS


def restore_empty(names):
    db = warehouse.identifier(os.environ["DORIS_DATABASE"])
    catalog = warehouse.identifier(os.environ["DORIS_EXTERNAL_CATALOG"])
    if not db.endswith("_test"):
        raise ValueError("This recovery operation is restricted to a test serving database")
    flink = Flink()
    results = {}
    with control.connect() as registry, registry.cursor() as lock_cursor, admin(
        os.environ["DORIS_HOST"], os.getenv("DORIS_PORT", "9030"),
        os.environ["DORIS_ADMIN_USER"], os.environ["DORIS_ADMIN_PASSWORD"],
    ) as doris, doris.cursor() as cursor:
        for name in names:
            model = MODELS["dws." + name]
            key = "sync_" + name
            with control.lock(lock_cursor, key), control.lock(lock_cursor, "maintenance:" + model.ref):
                writers = (f"ecommerce:{key}:", f"ecommerce:{model.name}:")
                if any(job["name"].startswith(writers) and job["state"] not in control.TERMINAL
                       for job in flink.overview()):
                    raise RuntimeError(f"Active Paimon or serving writer for {name}")
                source, target = f"{catalog}.{model.ref}", f"{db}.{name}"
                cursor.execute(f"REFRESH TABLE {source}")
                cursor.execute(f"SELECT COUNT(*) FROM {source}")
                expected = cursor.fetchone()[0]
                cursor.execute(f"SELECT COUNT(*) FROM {target}")
                previous = cursor.fetchone()[0]
                if expected == 0 or previous != 0:
                    raise RuntimeError(f"Requires a populated source and empty destination: {name}")
                fields = ", ".join(model.columns)
                cursor.execute(f"INSERT INTO {target} ({fields}) SELECT {fields} FROM {source}")
                cursor.execute(f"SELECT COUNT(*) FROM {target}")
                actual = cursor.fetchone()[0]
                if actual != expected:
                    raise RuntimeError(f"Row reconciliation failed for {name}: {actual} != {expected}")
                results[name] = {"source_count": expected, "target_count": actual}
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tables", nargs="+",
                        choices=[model.name for model in MODELS.values() if model.layer == "dws"])
    args = parser.parse_args()
    print(json.dumps(restore_empty(args.tables), indent=2))
