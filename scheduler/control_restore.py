"""Run DolphinScheduler gates over two isolated control registry restores."""
import argparse
import json
import os
import re

from ecommerce.control_inventory import restored_database
from .workflows import existing_workflow, worker_command


def run(run_id, historical, current, batch, after, *, reject_stale=False, serving=None):
    from pydolphinscheduler.tasks.shell import Shell

    if not re.fullmatch(r"[a-z][a-z0-9_]{2,27}", run_id):
        raise ValueError("Use a fresh lowercase rehearsal identifier")
    if not os.environ.get("MYSQL_DATABASE", "").endswith("_test"):
        raise ValueError("Use the local test platform configuration")
    historical, current = restored_database(historical), restored_database(current)
    if historical == current or after >= batch:
        raise ValueError("Use distinct restores and an earlier materialized batch")
    if serving:
        serving = tuple(restored_database(value) for value in serving)
    name = f"DR_control_registry_{run_id}"
    command = f"--batch {batch} --after {after} --expect"
    with existing_workflow(name=name, project=os.environ["DS_PROJECT"], tenant=os.environ["DS_TENANT"],
                           user=os.environ["DS_USER"], timezone="UTC", execution_type="SERIAL_WAIT",
                           release_state="online", warning_type="NONE") as process:
        expectation = "HEALTHY" if reject_stale else "STALE"
        historical_check = Shell(name="audit_historical_registry", command=worker_command(
            f"ecommerce.control_inventory {historical} {command} {expectation}"))
        current_check = Shell(name="verify_recovered_registry", command=worker_command(
            f"ecommerce.control_inventory {current} {command} HEALTHY"))
        historical_check >> current_check
        if serving:
            database, catalog = serving
            serving_check = Shell(name="verify_recovered_serving", command=worker_command(
                f"ecommerce.acceptance extensions --batch {batch} --database {database} --external-catalog {catalog}"))
            current_check >> serving_check
        code = process.submit()
        process.start()
    return {"workflow": name, "code": code, "expected_workflow_state": "FAILURE" if reject_stale else "SUCCESS"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_id")
    parser.add_argument("--historical", required=True, type=restored_database)
    parser.add_argument("--current", required=True, type=restored_database)
    parser.add_argument("--batch", choices=("B", "C"), default="C")
    parser.add_argument("--after", choices=("A", "B"), default="A")
    parser.add_argument("--serving", nargs=2, metavar=("RESTORED_DORIS_DATABASE", "RESTORED_PAIMON_CATALOG"),
                        type=restored_database)
    parser.add_argument("--reject-stale", action="store_true")
    args = parser.parse_args()
    print(json.dumps(run(args.run_id, args.historical, args.current, args.batch, args.after,
                         reject_stale=args.reject_stale, serving=args.serving)))


if __name__ == "__main__":
    main()
