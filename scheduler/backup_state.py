"""Run an offline, verified H2 backup of the project DolphinScheduler test instance."""
import argparse
import hashlib
import json
import subprocess
from pathlib import Path


DOCKER = ["docker", "--context", "default"]
SERVICE = "ecommerce-lakehouse-scheduler-acceptance"
IMAGE = "ecommerce-lakehouse-dolphinscheduler"
JAR = "/opt/dolphinscheduler/libs/master-server/h2-2.2.220.jar"
SPACE = "ecommerce-lakehouse_scheduler-state"
COUNTS = """SELECT COUNT(*) AS definitions,
    (SELECT COUNT(*) FROM t_ds_process_instance) AS workflow_instances,
    (SELECT COUNT(*) FROM t_ds_task_instance) AS task_instances FROM t_ds_process_definition"""


def h2(directory, tool, *options):
    return subprocess.check_output([*DOCKER, "run", "--rm", "--pull", "never", "--network", "none",
                                    "--mount", f"type=volume,src={SPACE},dst=/state,readonly", "--mount",
                                    f"type=bind,src={directory},dst=/backup", "--entrypoint", "/bin/sh", IMAGE,
                                    "-ec", 'jar=$1; shift; exec "$JAVA_HOME/bin/java" -Xmx128m -cp "$jar" "$@"',
                                    "backup-state", JAR, "org.h2.tools." + tool, *options], text=True)


def counts(directory, database):
    url = f"jdbc:h2:file:{database};MODE=MySQL;DATABASE_TO_LOWER=true;IFEXISTS=TRUE;ACCESS_MODE_DATA=r"
    output = h2(directory, "Shell", "-url", url, "-user", "sa", "-sql", COUNTS)
    for line in reversed(output.splitlines()):
        values = [value.strip() for value in line.split("|")]
        if len(values) == 3 and all(value.isdigit() for value in values):
            return dict(zip(("definitions", "workflow_instances", "task_instances"), map(int, values), strict=True))
    raise RuntimeError("Could not read native H2 catalog counts")


def rehearse(directory):
    directory = directory.resolve()
    directory.mkdir()
    before = subprocess.check_output([*DOCKER, "inspect", SERVICE, "--format", "{{.State.Status}}"], text=True).strip()
    if before not in {"running", "exited"}:
        raise RuntimeError("Unexpected DolphinScheduler container state")
    if before == "running":
        subprocess.run([*DOCKER, "stop", "--timeout", "25", SERVICE], check=True, stdout=subprocess.DEVNULL)
    try:
        original = counts(directory, "/state/dolphinscheduler")
        h2(directory, "Backup", "-file", "/backup/dolphinscheduler.zip", "-dir", "/state", "-db", "dolphinscheduler")
    finally:
        if before == "running":
            subprocess.run([*DOCKER, "start", SERVICE], check=True, stdout=subprocess.DEVNULL)
    h2(directory, "Restore", "-file", "/backup/dolphinscheduler.zip", "-dir", "/backup/restore", "-db", "dolphinscheduler")
    restored = counts(directory, "/backup/restore/dolphinscheduler")
    if restored != original:
        raise RuntimeError("Restored scheduler history differs from the source")
    backup = (directory / "dolphinscheduler.zip").read_bytes()
    return {"source": original, "restored": restored, "sha256": hashlib.sha256(backup).hexdigest(),
            "bytes": len(backup), "scheduler_restarted": before == "running"}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    print(json.dumps(rehearse(args.directory), indent=2))
