"""Restore an OpenMetadata database archive and verify its rebuilt search documents."""
import argparse
import hashlib
import json
import os
import re
import subprocess
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from .hms_backup import CATALOGS, count_objects, native
from .openmetadata_access import ENDPOINT, login
from .source import ROOT


SEARCH_ENTITIES = {
    "tables": "table",
    "pipelines": "pipeline",
    "glossary_terms": "glossaryTerm",
    "quality_cases": "testCase",
}


def search_state(container, entities):
    hits_by_type = {}
    for name, (alias, expected) in entities.items():
        if not expected:
            hits_by_type[name] = {"expected": 0, "indexed": 0, "missing_ids": []}
            continue
        payload = json.dumps({"size": len(expected), "_source": False, "query": {"ids": {"values": sorted(expected)}}})
        result = native(container, 'exec curl -sS -H "Content-Type: application/json" -d @- '
                                   '"http://localhost:9200/$1/_search"', alias, content=payload.encode())
        data = json.loads(result)
        if data.get("status") == 404:
            ids = set()
        else:
            ids = {row["_id"] for row in data["hits"]["hits"]}
        hits_by_type[name] = {"expected": len(expected), "indexed": len(ids), "missing_ids": sorted(expected - ids)}
    return hits_by_type


def restore(run_id, artifact, archive_report, compose_path, output):
    evidence = json.loads(archive_report.read_text(encoding="utf-8-sig"))
    dump = artifact.read_bytes()
    digest = hashlib.sha256(dump).hexdigest()
    if not dump.startswith(b"PGDMP") or digest != evidence["sha256"]:
        raise ValueError("Database archive differs from the recorded SHA-256")
    project = "ecommerce-om-restore-" + run_id
    administrator = (os.environ["OPENMETADATA_RESTORE_ADMIN_EMAIL"], os.environ["OPENMETADATA_RESTORE_ADMIN_PASSWORD"])
    db, search = project + "-db", project + "-search"
    _, database, tables = CATALOGS["openmetadata"]
    compose = ["docker", "--context", "default", "compose", "-p", project, "-f", str(compose_path),
               "-f", str(ROOT / "infra/compose.openmetadata-restore.yaml")]
    environment = {**os.environ, "OM_RESTORE_PREFIX": project, "OM_DATABASE": database}
    report = {"project": project, "archive_sha256": digest, "status": "RUNNING"}
    with output.open("x", encoding="utf-8") as stream:
        json.dump(report, stream, indent=2)

    existing = subprocess.check_output(["docker", "--context", "default", "ps", "-a", "--filter",
                                        f"label=com.docker.compose.project={project}", "--format", "{{.Names}}"],
                                       text=True)
    if existing.strip():
        raise ValueError("Use a new restore project identifier")

    def docker_compose(*args, timeout):
        subprocess.run([*compose, *args], env=environment, check=True, timeout=timeout,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    try:
        docker_compose("up", "-d", "--wait", "--wait-timeout", "240", "postgresql", "elasticsearch", timeout=270)
        native(db, 'exec pg_restore -U "$POSTGRES_USER" --exit-on-error --single-transaction -d "$1"',
               database, content=dump)
        restored = count_objects(db, database, tables)
        report["postgresql"] = restored
        if restored != evidence["restored"]:
            raise RuntimeError("Restored PostgreSQL counts differ from the backup evidence")
        entities = {}
        for name, alias in SEARCH_ENTITIES.items():
            sql = f'SELECT id FROM "{tables[name]}" WHERE COALESCE(json->>\'deleted\',\'false\')=\'false\''
            rows = native(db, 'exec psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$1" -At -c "$2"',
                          database, sql).decode().splitlines()
            entities[name] = (alias, set(rows))
        report["search_before"] = search_state(search, entities)
        if any(row["indexed"] for row in report["search_before"].values()):
            raise RuntimeError("The isolated search volume already contains archived entities")
        report["phase"] = "server_startup"
        docker_compose("up", "-d", "--wait", "--wait-timeout", "270", "openmetadata-server", timeout=300)
        report["phase"] = "login"
        token = login(*administrator)
        report["phase"] = "reindex"
        references = [{"id": identifier, "type": alias}
                      for alias, ids in entities.values() for identifier in sorted(ids)]
        for offset in range(0, len(references), 500):
            req = Request(ENDPOINT + "/search/reindexEntities?timeoutMinutes=5",
                          data=json.dumps(references[offset:offset + 500]).encode(),
                          headers={"Authorization": "Bearer " + token,
                                   "Content-Type": "application/json"}, method="POST")
            with urlopen(req, timeout=25) as response:
                report.setdefault("reindex_http", []).append(response.status)
        deadline = time.monotonic() + 300
        while time.monotonic() < deadline:
            try:
                report["search_after"] = search_state(search, entities)
            except subprocess.CalledProcessError:
                report["search_read_retries"] = report.get("search_read_retries", 0) + 1
                time.sleep(10)
                continue
            if not any(row["missing_ids"] for row in report["search_after"].values()):
                break
            time.sleep(10)
        else:
            raise RuntimeError("Native reindex did not restore every expected search document")
        report.update(status="PASS", phase="verified")
    except Exception as error:
        report.update(status="FAILED", error_type=type(error).__name__)
        if isinstance(error, HTTPError):
            report["error_http_status"] = error.code
        raise
    finally:
        try:
            docker_compose("stop", "--timeout", "30", timeout=75)
        finally:
            output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--archive-report", type=Path, required=True)
    parser.add_argument("--upstream-compose", type=Path, default=ROOT / "local-state/openmetadata/docker-compose-postgres.yml")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z][a-z0-9]{2,23}", args.run_id):
        parser.error("Use a new lowercase alphanumeric restore ID")
    result = restore(args.run_id, args.archive, args.archive_report, args.upstream_compose, args.output)
    print(json.dumps(result, indent=2))
