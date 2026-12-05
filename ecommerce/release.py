"""Validate contract references and compile registered jobs against Flink SQL Gateway."""
import argparse
import hashlib
import json
import os
import re
import subprocess
from pathlib import Path

from . import control, deploy, semantic
from .dinky_verify import sql_text
from .flink import Flink, FlinkError
from .metadata import FIELD_EDGES, graph
from .model import MODELS
from .source import ROOT, TABLES, checksum
from .warehouse import ADS_VIEWS, flink_fields


def contracts(batch):
    assets = {ref: set(model.columns) for ref, model in MODELS.items() if model.batch <= batch}
    assets.update({"ods." + spec["asset"]: set(flink_fields(name))
                   for name, spec in TABLES.items() if spec["batch"] <= batch})
    for (source, target), mapping in FIELD_EDGES.items():
        if target not in assets:
            continue
        if source not in graph()[target] or not set(mapping) <= assets[target]:
            raise ValueError(f"Invalid lineage for {source} to {target}")
        for columns in mapping.values():
            if not set(columns) <= assets[source]:
                raise ValueError(f"Unknown lineage fields in {source}")
    for ref, model in MODELS.items():
        if model.batch <= batch and not set(model.key) <= assets[ref]:
            raise ValueError(f"Invalid primary key for {ref}")
    for name, metric in semantic.METRICS.items():
        source = metric.relation
        if metric.batch > batch or source in ADS_VIEWS or source == "customer_period":
            continue
        if source not in assets or not {metric.date_field, *metric.dimensions} <= assets[source]:
            raise ValueError(f"Invalid metric grain for {name}")
    return list(deploy.topology(deploy.jobs(batch)))


def validate(batch, compile_sql=False):
    stages = contracts(batch)
    check_reviewed_sql(batch)
    compiled = []
    if compile_sql:
        flink = Flink()
        for key, (render, argument) in control.job_catalog(batch).items():
            statements = render(argument)
            try:
                with flink.session() as session:
                    for statement in statements[:-1]:
                        flink.sql(session, statement)
                    flink.sql(session, "EXPLAIN PLAN FOR " + statements[-1])
            except FlinkError as error:
                raise RuntimeError(f"{key} compilation failed: {error}") from None
            compiled.append(key)
    return {"batch": batch, "graph": stages, "compiled_jobs": compiled}


def manifest(batch, artifact, approved_by, rehearsal=False):
    if not approved_by.strip():
        raise ValueError("Approval name required")
    head = subprocess.run(["git", "rev-parse", "--verify", "HEAD"], cwd=ROOT, capture_output=True, text=True)
    commit = head.stdout.strip()
    if head.returncode or not re.fullmatch(r"[a-f0-9]{40,64}", commit):
        raise ValueError("A committed Git revision is required for approval")
    if subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT, text=True).strip():
        raise RuntimeError("Release requires a clean Git checkout")
    payload = validate(batch, compile_sql=True)
    payload.update(git_sha=commit, approved_by=approved_by, intent="rehearsal" if rehearsal else "release")
    payload["checksums"] = contract_checksums()
    canonical = (json.dumps(payload, sort_keys=True, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    with artifact.open("xb") as stream:
        stream.write(canonical)
    return {"sha256": hashlib.sha256(canonical).hexdigest(), "git_sha": commit}


def contract_checksums():
    paths = sorted([*ROOT.glob("ecommerce/*.py"), *ROOT.glob("scheduler/*.py"),
                    *ROOT.glob("source/dinky/*.sql"),
                    ROOT / "source/schema_contract.json", ROOT / "versions.lock.yaml"])
    return {path.relative_to(ROOT).as_posix(): checksum(path) for path in paths}


def check_reviewed_sql(batch):
    jobs = control.job_catalog(batch)
    all_jobs = control.job_catalog()
    for path in sorted(ROOT.glob("source/dinky/*.sql")):
        job = path.stem
        if job not in all_jobs:
            raise ValueError(f"Dinky SQL has no registered job: {job}")
        if job in jobs:
            render, argument = jobs[job]
            expected = sql_text(render(argument)[-1])
            if sql_text(path.read_text(encoding="utf-8")) != expected:
                raise ValueError(f"Reviewed Dinky SQL differs from the deployment statement: {job}")


def verify(batch, sha, job_key=None, rehearsal=False):
    if not re.fullmatch(r"[a-f0-9]{64}", sha):
        raise ValueError("An approved SHA-256 release manifest is required")
    directory = os.getenv("RELEASE_MANIFEST_DIR")
    if not directory:
        raise ValueError("Release manifest storage is not configured")
    path = Path(directory) / (sha + ".json")
    if not path.is_file():
        raise ValueError("Approved release manifest was not found")
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != sha:
        raise ValueError("Release manifest checksum differs from approval")
    payload = json.loads(raw)
    if payload.get("intent", "release") != ("rehearsal" if rehearsal else "release"):
        raise ValueError("Release manifest intent differs from the requested operation")
    if batch is None:
        batch = payload.get("batch")
    if (batch not in {"A", "B", "C"} or payload.get("batch") != batch or not str(payload.get("approved_by", "")).strip()
            or not re.fullmatch(r"[a-f0-9]{40,64}", payload.get("git_sha", ""))):
        raise ValueError("Release batch, approver or Git revision is invalid")
    if (payload.get("checksums") != contract_checksums()
            or payload.get("graph") != contracts(batch)
            or payload.get("compiled_jobs") != list(control.job_catalog(batch))):
        raise ValueError("Approved deployment contract differs from the current checkout")
    check_reviewed_sql(batch)
    if job_key is not None and job_key not in payload["compiled_jobs"]:
        raise ValueError("Release does not include the requested job")
    return {"sha256": sha, "batch": batch, "git_sha": payload["git_sha"], "approved_by": payload["approved_by"]}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch", choices=("A", "B", "C"), default="A")
    parser.add_argument("--compile", action="store_true")
    operation = parser.add_mutually_exclusive_group()
    operation.add_argument("--manifest", type=Path)
    operation.add_argument("--verify-sha")
    parser.add_argument("--approved-by", default="")
    parser.add_argument("--rehearsal", action="store_true", help="Use an artifact that cannot authorize deployment")
    args = parser.parse_args()
    if args.manifest:
        result = manifest(args.batch, args.manifest, args.approved_by, args.rehearsal)
    elif args.verify_sha:
        result = verify(args.batch, args.verify_sha, rehearsal=args.rehearsal)
    else:
        result = validate(args.batch, args.compile)
    print(json.dumps(result, indent=2))
