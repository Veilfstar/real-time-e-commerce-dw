"""Publish workflow definitions through DolphinScheduler's official Python Gateway."""
import argparse
import json
import os
import re
from datetime import date, datetime, timezone

from ecommerce import backfill
from ecommerce.deploy import jobs


READ_ONLY_RUNS = ("WF07_semantic_release", "WF08_lakehouse_maintenance", "WF11_serve_verify")


def existing_workflow(**options):
    from pydolphinscheduler.core.workflow import Workflow
    from pydolphinscheduler.models.project import Project

    class ConfiguredWorkflow(Workflow):
        def _ensure_side_model_exists(self):
            # DolphinScheduler 3.2.2's createUser gateway also updates existing accounts.
            project = Project.get_project_by_name(self._user, self._project)
            if project.code is None:
                raise ValueError(f"DolphinScheduler project must be provisioned: {self._project}")

    return ConfiguredWorkflow(**options)


def worker_command(command):
    return ('set -eu\n'
            'cd "${ECOMMERCE_ROOT:-/opt/ecommerce}"\n'
            'set -a\n'
            '. "${ECOMMERCE_ENV_FILE:-/opt/ecommerce-env/platform.env}"\n'
            'set +a\n'
            'export ECOMMERCE_BACKUP_DIR="${ECOMMERCE_BACKUP_DIR:-/var/backups/ecommerce}"\n'
            'export RELEASE_MANIFEST_DIR="${RELEASE_MANIFEST_DIR:-/opt/ecommerce-env/releases}"\n'
            f'exec "${{ECOMMERCE_PYTHON:-/opt/ecommerce-python/bin/python}}" -m {command}')


def definitions(batch, health_after=None):
    backfill_target = f" --target {backfill.TARGET_BY_BATCH[batch]}" if batch != "A" else ""
    replay_steps = [("import_trade", 'ecommerce.replay trade --run-id "${run_id}"', ())]
    if batch >= "B":
        replay_steps.append(("import_payments", 'ecommerce.replay B --run-id "${run_id}"', ("import_trade",)))
    if batch >= "C":
        replay_steps.append(("import_review_and_geography", 'ecommerce.replay C --run-id "${run_id}"',
                             ("import_payments",)))
    replay_steps.append(("reconcile_boundary",
                         f'ecommerce.boundaries --batch {batch} --run-id "${{run_id}}" --wait-seconds 300',
                         (replay_steps[-1][0],)))
    reconciliation = "ecommerce.acceptance doris" if batch == "A" else f"ecommerce.acceptance extensions --batch {batch}"
    excluded_health_jobs = set(jobs(health_after)) if health_after else set()
    return {
        "WF01_release": (
            ("verify_approval", f'ecommerce.release --batch {batch} --verify-sha "${{release}}"', ()),
            ("lake_ddl", f"ecommerce.control init-lake --batch {batch}", ("verify_approval",)),
            ("doris_ddl", f"ecommerce.deploy doris-init --batch {batch}", ("lake_ddl",)),
            ("explain_jobs", f"ecommerce.release --batch {batch} --compile", ("doris_ddl",)),
            ("submit", f'ecommerce.deploy start --batch {batch} ' '--release "${release}" --request "${run_id}"',
             ("explain_jobs",)),
        ),
        "WF02_dimension_init": (
            ("import_dimensions", 'ecommerce.replay dimensions --run-id "${run_id}"', ()),
        ),
        "WF03_replay": tuple(replay_steps),
        "WF04_stream_health": tuple(
            (key, f"scheduler.task health {key}", ())
            for key in jobs(batch) if key not in {"dim_date", "dim_geography"} and key not in excluded_health_jobs
        ),
        "WF05_quality_daily": (
            ("scan", 'ecommerce.quality --record --run-id "${run_id}" --boundary "${boundary_id}" '
             f'--batch {batch}', ()),
            ("publish", 'ecommerce.quality --publish --run-id "${run_id}"', ("scan",)),
            ("quality_gate", f'ecommerce.quality --gate --require-reconciled --batch {batch} --run-id "${{run_id}}"',
             ("publish",)),
        ),
        "WF06_metadata_lineage": (
            ("publish", f"ecommerce.metadata --bootstrap --batch {batch}", ()),
            ("publish_glossary", "ecommerce.metadata --glossary", ("publish",)),
            ("publish_flink_runs", f"ecommerce.metadata --flink-runs --batch {batch}", ("publish",)),
        ),
        "WF07_semantic_release": (("metric_regression", "ecommerce.metric_regression", ()),),
        "WF08_lakehouse_maintenance": (
            ("inspection", "ecommerce.maintenance dws.dws_trade_amount_1d", ()),
        ),
        "WF09_backfill": (
            ("stage", 'ecommerce.backfill --run-id "${run_id}" --start "${date_start}" '
             '--end-exclusive "${date_end}" --snapshot-id "${snapshot_id}"' + backfill_target, ()),
        ),
        "WF10_backup_restore": (
            ("backup_registry", 'ecommerce.backup "$ECOMMERCE_BACKUP_DIR/${run_id}.sql"', ()),
            ("verify_backup", 'ecommerce.backup "$ECOMMERCE_BACKUP_DIR/${run_id}.sql" --verify', ("backup_registry",)),
        ),
        "WF11_serve_verify": (
            ("reconcile_doris", "ecommerce.acceptance doris", ()),
            ("query_dashboards", "ecommerce.superset_assets --verify", ("reconcile_doris",)),
        ),
        "WF12_stop_restore": (
            ("stop", 'ecommerce.control stop-savepoint "${job_key}" --release "${release}"', ()),
            ("restore", 'ecommerce.control restore "${job_key}" --release "${release}" --request-id "${run_id}"',
             ("stop",)),
            ("health", 'scheduler.task health "${job_key}"', ("restore",)),
            ("reconcile", reconciliation, ("health",)),
        ),
    }


def submit(selected, batch, trigger=False, cron=None, schedule_end=None, parameters=None, health_after=None,
           release_check=False, publish_quality=False, backfill_target=None, backfill_inputs=None):
    from pydolphinscheduler.tasks.shell import Shell

    warning_group = int(os.getenv("DS_WARNING_GROUP_ID", "0"))
    if backfill_target:
        inputs = backfill.snapshot_set(backfill_target, source_snapshots=backfill_inputs)
        if list(selected) != ["WF09_backfill"] or backfill.MODELS[backfill_target].batch != batch:
            raise ValueError("Select the matching backfill workflow batch")
    for workflow in selected:
        steps = definitions(batch, health_after)[workflow]
        name = workflow if batch == "A" else f"{workflow}_{batch}"
        if backfill_target:
            name += "_" + backfill.MODELS[backfill_target].name
            snapshots = " ".join(f"--input-snapshot {asset}={version}" for asset, version in inputs.items())
            command = ('ecommerce.backfill --run-id "${run_id}" --start "${date_start}" '
                       '--end-exclusive "${date_end}" '
                       f"--target {backfill_target} {snapshots}")
            steps = (("stage", command, ()),)
        if health_after:
            name += f"_after_{health_after}"
        if release_check:
            name += "_rehearsal"
            approval = steps[0][1] + " --rehearsal"
            steps = (("verify_approval", approval, ()),
                     ("explain_jobs", f"ecommerce.release --batch {batch} --compile", ("verify_approval",)))
        if publish_quality:
            name += "_publish"
            commands = {key: command for key, command, _ in steps}
            steps = (("quality_gate", commands["quality_gate"], ()),
                     ("publish", commands["publish"], ("quality_gate",)))
        with existing_workflow(
            name=name,
            project=os.environ["DS_PROJECT"], tenant=os.environ["DS_TENANT"], timezone="UTC",
            user=os.environ["DS_USER"], release_state="online" if trigger or cron else "offline",
            schedule=cron, online_schedule=bool(cron), end_time=schedule_end,
            start_time=datetime.now(timezone.utc).replace(tzinfo=None) if cron else None,
            execution_type="SERIAL_WAIT", warning_type="FAILURE" if warning_group else "NONE",
            warning_group_id=warning_group,
            param={"release": "", "run_id": "", "boundary_id": "", "job_key": "",
                   "date_start": "", "date_end": "", "snapshot_id": "", **(parameters or {})},
        ) as process:
            tasks = {}
            for key, command, upstream in steps:
                tasks[key] = Shell(name=key, command=worker_command(command),
                                   fail_retry_times=int(workflow in READ_ONLY_RUNS))
                for parent in upstream:
                    tasks[parent] >> tasks[key]
            code = process.submit()
            if trigger:
                process.start()
            result = {"workflow": workflow, "code": code, "triggered": trigger}
            if cron:
                result["utc_cron"] = cron
            print(json.dumps(result), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch", choices=("A", "B", "C"), default="A")
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--submit", action="store_true")
    action.add_argument("--run-read-only", choices=READ_ONLY_RUNS, metavar="WORKFLOW")
    action.add_argument("--schedule-read-only", choices=READ_ONLY_RUNS, metavar="WORKFLOW")
    action.add_argument("--stage-backfill", action="store_true", help="Trigger WF09 with a fixed snapshot and date range")
    action.add_argument("--run-control-backup", action="store_true", help="Trigger WF10 control database backup and checksum verification")
    action.add_argument("--run-dimensions", action="store_true", help="Trigger WF02 for an original replay identity")
    action.add_argument("--run-replay", action="store_true", help="Trigger WF03 and record a reconciled input boundary")
    action.add_argument("--run-quality", action="store_true", help="Trigger WF05 quality scan, publication and gate")
    action.add_argument("--publish-quality", action="store_true",
                        help="Validate and publish an existing reconciled quality run through WF05")
    action.add_argument("--run-metadata", action="store_true", help="Trigger WF06 catalog, lineage and glossary sync")
    action.add_argument("--run-stop-restore", action="store_true", help="Trigger WF12 for one registered streaming job")
    action.add_argument("--run-stream-health", action="store_true", help="Trigger WF04 stream and checkpoint checks")
    action.add_argument("--run-release", action="store_true", help="Trigger WF01 using an approved manifest hash")
    action.add_argument("--check-release", action="store_true", help="Verify and compile without deployment")
    action.add_argument("--run-serving", action="store_true")
    parser.add_argument("--cron", help="Seven-field Quartz cron in UTC")
    parser.add_argument("--schedule-end-utc", type=datetime.fromisoformat)
    parser.add_argument("--run-id")
    parser.add_argument("--boundary-id")
    parser.add_argument("--job-key")
    parser.add_argument("--release")
    parser.add_argument("--after", choices=("A", "B"), help="Check the extension jobs after a materialized batch")
    parser.add_argument("--date-start", type=date.fromisoformat)
    parser.add_argument("--date-end-exclusive", type=date.fromisoformat)
    parser.add_argument("--snapshot-id", type=int)
    parser.add_argument("--backfill-target", choices=backfill.TARGETS)
    parser.add_argument("--input-snapshot", action="append", default=[])
    parser.add_argument("--workflow", action="append")
    args = parser.parse_args()
    available = definitions(args.batch)
    selected = args.workflow or list(available)
    if set(selected) - available.keys():
        parser.error("Unknown workflow")
    if not args.schedule_read_only and (args.cron or args.schedule_end_utc):
        parser.error("Cron and end time require --schedule-read-only")
    if not args.stage_backfill and any(value is not None for value in
                                      (args.date_start, args.date_end_exclusive, args.snapshot_id,
                                       args.backfill_target, args.input_snapshot or None)):
        parser.error("Date and snapshot parameters require --stage-backfill")
    run_actions = (args.stage_backfill, args.run_control_backup, args.run_dimensions, args.run_replay, args.run_quality,
                   args.publish_quality,
                   args.run_stop_restore, args.run_release, args.check_release)
    if args.run_id is not None and not any(run_actions):
        parser.error("Run ID requires a parameterized workflow trigger")
    if args.boundary_id is not None and not args.run_quality:
        parser.error("Boundary ID requires --run-quality")
    if args.job_key and not args.run_stop_restore:
        parser.error("Job key requires --run-stop-restore")
    if args.release and not (args.run_stop_restore or args.run_release or args.check_release):
        parser.error("Release requires WF01 or WF12")
    if args.after and (not args.run_stream_health or args.after >= args.batch):
        parser.error("--after requires WF04 with an earlier materialized batch")
    if args.run_serving:
        if args.workflow and selected != ["WF11_serve_verify"]:
            parser.error("--run-serving applies only to WF11_serve_verify")
        submit(["WF11_serve_verify"], args.batch, trigger=True)
    elif args.run_read_only:
        if args.workflow or args.batch != "A":
            parser.error("--run-read-only selects one A-batch workflow")
        submit([args.run_read_only], args.batch, trigger=True)
    elif args.schedule_read_only:
        if args.workflow or args.batch != "A" or not args.cron:
            parser.error("--schedule-read-only selects one A-batch workflow and requires --cron")
        end = args.schedule_end_utc
        if end is not None and (end.tzinfo or end <= datetime.now(timezone.utc).replace(tzinfo=None)):
            parser.error("Schedule end must be a future UTC time without an offset")
        submit([args.schedule_read_only], args.batch, cron=args.cron, schedule_end=end)
    elif args.stage_backfill:
        if (args.workflow or not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", args.run_id or "")
                or not args.date_start or not args.date_end_exclusive or args.date_start >= args.date_end_exclusive):
            parser.error("WF09 requires a run ID and an increasing date interval")
        try:
            target = args.backfill_target or backfill.TARGET_BY_BATCH[args.batch]
            if backfill.MODELS[target].batch != args.batch:
                raise ValueError("The target belongs to a different batch")
            if args.input_snapshot and not args.backfill_target:
                raise ValueError("Name the target when supplying explicit source snapshots")
            snapshots = backfill.snapshot_set(target, args.snapshot_id, backfill.snapshot_arguments(args.input_snapshot))
        except ValueError as error:
            parser.error(str(error))
        submit(["WF09_backfill"], args.batch, trigger=True, parameters={
            "run_id": args.run_id, "date_start": args.date_start.isoformat(),
            "date_end": args.date_end_exclusive.isoformat(), "snapshot_id": str(next(iter(snapshots.values()))),
        }, backfill_target=args.backfill_target, backfill_inputs=snapshots if args.backfill_target else None)
    elif args.run_control_backup:
        if args.workflow or args.batch != "A" or not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", args.run_id or ""):
            parser.error("WF10 requires a run ID")
        submit(["WF10_backup_restore"], args.batch, trigger=True, parameters={"run_id": args.run_id})
    elif args.run_metadata:
        if args.workflow:
            parser.error("--run-metadata selects WF06")
        submit(["WF06_metadata_lineage"], args.batch, trigger=True)
    elif args.run_stop_restore:
        if (args.workflow or args.job_key not in jobs(args.batch) or args.job_key in {"dim_date", "dim_geography"}
                or not re.fullmatch(r"[a-zA-Z0-9_.-]{1,64}", args.release or "")
                or not re.fullmatch(r"[a-zA-Z0-9_.-]{1,64}", args.run_id or "")):
            parser.error("WF12 requires a streaming job key, its release and a run ID")
        submit(["WF12_stop_restore"], args.batch, trigger=True, parameters={
            "run_id": args.run_id, "job_key": args.job_key, "release": args.release,
        })
    elif args.run_stream_health:
        if args.workflow:
            parser.error("--run-stream-health selects WF04")
        submit(["WF04_stream_health"], args.batch, trigger=True, health_after=args.after)
    elif args.run_release or args.check_release:
        if (args.workflow or not re.fullmatch(r"[a-f0-9]{64}", args.release or "")
                or not re.fullmatch(r"[a-zA-Z0-9_.-]{1,64}", args.run_id or "")):
            parser.error("WF01 requires a manifest SHA-256 and a valid run ID")
        submit(["WF01_release"], args.batch, trigger=True,
               parameters={"release": args.release, "run_id": args.run_id}, release_check=args.check_release)
    elif args.run_dimensions or args.run_replay or args.run_quality or args.publish_quality:
        if args.workflow or not re.fullmatch(r"[a-zA-Z0-9_.-]{1,64}", args.run_id or ""):
            parser.error("A valid run ID is required")
        parameters = {"run_id": args.run_id}
        if args.run_quality:
            if not re.fullmatch(r"[a-f0-9]{64}", args.boundary_id or ""):
                parser.error("WF05 requires the recorded SHA-256 boundary ID")
            parameters["boundary_id"] = args.boundary_id
        workflow = "WF02_dimension_init" if args.run_dimensions else "WF03_replay" if args.run_replay else "WF05_quality_daily"
        submit([workflow], args.batch, trigger=True, parameters=parameters, publish_quality=args.publish_quality)
    elif args.submit:
        submit(selected, args.batch)
    else:
        print(json.dumps({key: available[key] for key in selected}, indent=2))
