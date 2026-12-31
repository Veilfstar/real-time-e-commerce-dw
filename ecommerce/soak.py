"""Concurrent, isolated order and item streams with a common acceptance report."""
import argparse
import json
import re
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor, wait
from datetime import datetime, timezone
from pathlib import Path

from .replay_latency import acceptance_issues
from .flink import Flink, request


WORKLOADS = ("orders", "order_items")


def background(flink):
    active = [job for job in flink.overview()
              if job["name"].startswith("ecommerce:") and job["state"] == "RUNNING"]

    def sample(job):
        counts = flink.checkpoints(job["jid"])["counts"]
        return job["jid"], {"key": job["name"].split(":")[1], "completed": counts["completed"],
                            "failed": counts["failed"], "restored": counts["restored"]}

    with ThreadPoolExecutor(max_workers=4) as pool:
        return dict(pool.map(sample, active))


class BackgroundMonitor:
    """Keep transient failures even if the last sample looks healthy."""

    def __init__(self, before, stall_seconds):
        self.last = before.copy()
        self.progress = dict.fromkeys(before, time.monotonic())
        self.stall_seconds = stall_seconds
        self.issues = set()
        self.readings = []

    def sample(self, flink):
        row = {"utc": datetime.now(timezone.utc).isoformat()}
        self.readings.append(row)
        try:
            info = request(flink.jobs, "/overview")
            row.update(running=info["jobs-running"], available=info["slots-available"], workers=info["taskmanagers"])
            jobs = background(flink)
        except (OSError, RuntimeError, ValueError, KeyError) as error:
            row["error_type"] = type(error).__name__
            self.issues.add("BACKGROUND_SAMPLE_FAILED")
            return {}
        now = time.monotonic()
        problems, idle = [], {}
        tracked = {job["key"] for job in self.last.values()}
        for jid, job in jobs.items():
            if jid not in self.last and job["key"] in tracked:
                problems.append("BACKGROUND_NEW_WRITER/" + job["key"])
        for jid, old in self.last.items():
            new, key = jobs.get(jid), old["key"]
            if not new or new["key"] != key:
                problems.append("BACKGROUND_MISSING/" + key)
                continue
            if (new["completed"] < old["completed"] or new["failed"] != old["failed"]
                    or new["restored"] != old["restored"]):
                problems.append("BACKGROUND_UNHEALTHY/" + key)
            gap = now - self.progress[jid]
            if gap >= self.stall_seconds and new["completed"] == old["completed"]:
                problems.append("BACKGROUND_STALLED/" + key)
            if new["completed"] > old["completed"]:
                self.progress[jid] = now
            idle[key] = round(now - self.progress[jid], 2)
            self.last[jid] = new
        self.issues.update(problems)
        row.update(issues=problems, tracked=len(idle), max_idle_seconds=max(idle.values(), default=0))
        return jobs


def background_issues(before, after):
    issues = []
    for jid, old in before.items():
        new = after.get(jid)
        if (not new or new["completed"] <= old["completed"] or new["failed"] != old["failed"]
                or new["restored"] != old["restored"]):
            issues.append("BACKGROUND_UNHEALTHY/" + old["key"])
    return issues


def compact_after(summary, reports):
    """Run outside the timed window and only after the whole experiment passed."""
    from .compact_replay import run

    if not summary["accepted"]:
        summary["maintenance"] = {"status": "SKIPPED"}
        return
    audit = summary["maintenance"] = {"status": "RUNNING", "workloads": {}}
    for workload in WORKLOADS:
        try:
            audit["workloads"][workload] = run(reports[workload], apply=True)
        except Exception as error:
            audit.update(status="FAILED", workload=workload, error_type=type(error).__name__)
            summary["issues"].append(f"{workload}/MAINTENANCE_FAILED")
            summary["accepted"] = False
            raise
    audit["status"] = "COMPLETE"


def summarize(reports, seconds, count):
    starts, ends, issues = [], [], []
    result = {"scheduled_seconds": seconds, "streams": {}, "issues": issues}
    for workload in WORKLOADS:
        report = reports[workload]
        issues.extend(f"{workload}/{reason}" for reason in acceptance_issues(report))
        if (report["workload"] != workload or report.get("requested") != count
                or report.get("sustain_seconds") != seconds or not report.get("accepted")):
            issues.append(f"{workload}/INVALID_RUN")
        expected = dict.fromkeys(("ods", "dwd", "dws", "doris"), count)
        if report.get("final_rows") != expected or report.get("final_mismatches") != 0:
            issues.append(f"{workload}/FINAL_RECONCILIATION_FAILED")
        samples = report.get("samples", [])
        if len(samples) != count:
            issues.append(f"{workload}/MISSING_SAMPLES")
            continue
        starts.append(datetime.fromisoformat(samples[0]["commit_ack_utc"]))
        ends.append(datetime.fromisoformat(samples[-1]["commit_ack_utc"]))
        if report["send_span_seconds"] < seconds * 0.95:
            issues.append(f"{workload}/SHORT_SEND_WINDOW")
        pressure = [v["metrics"].get("accumulated-backpressured-time")
                    for job in report.get("flink", {}).values() for v in job.get("vertices", [])]
        result["streams"][workload] = {
            "run_id": report["run_id"], "rows": report.get("final_rows"),
            "send_span_seconds": report["send_span_seconds"], "p95_seconds": report["latency_p95_seconds"],
            "source_rate": report["source_commit_rate_per_second"],
            "first_visible_seconds": report.get("first_visible_seconds"),
            "drain_seconds": report.get("drain_seconds"),
            "peak_pending": report.get("peak_pending"),
            "max_vertex_backpressure_ms": max(pressure) if pressure and None not in pressure else None,
            "checkpoint_seconds": report.get("checkpoint_interval_seconds"),
            "sampled_peak_pending": max((m["pending"] for m in report["taskmanager_metrics"]), default=0),
            "completed_checkpoints": sum(j["completed_during_measurement"] for j in report.get("flink", {}).values()),
            "failed_checkpoints": sum(j["failed_during_measurement"] for j in report.get("flink", {}).values()),
        }
    overlap = max(0, (min(ends) - max(starts)).total_seconds()) if len(starts) == 2 else 0
    result["overlap_seconds"] = round(overlap, 3)
    if overlap < seconds * 0.8:
        issues.append("INSUFFICIENT_CONCURRENCY")
    result["accepted"] = not issues
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--seconds", type=int, default=180)
    parser.add_argument("--count", type=int, default=600)
    parser.add_argument("--directory", type=Path, default=Path("reports/audit"))
    parser.add_argument("--summarize-only", action="store_true")
    parser.add_argument("--fast-visibility", action="store_true", help="Use the isolated 5s checkpoint profile")
    parser.add_argument("--compact-after", action="store_true", help="Compact eligible isolated tables after acceptance")
    parser.add_argument("--min-background", type=int, default=0, help="Require existing registered streams")
    parser.add_argument("--stall-seconds", type=int, default=120, help="Fail on sustained checkpoint inactivity")
    args = parser.parse_args()
    if args.summarize_only and args.compact_after:
        parser.error("Summary-only mode cannot write to the warehouse")
    if not re.fullmatch("[a-z][a-z0-9_]{1,26}", args.prefix) or args.seconds < 1 or args.count <= 5:
        parser.error("Use a new short lowercase prefix, positive duration and more than five rows")
    paths = {w: args.directory / f"{args.prefix}_{w}.json" for w in WORKLOADS}
    output = args.directory / f"{args.prefix}_soak.json"
    if output.exists() or (not args.summarize_only and any(p.exists() for p in paths.values())):
        parser.error("Use new report paths")

    def run(workload):
        path = paths[workload]
        return subprocess.run([sys.executable, "-m", "ecommerce.replay_latency", "--run-id", path.stem,
                               "--workload", workload, "--count", str(args.count), "--batch-size", "5",
                               "--buckets", "1", "--checkpoint-interval", "10", "--sustain-seconds",
                               str(args.seconds), "--output", str(path),
                               *(["--fast-visibility"] if args.fast_visibility else [])]).returncode

    codes = []
    if args.stall_seconds < 30:
        parser.error("Stall limit must cover at least two 15-second polling intervals")
    if args.min_background < 0 or (args.summarize_only and args.min_background):
        parser.error("Background jobs can only be measured during a live run")
    if not args.summarize_only:
        flink = Flink()
        before = background(flink)
        initial = request(flink.jobs, "/overview")
        keys = {job["key"] for job in before.values()}
        if len(keys) != len(before):
            parser.error("Ambiguous duplicate background writers")
        if len(keys) < args.min_background or initial["slots-available"] < 10:
            parser.error("Need the required background streams and 10 free slots for replay and validation")
        monitor = BackgroundMonitor(before, args.stall_seconds)
        with ThreadPoolExecutor(max_workers=2) as pool:
            tasks = [pool.submit(run, w) for w in WORKLOADS]
            while wait(tasks, timeout=15).not_done:
                monitor.sample(flink)
            codes = [task.result() for task in tasks]
        after = monitor.sample(flink)
    reports = {w: p for w, p in paths.items() if p.exists()}
    if len(reports) == 2:
        data = {w: json.loads(p.read_text(encoding="utf-8")) for w, p in reports.items()}
        summary = summarize(data, args.seconds, args.count)
    else:
        summary = {"accepted": False, "issues": ["MISSING_REPORT"]}
    if not args.summarize_only:
        summary.update(initial=initial, readings=monitor.readings, before=before, after=after,
                       stall_seconds=args.stall_seconds)
        summary["issues"].extend(sorted(monitor.issues.union(background_issues(before, after))))
        summary["accepted"] = not summary["issues"]
    if any(codes):
        summary.update(accepted=False, exit_codes=codes)
    try:
        if args.compact_after:
            compact_after(summary, data if len(reports) == 2 else {})
    finally:
        with output.open("x", encoding="utf-8") as stream:
            print(json.dumps(summary, indent=2), file=stream)
    if not summary["accepted"]:
        raise SystemExit(20)


if __name__ == "__main__":
    main()
