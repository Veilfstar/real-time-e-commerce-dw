import os
import hashlib
import json
import tempfile
import unittest
from contextlib import nullcontext
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock, Mock, patch

from ecommerce import (a_rebuild, backfill, backfill_publication, control, control_inventory, deploy, maintenance, metadata,
                       quality, quality_reconciliation, release, replay_latency, semantic, warehouse)
from ecommerce.flink import FlinkError
from ecommerce.model import MODELS
from ecommerce.source import TABLES, convert
from scheduler import workflows


class ContractsTest(unittest.TestCase):
    def test_item_rollup_is_opt_in_and_requires_compatible_dimensions(self):
        start, end = date(2018, 7, 1), date(2018, 8, 1)
        settings = {"database": "ecommerce_test", "external_catalog": "paimon_test"}
        metrics = ["item_amount", "item_line_count"]
        detail, params, sources = semantic.compile_query(metrics, ["biz_date"], start, end, **settings)
        self.assertIn("FROM paimon_test.dwd.dwd_trade_order_item", detail)
        self.assertEqual(sources, ["dwd.dwd_trade_order_item"])

        rollup, rollup_params, sources = semantic.compile_query(metrics, ["biz_date"], start, end,
                                                                allow_daily_rollup=True, **settings)
        self.assertIn("FROM ecommerce_test.dws_trade_amount_1d", rollup)
        self.assertIn("COALESCE(SUM(item_line_count),0)", rollup)
        self.assertEqual(rollup_params, params)
        self.assertEqual(sources, ["dws_trade_amount_1d"])

        by_seller, _, sources = semantic.compile_query(metrics, ["seller_id"], start, end,
                                                     allow_daily_rollup=True, **settings)
        self.assertIn("FROM paimon_test.dwd.dwd_trade_order_item", by_seller)
        self.assertEqual(sources, ["dwd.dwd_trade_order_item"])

    def test_metric_connections_are_reused_and_failed_connections_are_discarded(self):
        first, replacement = Mock(), Mock()
        pool = semantic.QueryConnectionPool(1, acquire_timeout=0)
        with patch.object(semantic, "connect", side_effect=[first, replacement]) as connect:
            with pool.connection() as lease:
                self.assertIs(lease, first)
                with self.assertRaises(TimeoutError):
                    with pool.connection():
                        self.fail("A saturated pool must not hand out a second connection")

            with self.assertRaises(OSError):
                with pool.connection() as lease:
                    self.assertIs(lease, first)
                    raise OSError("session lost")
            first.close.assert_called_once()

            with pool.connection() as lease:
                self.assertIs(lease, replacement)
            self.assertEqual(connect.call_count, 2)
            pool.close()
            replacement.close.assert_called_once()

    @patch.dict(os.environ, {"CHECKPOINT_URI": "hdfs://namenode:8020/flink/checkpoints/test"})
    def test_streaming_checkpoint_interval_configuration(self):
        os.environ.pop("FLINK_CHECKPOINT_INTERVAL_SECONDS", None)
        self.assertIn("SET 'execution.checkpointing.interval' = '30 s'", warehouse.streaming())

        os.environ["FLINK_CHECKPOINT_INTERVAL_SECONDS"] = "15"
        self.assertIn("SET 'execution.checkpointing.interval' = '15 s'", warehouse.streaming())
        self.assertIn("SET 'execution.checkpointing.min-pause' = '10 s'", warehouse.streaming())

        for invalid in ("14", "121", "15 ms"):
            os.environ["FLINK_CHECKPOINT_INTERVAL_SECONDS"] = invalid
            with self.assertRaisesRegex(ValueError, "FLINK_CHECKPOINT_INTERVAL_SECONDS"):
                warehouse.streaming()

    def test_snapshot_preflight_rejects_out_of_range_ids_without_pushing_a_filter(self):
        flink = Mock()
        flink.sql.side_effect = [{"rows": []}, {"rows": [[1], [4]]}]
        with self.assertRaisesRegex(ValueError, "Requested input snapshot is unavailable"):
            backfill.ensure_snapshot(flink, "session", "dwd.dwd_trade_order_item", 99999999, "test", create=False)
        self.assertEqual(flink.sql.call_args.args[1], "SELECT snapshot_id FROM dwd.`dwd_trade_order_item$snapshots`")

    def test_multi_input_backfill_requires_all_snapshots_and_keeps_lifetime_history(self):
        order, item = "dwd.dwd_trade_order", "dwd.dwd_trade_order_item"
        snapshots = {order: 15, item: 9}
        self.assertEqual(backfill.snapshot_set(backfill.CUSTOMER_DAILY, source_snapshots=snapshots), snapshots)
        with self.assertRaisesRegex(ValueError, "every modeled input"):
            backfill.snapshot_set(backfill.CUSTOMER_DAILY, source_snapshots={order: 15})
        with self.assertRaisesRegex(ValueError, "every modeled input"):
            backfill.snapshot_set(backfill.REGION_TARGET, source_snapshots={**snapshots, "dwd.extra": 1})
        interval = (date(2018, 7, 1), date(2018, 8, 1))
        daily, _ = backfill.tagged_inputs(MODELS[backfill.CUSTOMER_DAILY], backfill.CUSTOMER_DAILY, "pinned", *interval)
        lifetime, window = backfill.tagged_inputs(MODELS[backfill.CUSTOMER_LIFETIME], backfill.CUSTOMER_LIFETIME,
                                                  "pinned", *interval)
        self.assertEqual(daily.count("biz_date>=DATE '2018-07-01'"), 2)
        self.assertEqual(lifetime.count("scan.tag-name"), 2)
        self.assertNotIn("biz_date>=DATE", lifetime)
        self.assertIn("biz_date>=DATE '2018-07-01'", window)

    @patch.dict(os.environ, {"DORIS_DATABASE": "ecommerce_test", "MYSQL_DATABASE": "olist_test"})
    def test_backfill_publication_requires_exact_staged_boundary(self):
        connection = MagicMock()
        connection.__enter__.return_value = connection
        record = {"run_id": "july", "scenario": "july_scenario", "approved_by": "governance",
                  "executed_by": None, "status": "APPROVED", "manifest_sha": "a" * 64,
                  "boundary_sha": "b" * 64}
        with (patch.object(control, "connect", return_value=connection),
              patch.object(control, "lock", return_value=nullcontext()) as lock,
              patch.object(backfill_publication, "approval_record", return_value=record),
              patch.object(backfill_publication, "staged_boundary", return_value=(backfill_publication.backfill.TARGET, "c" * 64)),
              patch.object(release, "verify"), patch.object(backfill_publication.cutover, "rehearse") as cutover):
            with self.assertRaisesRegex(ValueError, "DISTINCT_OPERATOR"):
                backfill_publication.publish("approval", "july", "governance")
            with self.assertRaisesRegex(ValueError, "BOUNDARY_CHANGED"):
                backfill_publication.publish("APPROVAL", "july", "release")
        self.assertTrue(all(call.args[1] == "backfill-publication:approval" for call in lock.call_args_list))
        cutover.assert_not_called()

    def test_restored_control_registry_never_treats_an_old_job_as_current(self):
        key = "cdc_reviews"
        old_job, live_job = "a" * 32, "b" * 32
        record = {"id": 11, "flink_job_id": old_job, "release_version": "v1", "status": "RUNNING",
                  "submission_token": "old"}
        connection, flink = MagicMock(), Mock()
        connection.__enter__.return_value = connection
        flink.overview.return_value = [{"jid": live_job, "name": f"ecommerce:{key}:new", "state": "RUNNING"}]
        with (patch.object(control, "connect", return_value=connection),
              patch.object(control, "active", return_value=record),
              patch.object(deploy, "jobs", return_value={key: ()})):
            result = control_inventory.audit("control_test_restore", "C", flink=flink)
        self.assertEqual(result["jobs"][key]["assessment"], "STALE")
        self.assertEqual(result["jobs"][key]["job_id"], old_job)
        flink.checkpoints.assert_not_called()
        connection.cursor.return_value.__enter__.return_value.execute.assert_not_called()

    def test_item_latency_audit_preserves_composite_key_and_exact_money(self):
        source = MagicMock()
        cursor = source.cursor.return_value.__enter__.return_value
        work_day = date(2018, 1, 1)
        item = dict.fromkeys(replay_latency.columns("order_items"))
        item.update(order_id="olist-order", order_item_id=2, price=Decimal("11.10"), freight_value=Decimal("0.09"))
        committed, samples = replay_latency.emit_events(source, "item-replay", [(10, item, work_day)], "order_items")
        sample = samples[0]
        audit_row = cursor.executemany.call_args.args[1][0]
        self.assertEqual(json.loads(audit_row[-1]), ["olist-order", 2])
        self.assertEqual(sample["expected_counts"], ["11.10", "11.10", "0.09", 1])

        cursor.fetchall.return_value = [(work_day, Decimal("11.10"), Decimal("11.10"), Decimal("0.09"), 1)]
        pending = {sample["event_id"]: committed}
        replay_latency.read_serving(cursor, pending, {sample["event_id"]: sample}, [], MODELS[replay_latency.ITEM_DWS])
        self.assertFalse(pending)
        self.assertIn("latency_seconds", sample)

    @patch.dict(os.environ, {"DORIS_DATABASE": "ecommerce_test"})
    def test_full_graph_insufficient_slots_rejects_before_submission(self):
        overview = {"slots-total": 40, "slots-available": 22, "taskmanagers": 1}
        with (patch.object(deploy, "Flink"), patch.object(deploy, "flink_request", return_value=overview),
              patch.object(control, "connect") as connect):
            with self.assertRaisesRegex(RuntimeError, "at least 45 stream slots"):
                deploy.start("C", "release-1", "capacity-test", timeout=10)
            subset = deploy.capacity(Mock(), deploy.extension_graph(deploy.jobs("C"), "A"))
        connect.assert_not_called()
        self.assertEqual(subset["minimum_steady_slots"], 18)
        self.assertEqual(subset["startup_slot_shortfall"], 0)

    def test_rebuild_rewrites_all_layers_without_changing_candidate_database(self):
        sql = """INSERT INTO dws.dws_trade_amount_1d SELECT * FROM dwd.dwd_trade_order_item
                  JOIN dim.dim_product ON TRUE"""
        self.assertEqual(a_rebuild.staged_sql(sql, "run_"),
                         sql.replace("dws.", "staging.run_").replace("dwd.", "staging.run_")
                         .replace("dim.", "staging.run_"))
        pinned = a_rebuild.staged_sql(sql, "run_", {"dwd.dwd_trade_order_item": 7})
        self.assertIn("staging.run_dwd_trade_order_item /*+ OPTIONS('scan.mode' = 'from-snapshot-full', "
                      "'scan.snapshot-id' = '7') */", pinned)
        self.assertIn("INSERT INTO staging.run_dws_trade_amount_1d SELECT", pinned)

    def test_rebuild_fingerprints_preserve_full_doris_decimal_precision(self):
        first = "100000000000000000000000000000000001.00"
        second = "100000000000000000000000000000000002.00"
        self.assertNotEqual(a_rebuild.fingerprint([[first]], ["DECIMAL(38,2)"]),
                            a_rebuild.fingerprint([[second]], ["DECIMAL(38,2)"]))
        self.assertEqual(a_rebuild.fingerprint([[first]], ["DECIMAL(38,2)"]),
                         a_rebuild.fingerprint([[first[:-3]]], ["DECIMAL(38,2)"]))

    def test_freshness_requires_a_live_job_and_recent_checkpoint(self):
        flink = Mock()
        flink.checkpoints.return_value = {"latest": {"completed": {"id": 42, "latest_ack_timestamp": 60000}}}
        job = {"jid": "candidate", "state": "RUNNING"}
        self.assertEqual(quality_reconciliation.checkpoint_observation(None, flink, 120000, 120)["state"], "MISSING")
        self.assertEqual(quality_reconciliation.checkpoint_observation(job, flink, 120000, 120)["state"], "HEALTHY")
        self.assertEqual(quality_reconciliation.checkpoint_observation(job, flink, 300000, 120)["state"],
                         "STALE_CHECKPOINT")

    def test_replay_freshness_measures_the_oldest_unseen_event(self):
        now = datetime(2026, 12, 2, tzinfo=timezone.utc)
        old = now - timedelta(minutes=10)
        visibility = quality_reconciliation.replay_visibility
        self.assertEqual(visibility(now, old, "HEALTHY", now.timestamp(), 180), "STALE_SNAPSHOT")
        self.assertEqual(visibility(now, now, "HEALTHY", now.timestamp(), 180), "PENDING")
        self.assertEqual(visibility(old, None, "HEALTHY", now.timestamp(), 180), "IDLE")
        self.assertEqual(visibility(old, None, "MISSING", now.timestamp(), 180), "HEARTBEAT_UNAVAILABLE")

    @patch.object(a_rebuild.time, "sleep")
    def test_rebuild_waits_for_finite_job_without_reading_checkpoints(self, sleep):
        flink = Mock()
        flink.overview.side_effect = [[{"jid": "bounded", "state": "RUNNING"}],
                                      [{"jid": "bounded", "state": "FINISHED"}]]
        self.assertEqual(a_rebuild.wait_stage(flink, {"dim_date": "bounded"}, set(), 90),
                         {"dim_date": {"state": "FINISHED"}})
        flink.checkpoints.assert_not_called()

    def test_rebuild_timeout_reports_checkpoint_progress_without_sql(self):
        flink = Mock()
        flink.status.return_value = {"state": "RUNNING", "vertices": [
            {"id": "join", "status": "RUNNING", "name": "connector credentials", "metrics": {"read-records": 7}}
        ]}
        flink.checkpoints.return_value = {"counts": {"completed": 0}, "history": [
            {"id": 1, "status": "IN_PROGRESS", "num_subtasks": 17, "num_acknowledged_subtasks": 6},
        ]}
        with self.assertRaises(TimeoutError) as raised:
            a_rebuild.wait_stage(flink, {"dwd_trade_order_item": "candidate"}, set(), 0)
        message = str(raised.exception)
        self.assertNotIn("connector credentials", message)
        diagnostic = json.loads(message.split(": ", 1)[1])["dwd_trade_order_item"]
        self.assertEqual(diagnostic["in_progress"][0]["num_acknowledged_subtasks"], 6)
        self.assertEqual(diagnostic["vertices"][0]["records_read"], 7)

    @patch.dict(os.environ, {"LAKEHOUSE_CATALOG": "test_lake", "HMS_URI": "thrift://example:9083",
                             "PAIMON_WAREHOUSE": "hdfs://example/warehouse", "CHECKPOINT_URI": "hdfs://example/checkpoints"})
    def test_release_verifies_exact_job_scope_and_rejects_tampering(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {"RELEASE_MANIFEST_DIR": directory}):
            payload = {"batch": "A", "git_sha": "a" * 40, "approved_by": "fixture approver",
                       "checksums": release.contract_checksums(), "graph": release.contracts("A"),
                       "compiled_jobs": list(control.job_catalog("A"))}
            content = json.dumps(payload).encode()
            sha = hashlib.sha256(content).hexdigest()
            path = Path(directory) / (sha + ".json")
            path.write_bytes(content)
            self.assertEqual(release.verify("A", sha, "cdc_orders")["git_sha"], "a" * 40)
            with self.assertRaisesRegex(ValueError, "does not include"):
                release.verify("A", sha, "cdc_reviews")
            path.write_bytes(content + b"\n")
            with self.assertRaisesRegex(ValueError, "checksum"):
                release.verify("A", sha)
            rehearsed = json.dumps({**payload, "intent": "rehearsal"}).encode()
            rehearsal_sha = hashlib.sha256(rehearsed).hexdigest()
            (Path(directory) / (rehearsal_sha + ".json")).write_bytes(rehearsed)
            self.assertEqual(release.verify("A", rehearsal_sha, rehearsal=True)["sha256"], rehearsal_sha)
            with self.assertRaisesRegex(ValueError, "intent"):
                release.verify("A", rehearsal_sha)

    @patch.dict(os.environ, {"LAKEHOUSE_CATALOG": "test_lake", "HMS_URI": "thrift://example:9083",
                             "PAIMON_WAREHOUSE": "hdfs://example/warehouse", "CHECKPOINT_URI": "hdfs://example/checkpoints"})
    def test_release_rejects_dinky_export_that_differs_from_job(self):
        job = "dws_trade_amount_1d"
        with tempfile.TemporaryDirectory() as directory, patch.object(release, "ROOT", Path(directory)):
            path = Path(directory) / "source" / "dinky" / (job + ".sql")
            path.parent.mkdir(parents=True)
            path.write_text("SELECT 1", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "differs from the deployment statement"):
                release.check_reviewed_sql("A")
            path.write_text(warehouse.calculate("dws." + job)[-1] + "\n", encoding="utf-8")
            release.check_reviewed_sql("A")

    def test_dimensional_dependencies_and_jobs(self):
        sources = {"ods." + specification["asset"] for specification in TABLES.values()} | {"audit.replay_event"}
        for ref, model in MODELS.items():
            self.assertTrue(set(model.key) <= model.columns.keys(), ref)
            self.assertTrue(all(dep in MODELS or dep in sources for dep in model.inputs), ref)
        self.assertEqual(sum(model.layer == "dws" for model in MODELS.values()), 12)
        self.assertEqual(sum(metric.batch == "A" for metric in semantic.METRICS.values()), 10)
        self.assertNotIn("cdc_geolocation", control.job_catalog("A"))
        self.assertIn("cdc_geolocation", control.job_catalog("C"))

    def test_zip_prefix_and_business_time(self):
        self.assertEqual(convert("customer_zip_code_prefix", "123"), "00123")
        self.assertIsNone(convert("order_purchase_timestamp", "2017-01-01 12:30:00").tzinfo)
        with self.assertRaises(ValueError):
            convert("price", "0.001")

    def test_release_topology_and_scheduler_dependencies(self):
        graph = release.contracts("C")
        self.assertLess(next(i for i, stage in enumerate(graph) if "cdc_orders" in stage),
                        next(i for i, stage in enumerate(graph) if "dwd_trade_order" in stage))
        dags = workflows.definitions("A")
        self.assertEqual(len(dags), 12)
        for dag in dags.values():
            visited = set()
            for task, command, parents in dag:
                self.assertTrue(set(parents) <= visited)
                self.assertNotIn(task, visited)
                self.assertTrue(command)
                visited.add(task)

    def test_metadata_preserves_declared_column_width(self):
        self.assertEqual(metadata.describe_column("customer_id", "VARCHAR(96)")["dataLength"], 96)
        self.assertEqual(metadata.describe_column("order_zip", "char", 5)["dataLength"], 5)
        self.assertEqual(metadata.describe_column("replay_at", "TIMESTAMP_LTZ(3)")["dataType"], "TIMESTAMP")

    @patch.dict(os.environ, {"OPENMETADATA_LAKE_DB_FQN": "lake.project",
                             "OPENMETADATA_DORIS_SCHEMA_FQN": "doris.project.default"})
    def test_runtime_lineage_does_not_report_evicted_stream_as_running(self):
        flink = Mock()
        flink.status.side_effect = FlinkError("/jobs/evicted", 404)
        instance = {"flink_job_id": "a" * 32, "requested_at": datetime(2026, 10, 5),
                    "status": "RUNNING", "release_version": "verified"}
        record = metadata.flink_run_payload("sync_dws_trade_amount_1d", instance, flink)
        self.assertEqual(record["parameters"]["flink_state"], "UNKNOWN")
        self.assertEqual(record["parameters"]["registry_state"], "RUNNING")
        self.assertEqual(record["parameters"]["state_source"], "REGISTRY_ONLY")
        self.assertEqual(record["inputs"][0]["datasetFQN"], "lake.project.dws.dws_trade_amount_1d")

    def test_evicted_flink_job_preserves_known_terminal_state(self):
        flink = Mock()
        flink.status.side_effect = FlinkError("/jobs/evicted", 404)
        terminal = {"flink_job_id": "evicted", "status": "FINISHED"}
        self.assertEqual(control.refresh(Mock(), flink, terminal), terminal)
        with self.assertRaises(FlinkError):
            control.refresh(Mock(), flink, {**terminal, "status": "RUNNING"})

    def test_quality_join_uses_both_recorded_snapshots(self):
        rule = next(rule for rule in quality.RULES if rule.id == "Q18")
        mapping = {"ods_trade_payment": 4, "ods_trade_order": 3}
        flink = Mock()
        flink.session.return_value = nullcontext("session")
        flink.sql.return_value = {"rows": [[7, 0]]}
        with (patch.object(quality.boundaries, "snapshots", return_value=mapping),
              patch.object(quality, "Flink", return_value=flink), patch.object(warehouse, "catalog", return_value=[])):
            self.assertEqual(quality.snapshot_queries([rule], "fixed", "B"), [[7, 0]])
        query = flink.sql.call_args.args[1]
        self.assertIn("ods.ods_trade_payment /*+ OPTIONS('scan.snapshot-id' = '4') */", query)
        self.assertIn("ods.ods_trade_order /*+ OPTIONS('scan.snapshot-id' = '3') */", query)

    def test_retention_review_protects_consumer_and_backfill_tag(self):
        asset = "dwd.dwd_trade_order_item"
        review = maintenance.retention_evidence(asset, 5, [1, 6], [["doris", 4]], [["backfill", 3]])
        self.assertEqual(review["status"], "BLOCKED")
        self.assertEqual(review["blockers"], ["Consumer doris requires snapshot 4", "Tag backfill protects snapshot 3"])
        review = maintenance.retention_evidence(asset, 5, [1, 6], [["doris", 5]], [["backfill", 5]])
        self.assertEqual(review["status"], "REVIEW_REQUIRED")
        self.assertEqual(maintenance.retention_evidence(asset, 5, [1, 6], [], [])["status"], "BLOCKED")

    def test_stop_rejects_another_release_before_contacting_flink(self):
        connection, flink = MagicMock(), Mock()
        cursor = connection.cursor.return_value.__enter__.return_value
        recorded = {"id": 2, "release_version": "active"}
        with (patch.object(control, "lock", return_value=nullcontext()),
              patch.object(control, "active", return_value=recorded)):
            with self.assertRaisesRegex(RuntimeError, "currently registered release"):
                control.stop(connection, flink, "cdc_orders", "obsolete")
        self.assertEqual(cursor.execute.call_args.args[1][0], "stop-rejected")
        self.assertEqual(flink.mock_calls, [])

    @patch.dict(os.environ, {"CHECKPOINT_URI": "hdfs://namenode:8020/flink/checkpoints/test"})
    def test_archived_recovery_requires_the_exact_job_and_no_active_writer(self):
        job_id = "a" * 32
        record = {"job_key": "cdc_reviews", "flink_job_id": job_id}
        flink = Mock()
        flink.status.side_effect = FlinkError("/jobs/missing", 404)
        path = f"{os.environ['CHECKPOINT_URI']}/{job_id}/chk-22"
        flink.overview.return_value = [{"name": "ecommerce:cdc_reviews:live", "state": "RUNNING"}]
        with self.assertRaisesRegex(RuntimeError, "active writer"):
            control.archived_state_path(flink, record, path)
        flink.overview.return_value = []
        self.assertEqual(control.archived_state_path(flink, record, path), path)
        with self.assertRaisesRegex(ValueError, "registered Flink instance"):
            control.archived_state_path(flink, record, path.replace(job_id, "b" * 32))

    @patch.dict(os.environ, {"DORIS_DATABASE": "ecommerce_test", "CHECKPOINT_URI": "hdfs://nn/checkpoints",
                            "SAVEPOINT_URI": "hdfs://nn/savepoints"})
    def test_archived_recovery_retries_a_failed_restore_using_the_state_owner(self):
        connection, flink = MagicMock(), Mock()
        cursor = connection.cursor.return_value.__enter__.return_value
        owner_id, failed_id = "a" * 32, "b" * 32
        key, release_version = "cdc_reviews", "release-1"
        owner = {"id": 1, "job_key": key, "flink_job_id": owner_id, "release_version": release_version}
        failed = {**owner, "id": 2, "status": "FAILED", "flink_job_id": failed_id}
        checkpoint = f"{os.environ['CHECKPOINT_URI']}/{owner_id}/chk-22"
        cursor.fetchone.side_effect = [None, owner]
        flink.status.side_effect = FlinkError("/jobs/missing", 404)
        flink.overview.return_value = [{"name": f"ecommerce:{key}:failed", "state": "FAILED"}]
        flink.run.return_value = {"job_id": "c" * 32}
        jobs = {key: (Mock(return_value=["INSERT"]), "ods.ods_reviews")}
        with (patch.object(control, "lock", return_value=nullcontext()),
              patch.object(control, "active", return_value=failed),
              patch.object(control, "job_catalog", return_value=jobs),
              patch.object(control, "refresh")):
            control.ensure(connection, flink, key, release_version, "retry", restore=True,
                           archived_checkpoint=checkpoint)
        flink.status.assert_called_once_with(owner_id)
        self.assertIn((key, release_version, 2, owner_id, owner_id),
                      [call.args[1] for call in cursor.execute.call_args_list])
        self.assertEqual(flink.run.call_args.args[2], checkpoint)

    @patch.dict(os.environ, {"DORIS_DATABASE": "ecommerce_test", "DORIS_EXTERNAL_CATALOG": "paimon_test"})
    def test_metric_parameters_and_grain(self):
        start, end = date(2018, 1, 1), date(2018, 2, 1)
        sql, params, _ = semantic.compile_query(["item_amount"], ["category_code"], start, end)
        self.assertIn("WHERE biz_date>=%s AND biz_date<%s", sql)
        self.assertEqual(params, (start, end, 100))
        with self.assertRaisesRegex(semantic.MetricError, "INCOMPATIBLE_GRAIN"):
            semantic.compile_query(["order_count", "item_amount"], [], start, end)
        with self.assertRaisesRegex(semantic.MetricError, "INVALID_DIMENSION"):
            semantic.compile_query(["buyer_count"], ["biz_date"], start, end)
        with self.assertRaisesRegex(semantic.MetricError, "INVALID_SORT"):
            semantic.compile_query(["item_amount"], [], start, end, ("item_amount", "descending"))
        with self.assertRaises(ValueError):
            warehouse.identifier("a.b")


if __name__ == "__main__":
    unittest.main()
