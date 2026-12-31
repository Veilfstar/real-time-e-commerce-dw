import os
import unittest
from unittest.mock import MagicMock, Mock, patch

from ecommerce import auto_recovery as recovery, cdc_alignment, control, deploy, soak, warehouse, worker_check


class WorkerCheckTests(unittest.TestCase):
    def test_takeover_must_finish_before_replacement_registers(self):
        old = {"state": "RUNNING", "id": "j", "completed": 5, "restores": 1, "external": True,
               "checkpoint": 9, "restored_id": 3}
        before = {"workers": {"primary": {"slots": 40, "free": 39}, "extra": {"slots": 20, "free": 20}},
                  "streams": {"orders": old}, "missing": []}
        current = {"workers": {"extra": {"slots": 20, "free": 19}}, "missing": [],
                   "streams": {"orders": dict(old, restored_id=9, restores=2, checkpoint=10, completed=6)}}
        self.assertFalse(worker_check.issues(current, before, during_loss=True))
        self.assertTrue(worker_check.issues(current, before))
        current["workers"]["replacement"] = {"slots": 40, "free": 40}
        self.assertIn("EXPECTED_ONE_WORKER_OFFLINE", worker_check.issues(current, before, during_loss=True))

    def test_replacement_needs_the_same_writer_and_new_external_state(self):
        old = dict(id="id", completed=5, checkpoint=8, restores=1, state="RUNNING", external=True)
        before = {"workers": {"worker": {"slots": 40, "free": 40}, "extra": {"slots": 8, "free": 7}},
                  "missing": [], "streams": {"orders": old}}
        new = dict(old, restored_id=9, restores=2, checkpoint=10, completed=6)
        current = {"workers": {"worker": {"slots": 40}, "new": {"slots": 8}},
                   "missing": [], "streams": {"orders": new}}
        self.assertFalse(worker_check.issues(current, before))
        for changes in ({"restored_id": 5}, {"checkpoint": 9}, {"external": False},
                        {"id": "other"}, {"completed": 5}, {"state": "RESTARTING"}):
            with self.subTest(changes=changes), patch.dict(new, changes):
                self.assertIn("orders", worker_check.issues(current, before))
        self.assertIn("EXPECTED_ONE_WORKER_REPLACEMENT", worker_check.issues(before, before))
        with patch.dict(new, restores=1):
            self.assertIn("RESTORE_COUNT_MISMATCH", worker_check.issues(current, before))
        with patch.dict(current["workers"], {"new": {"slots": 4}}):
            self.assertIn("INSUFFICIENT_CAPACITY", worker_check.issues(current, before))


class SoakTests(unittest.TestCase):
    def test_existing_streams_must_advance_without_new_failures(self):
        job = {"key": "payment", "completed": 12, "restored": 1, "failed": 2}
        before = {"a": job}
        self.assertEqual(soak.background_issues(before, {"a": dict(job, completed=13)}), [])
        for after in ({}, before, {"a": dict(job, completed=13, failed=3)},
                      {"a": dict(job, completed=13, restored=2)}):
            with self.subTest(after=after):
                self.assertEqual(soak.background_issues(before, after), ["BACKGROUND_UNHEALTHY/payment"])

    @patch.object(soak, "acceptance_issues", return_value=[])
    def test_concurrency_and_final_visibility_are_both_required(self, _):
        reports = {
            w: {"run_id": w, "workload": w, "requested": 2, "accepted": True, "sustain_seconds": 60,
                "samples": [{"commit_ack_utc": "2026-01-01T00:00:00Z"}, {"commit_ack_utc": "2026-01-01T00:01:00Z"}],
                "send_span_seconds": 60, "source_commit_rate_per_second": 1 / 60, "latency_p95_seconds": 42,
                "taskmanager_metrics": [{"pending": 2}], "final_mismatches": 0,
                "final_rows": {"ods": 2, "dwd": 2, "dws": 2, "doris": 2}} for w in soak.WORKLOADS}
        self.assertTrue(soak.summarize(reports, 60, 2)["accepted"])
        reports["orders"]["samples"][0]["commit_ack_utc"] = "2026-01-01T00:00:30Z"
        reports["order_items"]["final_rows"]["ods"] = 1
        report = soak.summarize(reports, 60, 2)
        self.assertFalse(report["accepted"])
        self.assertIn("INSUFFICIENT_CONCURRENCY", report["issues"])
        self.assertIn("order_items/FINAL_RECONCILIATION_FAILED", report["issues"])


class CapacityTests(unittest.TestCase):
    def test_loss_of_largest_worker_is_measured_against_live_and_graph_separately(self):
        baseline = {"registered_slots": 48, "available_slots": 30, "taskmanagers": 2,
                    "minimum_steady_slots": 45}
        workers = [{"id": "a", "slotsNumber": 40, "freeSlots": 22},
                   {"id": "b", "slotsNumber": 8, "freeSlots": 8}]
        loss = deploy.failover_capacity(baseline, workers)
        self.assertEqual((loss["live_shortfall"], loss["graph_shortfall"]), (10, 37))
        workers[1].update(slotsNumber=20, freeSlots=20)
        with self.assertRaises(RuntimeError):
            deploy.failover_capacity(baseline, workers)
        expanded = dict(baseline, registered_slots=60, available_slots=42)
        loss = deploy.failover_capacity(expanded, workers)
        self.assertEqual((loss["live_shortfall"], loss["graph_shortfall"]), (0, 25))
        self.assertEqual(deploy.failover_capacity(dict(expanded, minimum_steady_slots=18),
                                                  workers)["graph_shortfall"], 0)

    @patch.dict(os.environ, MYSQL_DATABASE="source_test", DORIS_DATABASE="dw_test",
                PAIMON_WAREHOUSE="hdfs://node/warehouse/test", CHECKPOINT_URI="hdfs://node/cp/test",
                FLINK_TRADE_FAST_VISIBILITY="1", FLINK_CHECKPOINT_INTERVAL_SECONDS="30")
    def test_fast_profile_is_scoped_to_isolated_trade_streams(self):
        ref = "dwd.dwd_trade_order"
        self.assertIn("SET 'execution.checkpointing.interval' = '5 s'", warehouse.streaming(ref))
        self.assertIn("SET 'execution.checkpointing.min-pause' = '2 s'", warehouse.streaming(ref))
        ddl = warehouse.paimon(ref, {"id": "STRING"}, ["id"], "lookup")
        self.assertIn("'continuous.discovery-interval'='1 s'", ddl)
        self.assertIn("SET 'execution.checkpointing.interval' = '30 s'", warehouse.streaming("ods.ods_review"))
        for setting in ({"MYSQL_DATABASE": "prod"}, {"DORIS_DATABASE": "prod"},
                        {"PAIMON_WAREHOUSE": "hdfs://node/warehouse/prod"}, {"FLINK_TRADE_FAST_VISIBILITY": "0"}):
            with self.subTest(setting=setting), patch.dict(os.environ, setting):
                self.assertIn("SET 'execution.checkpointing.interval' = '30 s'", warehouse.streaming(ref))
                self.assertNotIn("discovery-interval", warehouse.paimon(ref, {"id": "STRING"}, ["id"], "lookup"))

    def test_occupied_slots_are_not_available_to_new_writers(self):
        graph = {"source": (), "sink": ("source",)}
        overview = {"slots-total": 48, "slots-available": 1, "taskmanagers": 2}
        flink = Mock()
        with patch.object(deploy, "flink_request", return_value=overview):
            slots = deploy.capacity(flink, graph)
        self.assertEqual(slots["startup_slot_shortfall"], 1)
        self.assertEqual(slots["registered_slot_shortfall"], 0)
        flink.overview.return_value = [{"jid": "1", "state": "RUNNING", "name": "ecommerce:source:abc"}]
        old = {"flink_job_id": "1", "release_version": "v1", "submission_token": "abc"}
        with patch.object(control, "active", side_effect=lambda cursor, key: old if key == "source" else None):
            deploy.check_available(MagicMock(), flink, graph, "v1", slots)
            with self.assertRaisesRegex(RuntimeError, "Need 2 free slots"):
                deploy.check_available(MagicMock(), flink, graph, "v2", slots)
            old["submission_token"] = "wrong"
            with self.assertRaises(RuntimeError):
                deploy.check_available(MagicMock(), flink, graph, "v1", slots)


@patch.dict(os.environ, MYSQL_DATABASE="source_test", DORIS_DATABASE="dw_test")
class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.record = {"id": 8, "release_version": "v1", "flink_job_id": "old",
                       "submission_token": "abc", "status": "RUNNING"}
        self.job = {"jid": "old", "state": "RUNNING", "name": "ecommerce:source:abc"}

    def test_recover_only_recognized_failures(self):
        classify = lambda rows: recovery.classify("source", self.record, "v1", rows)
        self.assertEqual(classify({}), "ARCHIVED")
        self.assertEqual(classify({"old": self.job}), "RUNNING")
        self.assertEqual(classify({"old": dict(self.job, state="FAILED")}), "FAILED")
        for state in ("CANCELLING", "CANCELED", "FINISHED", "RESTARTING", "SUSPENDED"):
            with self.subTest(state=state), self.assertRaises(RuntimeError):
                classify({"old": dict(self.job, state=state)})
        with self.assertRaises(RuntimeError):
            classify({"other": dict(self.job, jid="other")})
        with self.assertRaises(RuntimeError):
            classify({"old": dict(self.job, name="another")})
        for status in ("CANCELED", "SUBMITTING", "FINISHED"):
            self.record["status"] = status
            with self.assertRaises(RuntimeError):
                classify({})

    def test_transient_registration_needs_live_identity(self):
        self.record["status"] = "INITIALIZING"
        with self.assertRaises(RuntimeError):
            recovery.classify("source", self.record, "v1", {})
        failed = {"old": dict(self.job, state="FAILED")}
        self.assertEqual(recovery.classify("source", self.record, "v1", failed), "FAILED")

    @patch.dict(os.environ, CHECKPOINT_URI="hdfs://node/flink/checkpoints/test")
    def test_retry_uses_only_the_confirmed_original_checkpoint(self):
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        path = os.environ["CHECKPOINT_URI"] + "/" + "a" * 32 + "/chk-42"
        history = {"restored": {"external_path": path}, "completed": None}
        cursor.fetchone.return_value = {"evidence": path}
        with patch.object(recovery.checkpoint_manifest, "hdfs",
                          side_effect=["Safe mode is OFF", "Status: HEALTHY", ""]) as hdfs:
            self.assertEqual(recovery.prior_checkpoint(connection, self.record, history), path)
            hdfs.assert_called_with("dfs", "-test", "-s", path + "/_metadata")
        for bad in (dict(history, completed={"id": 43}), {"restored": {"external_path": path + "/../other"}},
                    {"restored": {"external_path": path.replace("/test/", "/prod/")}}, {}):
            with self.subTest(bad=bad), self.assertRaises(RuntimeError):
                recovery.prior_checkpoint(connection, self.record, bad)
        cursor.fetchone.return_value = {"evidence": path + "1"}
        with self.assertRaisesRegex(RuntimeError, "audit"):
            recovery.prior_checkpoint(connection, self.record, history)

    @patch.dict(os.environ, CHECKPOINT_URI="hdfs://node/flink/checkpoints/test")
    def test_retry_rejects_read_only_or_corrupt_storage(self):
        connection = MagicMock()
        path = os.environ["CHECKPOINT_URI"] + "/" + "a" * 32 + "/chk-42"
        connection.cursor.return_value.__enter__.return_value.fetchone.return_value = {"evidence": path}
        for responses in (["Safe mode is ON"], ["Safe mode is OFF", "Status: CORRUPT"]):
            with patch.object(recovery.checkpoint_manifest, "hdfs", side_effect=responses), self.assertRaises(RuntimeError):
                recovery.prior_checkpoint(connection, self.record, {"restored": {"external_path": path}})

    def test_alignment_rejects_any_missing_or_changed_row(self):
        rows = [(1, "item"), (2, None)]
        self.assertEqual(cdc_alignment.compare(rows, rows, "items"), 2)
        for other in (rows[:1], rows[::-1], rows + [(3, "more")], [(1, "item"), (2, "")]):
            with self.assertRaises(RuntimeError):
                cdc_alignment.compare(rows, other, "items")
        with self.assertRaises(RuntimeError):
            cdc_alignment.compare([], [], "items")

    @patch.dict(os.environ, CDC_HOST="mysql", CDC_USER="test", CDC_PASSWORD="test")
    def test_verified_position_and_default_snapshot_are_distinct(self):
        with patch.object(warehouse, "catalog", return_value=[]), patch.object(warehouse, "streaming", return_value=[]):
            normal = warehouse.cdc("reviews")[0]
            aligned = warehouse.cdc("reviews", offset={"file": "mysql-bin.000014", "pos": 46})[0]
        self.assertIn("'scan.startup.mode'='initial'", normal)
        self.assertIn("'jdbc.properties.sslMode'='REQUIRED'", normal)
        self.assertIn("'debezium.database.ssl.mode'='required'", aligned)
        self.assertIn("'scan.startup.mode'='specific-offset'", aligned)
        self.assertIn("'scan.startup.specific-offset.pos'='46'", aligned)

    def test_reconcile_checks_restore_source_and_new_checkpoint(self):
        flink = Mock()
        flink.overview.return_value = []
        latest = {"restored": {"external_path": "original"}}
        flink.checkpoints.return_value = {"latest": latest}
        ready = {"flink_job_id": "new", "last_completed_checkpoint": {"external_path": "next"}}
        with (patch.object(recovery, "Flink", return_value=flink),
              patch.object(control, "connect"), patch.object(control, "active", return_value=self.record),
              patch.object(deploy, "extension_graph", return_value={"source": ()}),
              patch.object(recovery, "request", return_value={"slots-available": 1}),
              patch.object(recovery.checkpoint_manifest, "collect", return_value={"source": "original"}),
              patch.object(recovery.acceptance, "validate_doris", return_value={"differences": {}}),
              patch.object(control, "ensure") as ensure, patch.object(deploy, "ready", return_value=ready)):
            self.assertEqual(recovery.reconcile("v1")["plan"], {"source": "ARCHIVED"})
            ensure.assert_not_called()
            result = recovery.reconcile("v1", apply=True)
            self.assertEqual(result["restored"]["source"]["checkpoint"], "next")
            self.assertEqual(ensure.call_args.kwargs["expected_instance"], 8)
            latest["restored"]["external_path"] = "wrong"
            with self.assertRaisesRegex(RuntimeError, "incomplete restore"):
                recovery.reconcile("v1", apply=True)
            flink.overview.return_value = [self.job]
            ensure.reset_mock()
            recovery.reconcile("v1", apply=True)
            ensure.assert_not_called()
