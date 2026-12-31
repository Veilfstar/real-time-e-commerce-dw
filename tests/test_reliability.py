import io
import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock, Mock, patch

import yaml
from pymysql.err import OperationalError

from ecommerce import replay_latency as replay
from ecommerce import semantic


class StorageReadinessTest(unittest.TestCase):
    def test_block_reports_can_start_before_writers(self):
        compose = Path(__file__).resolve().parents[1] / "infra/compose.lakehouse.yaml"
        services = yaml.safe_load(compose.read_text(encoding="utf-8"))["services"]
        probe = services["namenode"]["healthcheck"]["test"]
        self.assertIn("Safe mode is OFF", probe[-1])
        self.assertEqual(services["datanode"]["depends_on"]["namenode"]["condition"], "service_started")
        self.assertEqual(services["hdfs-init"]["depends_on"]["namenode"]["condition"], "service_healthy")


class ReplayAcceptanceTest(unittest.TestCase):
    def setUp(self):
        self.report = {
            "status": "COMPLETE", "requested": 2, "committed": 2, "visible": 2,
            "latency_p95_seconds": 120, "target_p95_seconds": 120, "target_met": True,
            "jobs": {"cdc": "j1"}, "cleanup_states": {"j1": "CANCELED"},
            "flink": {"cdc": {"job_id": "j1", "state": "RUNNING",
                              "completed_during_measurement": 1, "failed_during_measurement": 0}},
        }

    def test_cli_rejects_visible_but_slow_replay(self):
        self.assertEqual(replay.acceptance_issues(self.report), [])
        self.report.update(latency_p95_seconds=121, target_met=False)
        issues = replay.acceptance_issues(self.report)
        self.assertEqual(issues, ["P95_TARGET_NOT_MET"])
        self.report.update(accepted=not issues, acceptance_issues=issues)
        with (patch.object(replay, "run", return_value=self.report), patch("sys.stdout", new_callable=io.StringIO),
              patch.object(sys, "argv", ["replay", "--run-id", "test_cli", "--output", "unused_cli_result.json"])):
            with self.assertRaises(SystemExit) as exit_code:
                replay.main()
            self.assertEqual(exit_code.exception.code, 20)

    def test_inconsistent_evidence_fails_closed(self):
        for override in ({"visible": 1}, {"committed": 1}, {"target_met": False},
                         {"latency_p95_seconds": 121}, {"latency_p95_seconds": float("nan")},
                         {"cleanup_states": {}}, {"cleanup_errors": {"j1": "FlinkError"}},
                         {"flink": {}}, {"stream_stopped_during_observation": True}):
            with self.subTest(override=override):
                self.assertTrue(replay.acceptance_issues({**self.report, **override}))
        for field, value in (("job_id", "other"), ("state", "FAILED"), ("completed_during_measurement", 0),
                             ("failed_during_measurement", 1)):
            with self.subTest(field=field), patch.dict(self.report["flink"]["cdc"], {field: value}):
                self.assertTrue(replay.acceptance_issues(self.report))

    def test_cleanup_waits_for_restored_job_and_leaves_unrelated_jobs_alone(self):
        self.report["jobs"]["restored_cdc"] = "j2"
        flink = Mock()

        def overview(state):
            return [{"jid": "j1", "state": "FINISHED"}, {"jid": "j2", "state": state},
                    {"jid": "unrelated", "state": "RUNNING"}]

        flink.overview.side_effect = [overview(state) for state in ("RUNNING", "CANCELLING", "CANCELLING", "CANCELED")]
        with patch.object(replay.time, "sleep") as sleep:
            replay.cleanup_jobs(flink, self.report)
        flink.cancel.assert_called_once_with("j2")
        sleep.assert_called_once()
        self.assertEqual(self.report["cleanup_states"], {"j1": "FINISHED", "j2": "CANCELED"})
        self.assertEqual(replay.acceptance_issues(self.report), [])

    def test_missing_failed_or_stuck_job_cannot_pass_cleanup(self):
        for state in ("CANCELLING", "FAILED", None):
            with self.subTest(state=state):
                report = self.report.copy()
                flink = Mock()
                flink.overview.return_value = [{"jid": "j1", "state": state}] if state else []
                replay.cleanup_jobs(flink, report, timeout=0)
                self.assertIn("j1", report["cleanup_errors"])
                self.assertIn("CLEANUP_UNCONFIRMED", replay.acceptance_issues(report))

    def test_timeout_is_relative_to_last_batch_start(self):
        clock = Mock()
        clock.monotonic.return_value = 0

        def sleep(seconds):
            clock.monotonic.return_value += seconds

        def emit(source, run_id, events, table):
            return clock.monotonic(), [{"event_id": event} for event in events]

        clock.sleep.side_effect = sleep
        report = {}
        with (patch.object(replay, "time", clock), patch.object(replay, "emit_events", emit),
              patch.object(replay, "read_serving"), patch.object(replay, "taskmanager_sample", return_value={})):
            matched = replay.observe(MagicMock(), {}, None, None, list(range(6)), "test", 1, 3, 2,
                                     report, "orders", None, set())
        self.assertFalse(matched)
        self.assertEqual(report["committed"], 6)
        self.assertEqual(report["peak_pending"], 6)
        self.assertIsNone(report["first_visible_seconds"])
        self.assertIsNone(report["drain_seconds"])
        self.assertAlmostEqual(clock.monotonic(), 5)


class MetricPoolTest(unittest.TestCase):
    def setUp(self):
        self.pool = semantic.QueryConnectionPool(1, acquire_timeout=0)
        self.addCleanup(self.pool.close)
        self.first, self.second = MagicMock(open=True), MagicMock(open=True)
        factory = patch.object(semantic, "connect", side_effect=[self.first, self.second])
        self.connect = factory.start()
        self.addCleanup(factory.stop)
        self.execute = self.first.cursor.return_value.__enter__.return_value.execute
        self.second.cursor.return_value.__enter__.return_value.fetchall.return_value = [{"metric": 12}]

    def prime(self):
        with self.pool.connection() as lease:
            self.assertIs(lease, self.first)

    def test_closed_connection_is_not_leased(self):
        self.prime()
        self.first.open = False
        self.assertEqual(self.pool.fetch_metrics("SELECT 12", ()), [{"metric": 12}])
        self.execute.assert_not_called()
        self.first.close.assert_not_called()

    def test_retry_only_once_on_disconnected_reused_session(self):
        self.prime()
        self.execute.side_effect = OperationalError(2013, "lost connection")
        self.first.close.side_effect = OSError("broken socket")
        self.assertEqual(self.pool.fetch_metrics("SELECT 12", ()), [{"metric": 12}])
        self.assertEqual(self.connect.call_count, 2)
        self.execute.assert_called_once()
        self.first.close.assert_called_once()

    def test_second_disconnect_is_returned_to_caller_and_slot_released(self):
        self.prime()
        self.execute.side_effect = OperationalError(2006, "gone")
        self.second.cursor.return_value.__enter__.return_value.execute.side_effect = OperationalError(2013, "lost")
        with self.assertRaisesRegex(OperationalError, "lost"):
            self.pool.fetch_metrics("SELECT 12", ())
        self.assertEqual(self.connect.call_count, 2)
        self.assertEqual(self.pool.slots.qsize(), 1)

    def test_no_retry_for_new_session_query_error_or_timeout(self):
        for warm, code, cause in ((False, 2013, None), (True, 1054, None), (True, 2013, TimeoutError())):
            with self.subTest(warm=warm, code=code):
                self.connect.reset_mock()
                self.connect.side_effect = [self.first]
                if warm:
                    self.prime()
                error = OperationalError(code, "original")
                error.__context__ = cause
                self.execute.side_effect = error
                self.first.close.side_effect = OSError("close failed")
                with self.assertRaisesRegex(OperationalError, "original"):
                    self.pool.fetch_metrics("SELECT 12", ())
                self.connect.assert_called_once()
                self.assertEqual(self.pool.slots.qsize(), 1)
