import hashlib
import unittest
from unittest.mock import Mock, patch

from ecommerce import soak, storage_startup as storage


class StartupTests(unittest.TestCase):
    scan = """Number of data-nodes: 1
 Missing blocks: 0
 Total block groups (validated): 0
 Corrupt blocks: 1
 UNDER MIN REPL'D BLOCKS: 1
/quarantine/path: CORRUPT blockpool BP-2 block blk_1
The filesystem under path '/' is CORRUPT
"""
    digest = hashlib.sha256(b"/quarantine/path blk_1").hexdigest()
    message = ("Safe mode is ON. The reported blocks 99 needs additional 1 blocks to reach the "
               "threshold 0.9990 of total blocks 100. Safe mode will be turned off automatically")

    def test_only_exact_inventory_is_eligible(self):
        self.assertEqual(storage.audit_quarantine(self.scan, 1, self.digest)["quarantined_blocks"], 1)
        for text in ("", self.scan.replace("quarantine", "warehouse"), self.scan.replace("blk_1", "blk_2"),
                     self.scan.replace("Missing blocks: 0", "Missing blocks: 1"),
                     self.scan.replace("data-nodes: 1", "data-nodes: 2"), self.scan * 2):
            with self.subTest(scan=text), self.assertRaises(RuntimeError):
                storage.audit_quarantine(text, 1, self.digest)

    def test_admin_mode_is_never_overridden(self):
        self.assertEqual(storage.startup_gap(self.message), 1)
        for message in ("Safe mode is ON. It was turned on manually.", "", "Safe mode is OFF"):
            with self.assertRaises(RuntimeError):
                storage.startup_gap(message)

    @patch.dict("os.environ", MYSQL_DATABASE="x_test", DORIS_DATABASE="x_test")
    @patch.object(storage, "safemode")
    @patch.object(storage, "hdfs")
    def test_dry_run_and_state_change_never_leave(self, hdfs, mode):
        for changed in (False, True):
            mode.side_effect = [self.message, "manual" if changed else self.message]
            hdfs.side_effect = [storage.subprocess.CalledProcessError(1, "fsck", output=self.scan),
                                *["Status: HEALTHY"] * 3]
            if changed:
                with self.assertRaises(RuntimeError):
                    storage.recover(self.digest, apply=True)
            else:
                self.assertEqual(storage.recover(self.digest)["status"], "ELIGIBLE")
            self.assertFalse(any("leave" in call.args for call in hdfs.call_args_list))


@patch.object(soak, "request", return_value={"jobs-running": 2, "slots-available": 7, "taskmanagers": 1})
class MonitorTests(unittest.TestCase):
    before = {"a": {"key": "orders", "completed": 5, "failed": 0, "restored": 1}}
    healthy = {"a": dict(before["a"], completed=6)}

    @patch.object(soak, "background")
    def test_intermediate_failure_survives_healthy_final_sample(self, background, _):
        for sample, issue in (({}, "BACKGROUND_MISSING/orders"),
                              (dict(self.before, b=self.before["a"]), "BACKGROUND_NEW_WRITER/orders"),
                              (TimeoutError(), "BACKGROUND_SAMPLE_FAILED"),
                              ({"a": dict(self.before["a"], completed=1)}, "BACKGROUND_UNHEALTHY/orders")):
            monitor = soak.BackgroundMonitor(self.before, 120)
            background.side_effect = [sample, self.healthy]
            monitor.sample(Mock())
            after = monitor.sample(Mock())
            self.assertFalse(soak.background_issues(self.before, after))
            self.assertIn(issue, monitor.issues)

    @patch.object(soak.time, "monotonic", side_effect=[0, 15, 30, 45])
    @patch.object(soak, "background")
    def test_short_pause_allowed_but_stall_is_retained(self, background, clock, _):
        monitor = soak.BackgroundMonitor(self.before, 30)
        background.side_effect = [self.before, self.before, self.healthy]
        monitor.sample(Mock())
        self.assertFalse(monitor.issues)
        monitor.sample(Mock())
        monitor.sample(Mock())
        self.assertEqual(monitor.issues, {"BACKGROUND_STALLED/orders"})
        self.assertEqual(monitor.readings[-1]["max_idle_seconds"], 0)
