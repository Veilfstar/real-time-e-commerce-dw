import hashlib
import os
import unittest
from unittest.mock import MagicMock, patch

from ecommerce import compact_replay as compact, control, soak


class CompactReplayTests(unittest.TestCase):
    def setUp(self):
        token = hashlib.sha256(b"run_one").hexdigest()[:12]
        self.report = dict(run_id="run_one", namespace=f"latency_{token}_scenario",
                           workload="orders", accepted=True, jobs={"source": "old"}, visible=5)

    def test_threshold_is_per_bucket(self):
        self.assertFalse(compact.plan([{"small": 2}, {"small": 2}], 3))
        self.assertTrue(compact.plan([{"small": 3}, {"small": 1}], 3))
        with self.assertRaises(ValueError):
            compact.plan([{"small": 1}], 1)

    @patch.object(compact, "run")
    def test_soak_maintenance_only_after_acceptance(self, run):
        summary = {"accepted": False, "issues": []}
        soak.compact_after(summary, {})
        run.assert_not_called()
        summary["accepted"] = True
        run.side_effect = [{"tables": {}}, RuntimeError("fingerprint changed")]
        with self.assertRaises(RuntimeError):
            soak.compact_after(summary, {w: {"workload": w} for w in soak.WORKLOADS})
        self.assertFalse(summary["accepted"])
        self.assertEqual(summary["maintenance"]["status"], "FAILED")
        self.assertIn("orders", summary["maintenance"]["workloads"])
        run.assert_called_with({"workload": "order_items"}, apply=True)

    @patch.object(compact.replay_latency, "acceptance_issues", return_value=[])
    def test_targets_are_derived_not_taken_from_report(self, _):
        token, tables = compact.targets(self.report)
        self.assertEqual(len(tables), 3)
        self.assertTrue(all(ref.startswith("staging.latency_" + token + "_") for ref in tables))
        for override in ({"namespace": "dwd"}, {"accepted": False}, {"item_mutations": {"rows": 1}},
                         {"workload": "reviews"}, {"run_id": "run.test"}):
            with self.subTest(override=override), self.assertRaises(ValueError):
                compact.targets(dict(self.report, **override))

    @patch.dict(os.environ, PAIMON_WAREHOUSE="hdfs://host/test", MYSQL_DATABASE="shop_test")
    def test_active_writer_and_content_mismatch_block_maintenance(self):
        with (patch.object(control, "connect"), patch.object(control, "lock"),
              patch.object(compact.warehouse, "catalog", return_value=[]),
              patch.object(compact.replay_latency, "acceptance_issues", return_value=[]),
              patch.object(compact, "Flink") as factory, patch.object(compact, "inventory") as inventory,
              patch.object(compact, "verify_snapshot") as verify, patch.object(compact.maintenance, "compact_table") as call):
            flink = factory.return_value
            flink.overview.return_value = [{"state": "RUNNING", "jid": "old", "name": "source"}]
            with self.assertRaisesRegex(RuntimeError, "active"):
                compact.run(self.report, apply=True)
            flink.overview.return_value = []
            inventory.return_value = {ref: [{"small": 3}] for ref in compact.targets(self.report)[1]}
            compact.run(self.report)
            call.assert_not_called()
            verify.side_effect = [{"content": {"rows": 5, "sha256": h}} for h in ("first", "different")]
            call.return_value = ("job", "FINISHED")
            with self.assertRaisesRegex(RuntimeError, "Data changed"):
                compact.run(self.report, apply=True)
            call.assert_called_once()

    @patch.dict(os.environ, CONTROL_DATABASE="control_test")
    def test_database_disconnect_does_not_mask_original_failure(self):
        cursor = MagicMock()
        cursor.fetchone.return_value = {"acquired": 1}
        cursor.execute.side_effect = [None, OSError("disconnected")]
        with self.assertRaisesRegex(RuntimeError, "original"):
            with control.lock(cursor, "job"):
                raise RuntimeError("original")
