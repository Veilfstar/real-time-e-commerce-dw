import os
import subprocess
import unittest
from unittest.mock import Mock, patch

from ecommerce import auto_recovery as recovery, checkpoint_manifest as manifest


OWNER = "a" * 32
SCAN = f"""/test/{OWNER}/chk-7/_metadata: CORRUPT blockpool BP-1 block blk_123
Status: CORRUPT
 Missing blocks: 0
 Corrupt blocks: 1
"""


class PaymentRecoveryTests(unittest.TestCase):
    def test_identify_damaged_owner_on_fsck_nonzero(self):
        error = subprocess.CalledProcessError(1, "fsck", output=SCAN)
        with patch.object(manifest, "hdfs", side_effect=error):
            self.assertEqual(manifest.damaged_owners("hdfs://node/test"), {OWNER})

    def test_incomplete_scan_or_unattributed_damage_stops_recovery(self):
        for scan in ("", SCAN.replace(OWNER, "unknown"), SCAN.replace("Missing blocks: 0", "Missing blocks: 1"),
                     SCAN.replace("Corrupt blocks: 1", "Corrupt blocks: 2")):
            with self.subTest(scan=scan), patch.object(manifest, "hdfs", return_value=scan):
                with self.assertRaises(RuntimeError):
                    manifest.damaged_owners("hdfs://node/test")

    @patch.object(recovery, "payment_inputs")
    @patch.dict(os.environ, MYSQL_DATABASE="shop_test", DORIS_DATABASE="shop_test")
    def test_damage_is_blocked_by_default_and_outside_payment(self, inputs):
        for key, opt_in in ((recovery.PAYMENT, False), ("cdc_reviews", True)):
            record = {"id": 1, "status": "RUNNING", "flink_job_id": OWNER,
                      "release_version": "test", "submission_token": "abc"}
            with (self.subTest(key=key), patch.object(recovery.control, "connect"),
                  patch.object(recovery.control, "active", return_value=record),
                  patch.object(recovery.deploy, "extension_graph", return_value={key: ()}),
                  patch.object(recovery, "Flink") as factory,
                  patch.object(recovery, "request", return_value={"slots-available": 10}),
                  patch.object(manifest, "collect", side_effect=manifest.DamagedCheckpoint({key})),
                  patch.object(recovery.control, "ensure") as submit):
                factory.return_value.overview.return_value = []
                with self.assertRaises(manifest.DamagedCheckpoint):
                    recovery.reconcile("test", apply=True, recover_payment=opt_in)
                submit.assert_not_called()
                inputs.assert_not_called()

    def test_payment_snapshot_order_is_stable_and_new_inputs_block(self):
        flink = Mock()
        source = [["ods.ods_trade_payment", 4, "2026-12-01T01:00:00"],
                  ["dwd.dwd_trade_order", 4, "2026-11-30T00:00:00"]]
        with patch("ecommerce.warehouse.catalog", return_value=[]):
            flink.run.return_value = {"rows": source}
            self.assertEqual(recovery.payment_inputs(flink, 1798358814862), sorted(source))
            for rows in (source[:1], [source[0], source[0]], [source[0], ["dwd.dwd_trade_order", 5, "2026-12-30"]]):
                flink.run.return_value = {"rows": rows}
                with self.assertRaises(RuntimeError):
                    recovery.payment_inputs(flink, 1798358814862)
