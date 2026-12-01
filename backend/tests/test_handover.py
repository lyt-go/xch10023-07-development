"""In-flight handover contracts: eligibility, scoped re-issue and single completion."""

import os
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

from fastapi import HTTPException

from app.dispatch_feature import (
    Delivery,
    HandoverRequest,
    Lease,
    Receipt,
    Takeover,
    acknowledge,
    claim,
    enqueue,
    handover_detail,
    job_detail,
    jobs,
    open_handover,
    approve_handover,
    takeover as take_over_job,
)
from app.services import service_for


class HandoverTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(
            patch.dict(
                os.environ,
                {
                    "DISPATCH_DB": str(Path(temp) / "deliveries.db"),
                    "WORKBENCH_DB": str(Path(temp) / "workbench.db"),
                },
            )
        )
        self.handover = service_for("handover")

    # ------------------------------------------------------------------
    def _claimed(self, reference: str, worker: str) -> dict:
        job = enqueue(Delivery(reference=reference, message=f"{reference} 内容"))
        lease = claim(Lease(worker=worker))
        self.assertEqual(lease["id"], job["id"])
        return lease

    def _future(self, seconds: int = 30) -> str:
        return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(time.time() + seconds))

    def _past(self, seconds: int = 30) -> str:
        return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(time.time() - seconds))

    def _handover(self, original: str, successor: str, effective_at: str, **kwargs):
        entry, missing = self.handover.create_entry(
            {
                "交出节点": original,
                "接手节点": successor,
                "生效时刻": effective_at,
                **kwargs,
            }
        )
        self.assertEqual(missing, [])
        approved, message = self.handover.run_action(entry["id"], "完成交接")
        self.assertIsNotNone(approved, message)
        return approved

    # ------------------------------------------------------------------
    def test_handover_only_covers_handing_over_node(self):
        h7 = self._claimed("H7", "N5")
        h9 = self._claimed("H9", "N9")

        handover = self._handover("N5", "N7", self._past())

        h7_row = job_detail(h7["id"])
        h9_row = job_detail(h9["id"])
        self.assertEqual(h7_row["handover_id"], handover["id"])
        self.assertEqual(h7_row["successor"], "N7")
        self.assertIsNone(h9_row["handover_id"])
        self.assertEqual(h9_row["worker"], "N9")
        # The same-group peer keeps its own lease untouched.
        self.assertEqual(h9_row["state"], "执行中")
        self.assertGreater(h9_row["expires"], time.time())

        # N9 can still finish under its original lease.
        done = acknowledge(h9["id"], Receipt(token=h9["token"]))
        self.assertEqual(done["completed_by"], "N9")

    def test_successor_completes_and_result_is_singular(self):
        h7 = self._claimed("H7", "N5")
        self._handover("N5", "N7", self._past())

        done = acknowledge(h7["id"], Receipt(worker="N7"))
        self.assertEqual(done["state"], "已完成")
        self.assertEqual(done["completed_by"], "N7")
        self.assertEqual(done["completion_count"], 1)

        # A second, different receipt cannot overwrite the single result.
        with self.assertRaises(HTTPException) as error:
            acknowledge(h7["id"], Receipt(worker="N5"))
        self.assertEqual(error.exception.status_code, 409)

        row = job_detail(h7["id"])
        self.assertEqual(row["completion"]["by"], "N7")
        self.assertEqual(row["责任承担者"], "N7")
        self.assertEqual(row["completion_count"], 1)
        self.assertEqual(row["state"], "已完成")

    def test_late_original_receipt_is_rejected_with_eligibility(self):
        h7 = self._claimed("H7", "N5")
        handover = self._handover("N5", "N7", self._past())

        with self.assertRaises(HTTPException) as error:
            acknowledge(h7["id"], Receipt(token=h7["token"]))
        self.assertEqual(error.exception.status_code, 409)
        detail = error.exception.detail
        self.assertEqual(detail["responsible"], "N7")
        self.assertIsNotNone(detail["eligible_at"])

        # The delivery is still open and the successor can complete it once.
        done = acknowledge(h7["id"], Receipt(worker="N7"))
        self.assertEqual(done["completed_by"], "N7")

        receipts = job_detail(h7["id"])["handover_receipts"]
        self.assertTrue(any(r["accepted"] and r["node"] == "N7" for r in receipts))
        self.assertTrue(
            any(not r["accepted"] and r["role"] == "原节点" for r in receipts)
        )

        # Both parties can look up when the successor became eligible.
        detail_view = handover_detail(handover["id"])
        self.assertEqual(detail_view["接手资格状态"], "已生效")
        self.assertIsNotNone(detail_view["接手资格生效时刻"])
        self.assertEqual(len(detail_view["办结投递"]), 1)
        self.assertEqual(detail_view["办结投递"][0]["责任承担者"], "N7")

    def test_switch_time_ack_and_takeover_together(self):
        h7 = self._claimed("H7", "N5")
        h9 = self._claimed("H9", "N9")
        effective = self._future(20)
        handover = self._handover("N5", "N7", effective)

        # Before the switch instant the successor has no eligibility.
        with self.assertRaises(HTTPException) as error:
            acknowledge(h7["id"], Receipt(worker="N7"))
        self.assertEqual(error.exception.status_code, 409)
        with self.assertRaises(HTTPException) as error:
            take_over_job(h7["id"], Takeover(worker="N7"))
        self.assertEqual(error.exception.status_code, 409)
        self.assertIn("生效", error.exception.detail)

        self.assertEqual(
            handover_detail(handover["id"])["接手资格状态"], "待生效"
        )

        # Move to the switch instant: successor acquires and the old node's
        # late receipt is no longer accepted.
        real_time = time.time
        with patch("app.dispatch_feature.time.time", return_value=real_time() + 21):
            taken = take_over_job(h7["id"], Takeover(worker="N7"))
            self.assertEqual(taken["worker"], "N7")
            self.assertIsNotNone(taken["token"])
            self.assertEqual(
                handover_detail(handover["id"])["接手资格状态"], "已生效"
            )
            with self.assertRaises(HTTPException):
                acknowledge(h7["id"], Receipt(token=h7["token"]))
            done = acknowledge(h7["id"], Receipt(token=taken["token"]))
            self.assertEqual(done["completed_by"], "N7")

            # H9 stayed with N9 on its original lease the whole time.
            h9_row = job_detail(h9["id"])
            self.assertEqual(h9_row["worker"], "N9")
            self.assertIsNone(h9_row["handover_id"])
            self.assertEqual(h9_row["state"], "执行中")

        h9_row = job_detail(h9["id"])
        self.assertIsNone(h9_row["handover_id"])
        self.assertIsNone(h9_row["completed_by"])
        acknowledge(h9["id"], Receipt(token=h9["token"]))
        self.assertEqual(job_detail(h9["id"])["completed_by"], "N9")
        self.assertEqual(job_detail(h7["id"])["completion_count"], 1)

    def test_repeated_approval_confirms_once(self):
        h7 = self._claimed("H7", "N5")
        handover = self._handover("N5", "N7", self._past())

        first = job_detail(h7["id"])
        # Approving the same handover again must not rotate the lease or
        # enqueue a second confirmation.
        approved = self.handover.run_action(handover["id"], "完成交接")
        self.assertIsNotNone(approved[0], approved[1])
        approve_handover(handover["id"])
        second = job_detail(h7["id"])
        self.assertEqual(first["reissue_count"], second["reissue_count"])
        self.assertEqual(first["reissue_count"], 1)
        self.assertEqual(second["state"], "执行中")

        done = acknowledge(h7["id"], Receipt(worker="N7"))
        self.assertEqual(done["completion_count"], 1)

    def test_completed_delivery_is_not_dispatched_again(self):
        h7 = self._claimed("H7", "N5")
        acknowledge(h7["id"], Receipt(token=h7["token"], result="原节点先办完"))
        self._handover("N5", "N7", self._past())

        row = job_detail(h7["id"])
        self.assertEqual(row["completed_by"], "N5")
        self.assertEqual(row["completion"]["result"], "原节点先办完")
        self.assertIsNone(row["successor"])
        self.assertEqual(row["reissue_count"], 0)

        # Nobody can claim or take over the closed delivery.
        with self.assertRaises(HTTPException):
            claim(Lease(worker="N7"))
        with self.assertRaises(HTTPException):
            take_over_job(h7["id"], Takeover(worker="N7"))
        with self.assertRaises(HTTPException):
            acknowledge(h7["id"], Receipt(worker="N7"))
        self.assertEqual(job_detail(h7["id"])["completion_count"], 1)

    def test_scheduler_switch_blocks_original_and_allows_successor(self):
        h7 = self._claimed("H7", "N5")
        effective = self._future(15)
        self._handover("N5", "N7", effective)

        real_time = time.time
        # Just after the switch instant, but before the original lease expires.
        with patch("app.dispatch_feature.time.time", return_value=real_time() + 16):
            with self.assertRaises(HTTPException) as error:
                claim(Lease(worker="N5"))
            self.assertEqual(error.exception.status_code, 409)
            with self.assertRaises(HTTPException):
                acknowledge(h7["id"], Receipt(token=h7["token"]))
            # The successor may continue immediately; the old lease does not
            # block it once the handover itself is effective.
            lease = claim(Lease(worker="N7"))
            self.assertEqual(lease["id"], h7["id"])
            self.assertEqual(
                acknowledge(h7["id"], Receipt(token=lease["token"]))["completed_by"],
                "N7",
            )

    def test_work_claimed_after_switch_stays_with_new_holder(self):
        h7 = self._claimed("H7", "N5")
        self._handover("N5", "N7", self._past())
        # A delivery that arrives after the switch is not part of the earlier
        # in-flight set, even when the same node picks it up.
        fresh = self._claimed("NEW", "N5")

        row = job_detail(fresh["id"])
        self.assertIsNone(row["handover_id"])
        self.assertIsNone(row["successor"])
        done = acknowledge(fresh["id"], Receipt(token=fresh["token"]))
        self.assertEqual(done["completed_by"], "N5")
        self.assertEqual(job_detail(h7["id"])["completed_by"], None)

    def test_revocation_returns_delivery_to_original(self):
        h7 = self._claimed("H7", "N5")
        handover = self._handover("N5", "N7", self._past())
        self.assertEqual(job_detail(h7["id"])["worker"], "N7")

        revoked, message = self.handover.run_action(handover["id"], "撤回记录")
        self.assertIsNotNone(revoked, message)
        row = job_detail(h7["id"])
        self.assertIsNone(row["handover_id"])
        self.assertEqual(row["worker"], "N5")

        # The original node must claim again; its old token is retired.
        with self.assertRaises(HTTPException):
            acknowledge(h7["id"], Receipt(token=h7["token"]))
        lease = claim(Lease(worker="N5"))
        acknowledge(h7["id"], Receipt(token=lease["token"]))

    def test_claim_before_switch_keeps_original_eligible(self):
        h7 = self._claimed("H7", "N5")
        self._handover("N5", "N7", self._future(30))

        # Before the switch moment the successor cannot claim the in-flight job.
        with self.assertRaises(HTTPException):
            claim(Lease(worker="N7"))
        # And the original's lease remains valid.
        done = acknowledge(h7["id"], Receipt(token=h7["token"]))
        self.assertEqual(done["completed_by"], "N5")

    def test_queue_api_handover_lookup_and_openapi(self):
        from app.dispatch_feature import node_eligibility, open_handover

        payload = open_handover(
            HandoverRequest.model_validate(
                {"交出节点": "N5", "接手节点": "N7", "生效时刻": self._past()}
            )
        )
        self.assertEqual(payload["status"], "已确认")
        self.assertIsNotNone(payload["接手资格生效时刻"])

        lookup = handover_detail(payload["id"])
        self.assertEqual(lookup["接手资格状态"], "已生效")

        node = node_eligibility("N7")
        self.assertEqual(node["items"][0]["接手资格状态"], "已生效")
        self.assertEqual(node["items"][0]["接手节点"], "N7")

        from app.main import app

        schema = app.openapi()
        paths = set(schema["paths"])
        self.assertIn("/api/dispatch/handovers", paths)
        self.assertIn("/api/dispatch/handovers/{handover_id}", paths)
        self.assertIn("/api/dispatch/jobs/{job_id}/takeover", paths)
        self.assertIn("/api/dispatch/nodes/{node}/eligibility", paths)


if __name__ == "__main__":
    unittest.main()
