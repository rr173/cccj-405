#!/usr/bin/env python3
"""Small standard-library integration tests for the service protocol.

The main ordered scenario is ``simulate.py``.  This file additionally covers the
interrupted final-field path and revocation rejection without needing the full
receiver-process orchestration.
"""

from __future__ import annotations

import sys
import tempfile
import unittest
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from protocol import hash_object  # noqa: E402
from simulate import ServiceError, ServiceProcess, free_port  # noqa: E402


class ServiceProtocolTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.temp_dir = tempfile.TemporaryDirectory(prefix="mall-broadcast-test-")
        cls.run_dir = Path(cls.temp_dir.name)
        cls.port = free_port()
        cls.admin_token = "admin-test-" + uuid.uuid4().hex
        cls.zone_tokens = {"zone-a": "zone-a-test-token"}
        cls.service = ServiceProcess(cls.run_dir, cls.port, cls.admin_token, cls.zone_tokens)
        cls.client = cls.service.start()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.service.stop()
        cls.temp_dir.cleanup()

    def _notice_and_license(self, text: str, play_seconds: float = 0.2) -> tuple[dict, dict]:
        notice = self.client.post(
            "/admin/notices",
            {"title": "测试通知", "text": text, "zones": ["zone-a"]},
        )["notice"]
        permit = self.client.post(
            f"/admin/notices/{notice['id']}/permits",
            {"zones": ["zone-a"], "play_seconds": play_seconds},
        )["permits"][0]["license"]
        return notice, permit

    def _field_fact(self, notice: dict, session_id: str, outcome: str) -> dict:
        fact = {
            "schema": "mall-receiver-playback-fact/v1",
            "fact_id": "FACT-TEST-" + uuid.uuid4().hex,
            "kind": "playback",
            "zone_id": "zone-a",
            "session_id": session_id,
            "notice_id": notice["id"],
            "text_sha256": notice["text_sha256"],
            "outcome": outcome,
            "played_seconds": 0.1,
        }
        fact["fact_sha256"] = hash_object(fact)
        return fact

    def test_interrupted_report_issues_stable_audit(self) -> None:
        notice, license_obj = self._notice_and_license("中断现场消息测试文本")
        session = self.client.post(
            "/v1/receiver/start",
            {"license_token": license_obj["license_token"]},
            token=self.zone_tokens["zone-a"],
        )["session"]
        fact = self._field_fact(notice, session["session_id"], "interrupted")
        response = self.client.post(
            f"/v1/receiver/sessions/{session['session_id']}/report",
            {"outcome": "interrupted", "fact_id": fact["fact_id"],
             "fact_sha256": fact["fact_sha256"], "fact": fact},
            token=self.zone_tokens["zone-a"],
        )
        audit = response["audit"]
        self.assertEqual(audit["outcome"], "interrupted")
        self.assertTrue(audit["audit_no"].startswith("AUD-"))
        self.assertTrue(audit["stable"])

        repeat = self.client.post(
            f"/v1/receiver/sessions/{session['session_id']}/report",
            {"outcome": "interrupted", "fact_id": fact["fact_id"],
             "fact_sha256": fact["fact_sha256"], "fact": fact},
            token=self.zone_tokens["zone-a"],
        )
        self.assertTrue(repeat["idempotent"])
        self.assertEqual(repeat["audit"]["audit_no"], audit["audit_no"])

    def test_revocation_blocks_future_start_but_keeps_audit(self) -> None:
        notice, license_obj = self._notice_and_license("撤销阻断测试文本")
        self.client.post(f"/admin/notices/{notice['id']}/revoke", {"reason": "unit test revoke"})
        with self.assertRaises(ServiceError) as ctx:
            self.client.post(
                "/v1/receiver/start",
                {"license_token": license_obj["license_token"]},
                token=self.zone_tokens["zone-a"],
            )
        self.assertEqual(ctx.exception.code, "STALE_LICENSE")

        # A session started before revocation can still report and be audited.
        notice2, license2 = self._notice_and_license("撤销后保护已开始会话文本")
        session = self.client.post(
            "/v1/receiver/start",
            {"license_token": license2["license_token"]},
            token=self.zone_tokens["zone-a"],
        )["session"]
        self.client.post(f"/admin/notices/{notice2['id']}/revoke", {"reason": "after start"})
        fact = self._field_fact(notice2, session["session_id"], "completed")
        audit = self.client.post(
            f"/v1/receiver/sessions/{session['session_id']}/report",
            {"outcome": "completed", "fact_id": fact["fact_id"],
             "fact_sha256": fact["fact_sha256"], "fact": fact},
            token=self.zone_tokens["zone-a"],
        )["audit"]
        self.assertEqual(audit["outcome"], "completed")
        self.assertTrue(audit["revocation_after_start"])

    def test_restart_preserves_state(self) -> None:
        overview_before = self.client.get("/admin/overview")
        self.client = self.service.restart()
        health = self.client.wait_health()
        self.assertTrue(health["ok"])
        overview_after = self.client.get("/admin/overview")
        self.assertEqual(len(overview_after["notices"]), len(overview_before["notices"]))
        self.assertEqual(len(overview_after["audits"]), len(overview_before["audits"]))


if __name__ == "__main__":
    unittest.main(verbosity=2)
