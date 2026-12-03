#!/usr/bin/env python3
"""Unit tests for the advertising-contract billing domain.

These tests run fully in-process against a temporary SQLite database (no
network).  They pin the settlement selection rules:

* only completed, non-excluded audits of booking-bound plays are eligible;
* at most one play per (booking, zone, minute), earliest by server start time
  and then by session id;
* the per-contract cap is applied in that same global ordering;
* late reports and audit exclusions reshuffle the paid plays, and every bill
  posts the explicit reversal/charge delta while old bills stay immutable.
"""

from __future__ import annotations

import json
import sqlite3
import sys
import tempfile
import unittest
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from billing import BillingStore  # noqa: E402
from protocol import ApiError  # noqa: E402
from slots import SlotStore  # noqa: E402

# Minimal base tables mirroring the columns the billing engine joins on.
BASE_SCHEMA = """
CREATE TABLE zones (id TEXT PRIMARY KEY, label TEXT NOT NULL, token TEXT NOT NULL);
CREATE TABLE notices (id TEXT PRIMARY KEY, title TEXT, text TEXT, target_zones TEXT,
                      status TEXT NOT NULL, created_at REAL);
CREATE TABLE grants (
    id TEXT PRIMARY KEY, notice_id TEXT NOT NULL, zone_id TEXT NOT NULL,
    license_id TEXT, license_token TEXT, epoch INTEGER DEFAULT 1, status TEXT,
    play_seconds REAL DEFAULT 1.0, issued_at REAL, expires_at REAL,
    started_session_id TEXT, revoked_at REAL, revocation_id TEXT,
    revocation_note TEXT, booking_id TEXT
);
CREATE TABLE sessions (
    id TEXT PRIMARY KEY, grant_id TEXT NOT NULL, notice_id TEXT NOT NULL,
    zone_id TEXT NOT NULL, license_id TEXT, status TEXT, clip_seconds REAL,
    authorized_seconds REAL, started_at REAL NOT NULL, deadline_at REAL,
    local_started_at REAL, local_finished_at REAL, finished_at REAL,
    outcome TEXT, fact_id TEXT, fact_sha256 TEXT, fact_json TEXT,
    report_json TEXT, audit_no TEXT, capacity_loan_id TEXT,
    booking_id TEXT, slot_minute INTEGER
);
CREATE TABLE audits (
    audit_no TEXT PRIMARY KEY, session_id TEXT NOT NULL UNIQUE,
    notice_id TEXT NOT NULL, zone_id TEXT NOT NULL, outcome TEXT NOT NULL,
    text_sha256 TEXT, fact_sha256 TEXT, revocation_after_start INTEGER DEFAULT 0,
    created_at REAL NOT NULL, payload_json TEXT NOT NULL
);
"""


def _op(tag: str) -> str:
    return f"OP-{tag}-{uuid.uuid4().hex[:8]}"


class BillingDomainTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory(prefix="billing-test-")
        self.conn = sqlite3.connect(":memory:")
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript(BASE_SCHEMA)
        for zid in ("zone-a", "zone-b"):
            self.conn.execute("INSERT INTO zones(id,label,token) VALUES(?,?,?)",
                              (zid, zid, "t"))
        self.conn.execute(
            "INSERT INTO notices(id,title,text,target_zones,status,created_at) "
            "VALUES('N-1','t','hello','[]','active',1.0)")
        self.events: list[tuple[str, dict]] = []
        self.slots = SlotStore(self.conn, lambda t, i, p: self.events.append((t, p)))
        self.billing = BillingStore(self.conn, lambda t, i, p: self.events.append((t, p)))
        self._audit_seq = 0

    def tearDown(self) -> None:
        self.conn.close()
        self.tmp.cleanup()

    # ------------------------------------------------------------- fixtures
    def _confirmed_booking(self, holder: str, segments: list[dict] | None = None) -> str:
        # Each fixture booking gets its own disjoint initial allotment so the
        # non-overlapping root constraint stays satisfied.
        self._root_counter = getattr(self, "_root_counter", 0) + 1
        base = self._root_counter * 1000
        segments = segments or [{"zone_id": "zone-a", "start": base, "end": base + 100}]
        root = self.slots.register_initial({
            "operation_id": _op("ROOT"), "holder": holder, "segments": segments,
        })["grant"]["grant_id"]
        booking = self.slots.book({
            "operation_id": _op("BK"), "holder": holder, "segments": segments,
        })["booking"]
        self.slots.confirm(booking["booking_id"], {"operation_id": _op("CF")})
        return booking["booking_id"]

    def _play(self, sid: str, booking_id: str, zone: str, minute: int,
              started_at: float, outcome: str | None = "completed") -> str | None:
        """Insert a grant/session and (for a final outcome) its audit."""
        self.conn.execute(
            "INSERT INTO grants(id,notice_id,zone_id,license_token,status,play_seconds,"
            "issued_at,booking_id) VALUES(?,?,?,?,?,1.0,?,?)",
            (f"G-{sid}", "N-1", zone, f"LIC-{sid}", outcome or "started",
             started_at, booking_id),
        )
        self.conn.execute(
            "INSERT INTO sessions(id,grant_id,notice_id,zone_id,status,clip_seconds,"
            "authorized_seconds,started_at,deadline_at,outcome,booking_id,slot_minute) "
            "VALUES(?,?,?,?,?,1.0,5.0,?,?,?,?,?)",
            (sid, f"G-{sid}", "N-1", zone, outcome or "started", started_at,
             started_at + 5.0, outcome, booking_id, minute),
        )
        if outcome is None:
            return None
        self._audit_seq += 1
        audit_no = f"AUD-T-{self._audit_seq:04d}"
        self.conn.execute(
            "INSERT INTO audits(audit_no,session_id,notice_id,zone_id,outcome,"
            "text_sha256,fact_sha256,created_at,payload_json) "
            "VALUES(?,?,?,?,?,?,?,?,?)",
            (audit_no, sid, "N-1", zone, outcome, "th", "fh", started_at + 1.0,
             json.dumps({"audit_no": audit_no, "session_id": sid})),
        )
        return audit_no

    def _contract(self, bookings: list[tuple[str, int]], cap: int,
                  operation_id: str = "OP-CONTRACT-1") -> dict:
        return self.billing.register_contract({
            "operation_id": operation_id,
            "notice_id": "N-1", "payer": "advertiser-x",
            "max_paid_count": cap,
            "bookings": [{"booking_id": b, "unit_price_cents": p} for b, p in bookings],
        })["contract"]

    # ------------------------------------------------------------- tests
    def test_contract_validation_rules(self) -> None:
        self.slots.register_initial({
            "operation_id": _op("ROOT-HELD"), "holder": "h1",
            "segments": [{"zone_id": "zone-a", "start": 0, "end": 10}],
        })
        held = self.slots.book({
            "operation_id": _op("HELD"), "holder": "h1",
            "segments": [{"zone_id": "zone-a", "start": 0, "end": 10}],
        })["booking"]
        with self.assertRaises(ApiError) as ctx:
            self._contract([(held["booking_id"], 100)], 1)
        self.assertEqual(ctx.exception.code, "BOOKING_NOT_CONFIRMED")

        b1 = self._confirmed_booking("h1")
        with self.assertRaises(ApiError) as ctx:
            self.billing.register_contract({
                "operation_id": _op("C-BAD"), "notice_id": "N-1", "payer": "p",
                "max_paid_count": 1,
                "bookings": [{"booking_id": b1, "unit_price_cents": 0}],
            })
        self.assertEqual(ctx.exception.code, "INVALID_AMOUNT")
        with self.assertRaises(ApiError) as ctx:
            self.billing.register_contract({
                "operation_id": _op("C-BAD2"), "notice_id": "N-1", "payer": "p",
                "max_paid_count": 1,
                "bookings": [{"booking_id": b1, "unit_price_cents": 1.5}],
            })
        self.assertEqual(ctx.exception.code, "INVALID_AMOUNT")
        with self.assertRaises(ApiError) as ctx:
            self.billing.register_contract({
                "operation_id": _op("C-BAD3"), "notice_id": "N-MISSING", "payer": "p",
                "max_paid_count": 1,
                "bookings": [{"booking_id": b1, "unit_price_cents": 100}],
            })
        self.assertEqual(ctx.exception.code, "NOTICE_NOT_FOUND")

        self._contract([(b1, 100)], 1)
        with self.assertRaises(ApiError) as ctx:
            self._contract([(b1, 200)], 1, operation_id=_op("C2"))
        self.assertEqual(ctx.exception.code, "BOOKING_ALREADY_CONTRACTED")

    def test_only_completed_bound_audits_eligible_and_per_slot_dedup(self) -> None:
        b1 = self._confirmed_booking("h1")
        b2 = self._confirmed_booking("h2")
        self._contract([(b1, 100), (b2, 200)], cap=5)

        a1 = self._play("S-1", b1, "zone-a", 10, started_at=100.0)
        a2 = self._play("S-2", b1, "zone-a", 10, started_at=105.0)  # same slot, later
        a3 = self._play("S-3", b2, "zone-a", 11, started_at=110.0)
        self._play("S-4", b1, "zone-b", 12, started_at=115.0, outcome="interrupted")
        self._play("S-5", b1, "zone-a", 13, started_at=120.0, outcome=None)  # not reported

        due = self.billing.current_due()
        self.assertEqual([e["audit_no"] for e in due], [a1, a3])
        entry = due[0]
        self.assertEqual((entry["booking_id"], entry["zone_id"], entry["minute"],
                          entry["payer"], entry["payee"], entry["amount_cents"]),
                         (b1, "zone-a", 10, "advertiser-x", "h1", 100))

    def test_tie_breaks_by_session_id_ascending(self) -> None:
        b1 = self._confirmed_booking("h1")
        self._contract([(b1, 100)], cap=5)
        win = self._play("S-ZZZ", b1, "zone-a", 10, started_at=100.0)
        first = self._play("S-AAA", b1, "zone-a", 10, started_at=100.0)
        due = self.billing.current_due()
        self.assertEqual(len(due), 1)
        self.assertEqual(due[0]["audit_no"], first)
        self.assertNotEqual(win, first)

    def test_late_report_moves_paid_slot_to_another_booking(self) -> None:
        b1 = self._confirmed_booking("h1")
        b2 = self._confirmed_booking("h2")
        self._contract([(b1, 100), (b2, 200)], cap=1)

        a1 = self._play("S-1", b1, "zone-a", 10, started_at=100.0)
        self._play("S-2", b2, "zone-a", 11, started_at=110.0)
        due = self.billing.current_due()
        self.assertEqual([e["audit_no"] for e in due], [a1])

        bill1 = self.billing.issue_bill({"operation_id": "OP-BILL-1"})["bill"]
        self.assertEqual([(l["kind"], l["amount_cents"]) for l in bill1["lines"]],
                         [("charge", 100)])

        # A play that actually started earlier only reports now (receiver was
        # offline).  It wins the global ordering and takes the single paid slot
        # away from booking b1.
        late = self._play("S-3", b2, "zone-a", 10, started_at=90.0)
        due2 = self.billing.current_due()
        self.assertEqual([e["audit_no"] for e in due2], [late])
        pending = self.billing.workspace()["pending_delta"]
        self.assertEqual(sorted((l["kind"], l["amount_cents"], l["booking_id"])
                                for l in pending),
                         sorted([("reversal", -100, b1), ("charge", 200, b2)]))

        bill2 = self.billing.issue_bill({"operation_id": "OP-BILL-2"})["bill"]
        self.assertEqual(bill2["total_amount_cents"], 100)
        self.assertEqual(sorted((l["booking_id"], l["kind"], l["amount_cents"])
                                for l in bill2["lines"]),
                         sorted([(b1, "reversal", -100), (b2, "charge", 200)]))

        # Bill 1 stays byte-identical after being partially reversed.
        again1 = self.billing.get_bill(bill1["bill_id"])["bill"]
        self.assertEqual(again1["lines"], bill1["lines"])
        self.assertEqual(again1["total_amount_cents"], 100)

        posted = self.billing.workspace()["posted"]
        self.assertEqual(len(posted), 1)
        self.assertEqual(posted[0]["audit_no"], late)

    def test_late_report_swap_same_slot_posts_zero_total_bill(self) -> None:
        b1 = self._confirmed_booking("h1")
        self._contract([(b1, 100)], cap=2)
        first = self._play("S-1", b1, "zone-a", 10, started_at=100.0)
        self.billing.issue_bill({"operation_id": "OP-B1"})
        # Earlier play on the exact same slot reports late: same booking/zone/minute.
        earlier = self._play("S-0", b1, "zone-a", 10, started_at=90.0)
        self.assertEqual(
            [e["audit_no"] for e in self.billing.current_due()], [earlier])
        bill = self.billing.issue_bill({"operation_id": "OP-B2"})["bill"]
        self.assertEqual(bill["total_amount_cents"], 0)
        self.assertEqual([(l["kind"], l["audit_no"], l["amount_cents"]) for l in bill["lines"]],
                         [("reversal", first, -100), ("charge", earlier, 100)])

    def test_exclusion_reshuffles_and_keeps_original_audit(self) -> None:
        b1 = self._confirmed_booking("h1")
        b2 = self._confirmed_booking("h2")
        self._contract([(b1, 100), (b2, 200)], cap=1)
        first = self._play("S-1", b1, "zone-a", 10, started_at=100.0)
        second = self._play("S-2", b2, "zone-a", 11, started_at=110.0)
        self.billing.issue_bill({"operation_id": "OP-B1"})

        with self.assertRaises(ApiError) as ctx:
            self.billing.exclude_audit("AUD-MISSING", {"operation_id": _op("EX0"),
                                                       "reason": "x"})
        self.assertEqual(ctx.exception.code, "AUDIT_NOT_FOUND")
        self.billing.exclude_audit(first, {"operation_id": "OP-EX-1",
                                           "reason": "误报：未实际播出"})
        with self.assertRaises(ApiError) as ctx:
            self.billing.exclude_audit(first, {"operation_id": _op("EX2"),
                                               "reason": "again"})
        self.assertEqual(ctx.exception.code, "AUDIT_ALREADY_EXCLUDED")

        # The original playback audit remains queryable and is marked excluded.
        evidence = self.billing.get_audit_evidence(first)
        self.assertTrue(evidence["excluded"])
        self.assertEqual(evidence["audit"]["audit_no"], first)
        self.assertEqual(evidence["exclusion"]["reason"], "误报：未实际播出")

        due = self.billing.current_due()
        self.assertEqual([e["audit_no"] for e in due], [second])
        bill2 = self.billing.issue_bill({"operation_id": "OP-B2"})["bill"]
        self.assertEqual([(l["kind"], l["amount_cents"]) for l in bill2["lines"]],
                         [("reversal", -100), ("charge", 200)])
        # Evidence now points at both bills touching the excluded audit.
        refs = self.billing.get_audit_evidence(first)["bill_lines"]
        self.assertEqual({r["bill_id"] for r in refs},
                         {self.billing.list_bills()["bills"][0]["bill_id"], bill2["bill_id"]})

    def test_no_delta_creates_no_bill_and_idempotency_conflicts(self) -> None:
        b1 = self._confirmed_booking("h1")
        self._contract([(b1, 100)], cap=1)
        self._play("S-1", b1, "zone-a", 10, started_at=100.0)
        bill = self.billing.issue_bill({"operation_id": "OP-BILL-1", "note": "首期"})["bill"]

        empty = self.billing.issue_bill({"operation_id": "OP-BILL-EMPTY"})
        self.assertFalse(empty["created"])
        self.assertIsNone(empty["bill"])
        self.assertEqual(len(self.billing.list_bills()["bills"]), 1)

        # Same operation id + same content returns the stored first result.
        replay = self.billing.issue_bill({"operation_id": "OP-BILL-1", "note": "首期"})
        self.assertTrue(replay["idempotent"])
        self.assertEqual(replay["bill"]["bill_id"], bill["bill_id"])
        # Same operation id with different parameters is rejected.
        with self.assertRaises(ApiError) as ctx:
            self.billing.issue_bill({"operation_id": "OP-BILL-1", "note": "改了备注"})
        self.assertEqual(ctx.exception.code, "OPERATION_ID_CONFLICT")

        # Contract registration redelivery is idempotent even when the booking
        # list arrives in a different order; different content still conflicts.
        b2 = self._confirmed_booking("h2", [{"zone_id": "zone-b", "start": 9000, "end": 9010}])
        body = {
            "operation_id": "OP-C2", "notice_id": "N-1", "payer": "p2",
            "max_paid_count": 3,
            "bookings": [{"booking_id": b2, "unit_price_cents": 50}],
        }
        first_res = self.billing.register_contract(body)
        again_res = self.billing.register_contract({
            **body,
            "bookings": list(reversed(body["bookings"])),
        })
        self.assertTrue(again_res["idempotent"])
        self.assertEqual(again_res["contract"]["contract_id"],
                         first_res["contract"]["contract_id"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
