#!/usr/bin/env python3
"""Unit tests for sparse interval arithmetic and the slot domain.

The HTTP-level ordered scenario lives in ``slot_demo.py``.  These tests pin the
boundary-driven interval math and the trickier reclaim/booking invariants in
process against a temporary SQLite database, with no network involved.
"""

from __future__ import annotations

import sqlite3
import sys
import tempfile
import unittest
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import intervals as iv  # noqa: E402
from protocol import ApiError  # noqa: E402
from slots import SlotStore  # noqa: E402


def _op(tag: str) -> str:
    return f"OP-{tag}-{uuid.uuid4().hex[:8]}"


class IntervalMathTests(unittest.TestCase):
    def test_normalize_merges_adjacent_and_sorts(self) -> None:
        out = iv.normalize([
            {"zone_id": "z", "start": 5, "end": 9},
            {"zone_id": "z", "start": 1, "end": 5},
            {"zone_id": "a", "start": 0, "end": 2},
        ])
        self.assertEqual(out, [
            {"zone_id": "a", "start": 0, "end": 2},
            {"zone_id": "z", "start": 1, "end": 9},
        ])

    def test_subtract_and_contains(self) -> None:
        base = [{"zone_id": "z", "start": 0, "end": 100}]
        cut = [{"zone_id": "z", "start": 20, "end": 30}, {"zone_id": "z", "start": 80, "end": 95}]
        self.assertEqual(iv.subtract(base, cut), [
            {"zone_id": "z", "start": 0, "end": 20},
            {"zone_id": "z", "start": 30, "end": 80},
            {"zone_id": "z", "start": 95, "end": 100},
        ])
        self.assertTrue(iv.contains(base, cut))
        self.assertFalse(iv.contains(cut, base))

    def test_operations_are_per_zone(self) -> None:
        a = [{"zone_id": "a", "start": 0, "end": 10}]
        b = [{"zone_id": "b", "start": 0, "end": 10}]
        self.assertTrue(iv.is_empty(iv.intersect(a, b)))
        self.assertEqual(iv.union(a, b), [
            {"zone_id": "a", "start": 0, "end": 10},
            {"zone_id": "b", "start": 0, "end": 10},
        ])

    def test_assert_no_overlap_detects_overlap(self) -> None:
        with self.assertRaises(iv.IntervalError):
            iv.assert_no_overlap([
                {"zone_id": "z", "start": 0, "end": 5},
                {"zone_id": "z", "start": 4, "end": 9},
            ])

    def test_rejects_non_integer_and_reversed(self) -> None:
        with self.assertRaises(iv.IntervalError):
            iv.normalize([{"zone_id": "z", "start": 1.5, "end": 2}])
        with self.assertRaises(iv.IntervalError):
            iv.normalize([{"zone_id": "z", "start": 9, "end": 3}])


class SlotDomainTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory(prefix="slot-test-")
        conn = sqlite3.connect(":memory:")
        conn.row_factory = sqlite3.Row
        conn.execute("CREATE TABLE zones (id TEXT PRIMARY KEY, label TEXT NOT NULL, token TEXT NOT NULL)")
        for zid in ("zone-a", "zone-b"):
            conn.execute("INSERT INTO zones(id,label,token) VALUES(?,?,?)", (zid, zid, "t"))
        self.events: list[tuple[str, dict]] = []
        self.store = SlotStore(conn, lambda t, i, p: self.events.append((t, p)))

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _root(self, holder: str = "team", segments=None) -> str:
        segments = segments or [{"zone_id": "zone-a", "start": 0, "end": 100}]
        return self.store.register_initial({
            "operation_id": _op("ROOT"), "holder": holder, "segments": segments,
        })["grant"]["grant_id"]

    def test_initial_overlap_rejected_and_book_whole_order(self) -> None:
        root = self._root()
        with self.assertRaises(ApiError) as ctx:
            self.store.register_initial({
                "operation_id": _op("ROOT2"), "holder": "team",
                "segments": [{"zone_id": "zone-a", "start": 90, "end": 110}],
            })
        self.assertEqual(ctx.exception.code, "INITIAL_SLOT_OVERLAP")

        # Whole order fails when any part is missing; nothing is partially held.
        with self.assertRaises(ApiError) as ctx:
            self.store.book({
                "operation_id": _op("BK"), "holder": "team",
                "segments": [
                    {"zone_id": "zone-a", "start": 0, "end": 10},
                    {"zone_id": "zone-b", "start": 0, "end": 10},  # not held in zone-b
                ],
            })
        self.assertEqual(ctx.exception.code, "BOOKING_NOT_COVERED")
        self.assertEqual(
            self.store.available_segments("team"),
            [{"zone_id": "zone-a", "start": 0, "end": 100}],
        )
        self.assertEqual(root[:2], "SG")

    def test_delegation_blocks_source_holder_reuse(self) -> None:
        root = self._root()
        self.store.delegate({
            "operation_id": _op("D1"), "source_grant_id": root,
            "from_holder": "team", "to_holder": "agent",
            "segments": [{"zone_id": "zone-a", "start": 0, "end": 40}],
        })
        # The team can no longer book or delegate the delegated-away range.
        with self.assertRaises(ApiError) as ctx:
            self.store.delegate({
                "operation_id": _op("D2"), "source_grant_id": root,
                "from_holder": "team", "to_holder": "other",
                "segments": [{"zone_id": "zone-a", "start": 30, "end": 50}],
            })
        self.assertEqual(ctx.exception.code, "RANGE_NOT_AVAILABLE")
        self.assertEqual(self.store.available_segments("team"),
                         [{"zone_id": "zone-a", "start": 40, "end": 100}])

    def test_reclaim_flows_down_all_layers_and_pins_confirmed_booking(self) -> None:
        root = self._root()
        d1 = self.store.delegate({
            "operation_id": _op("D1"), "source_grant_id": root,
            "from_holder": "team", "to_holder": "agent",
            "segments": [{"zone_id": "zone-a", "start": 0, "end": 80}],
        })["grant"]["grant_id"]
        d2 = self.store.delegate({
            "operation_id": _op("D2"), "source_grant_id": d1,
            "from_holder": "agent", "to_holder": "shop",
            "segments": [{"zone_id": "zone-a", "start": 0, "end": 60}],
        })["grant"]["grant_id"]

        booking = self.store.book({
            "operation_id": _op("BK"), "holder": "shop",
            "segments": [{"zone_id": "zone-a", "start": 10, "end": 30}],
        })["booking"]
        self.store.confirm(booking["booking_id"], {"operation_id": _op("CF")})

        # Reclaiming at the top delegation shrinks the nested delegation too.
        result = self.store.reclaim({
            "operation_id": _op("RC"), "grant_id": d1, "grantor": "team",
            "segments": [{"zone_id": "zone-a", "start": 20, "end": 50}],
        })
        self.assertEqual([b["booking_id"] for b in result["pinned_confirmed_bookings"]],
                         [booking["booking_id"]])
        self.assertEqual(result["cancelled_bookings"], [])

        d2_row = self.store._grant_row(d2)
        self.assertEqual(self.store.effective_segments(d2_row),
                         [{"zone_id": "zone-a", "start": 0, "end": 20},
                          {"zone_id": "zone-a", "start": 50, "end": 60}])
        # Confirmed booking remains full and is still listed as occupied.
        view = self.store.get_booking(booking["booking_id"])["booking"]
        self.assertEqual(view["status"], "confirmed")
        self.assertEqual(view["segments"], [{"zone_id": "zone-a", "start": 10, "end": 30}])
        inventory = self.store.inventory("zone-a", 0, 80)
        self.assertIn(booking["booking_id"],
                      {b["booking_id"] for b in inventory["occupying_bookings"]})
        # The shop cannot book anything inside the reclaimed band.
        with self.assertRaises(ApiError) as ctx:
            self.store.book({
                "operation_id": _op("BK2"), "holder": "shop",
                "segments": [{"zone_id": "zone-a", "start": 25, "end": 28}],
            })
        self.assertEqual(ctx.exception.code, "BOOKING_NOT_COVERED")

    def test_reclaim_cancels_held_booking_wholesale(self) -> None:
        root = self._root()
        d1 = self.store.delegate({
            "operation_id": _op("D1"), "source_grant_id": root,
            "from_holder": "team", "to_holder": "agent",
            "segments": [{"zone_id": "zone-a", "start": 0, "end": 80}],
        })["grant"]["grant_id"]
        held = self.store.book({
            "operation_id": _op("H"), "holder": "agent",
            "segments": [
                {"zone_id": "zone-a", "start": 0, "end": 10},
                {"zone_id": "zone-a", "start": 70, "end": 80},
            ],
        })["booking"]
        result = self.store.reclaim({
            "operation_id": _op("RC"), "grant_id": d1, "grantor": "team",
            "segments": [{"zone_id": "zone-a", "start": 75, "end": 78}],
        })
        # Even partial overlap cancels the entire held order.
        self.assertEqual([b["booking_id"] for b in result["cancelled_bookings"]],
                         [held["booking_id"]])
        view = self.store.get_booking(held["booking_id"])["booking"]
        self.assertEqual(view["status"], "cancelled")
        self.assertEqual(view["cancel_reason"], "reclaimed")
        # The untouched part is released back to the holder's availability.
        self.assertTrue(iv.contains(self.store.available_segments("agent"),
                                    [{"zone_id": "zone-a", "start": 0, "end": 10}]))

    def test_reclaim_scope_and_source_isolation(self) -> None:
        root = self._root()
        d1 = self.store.delegate({
            "operation_id": _op("D1"), "source_grant_id": root,
            "from_holder": "team", "to_holder": "agent-a",
            "segments": [{"zone_id": "zone-a", "start": 0, "end": 40}],
        })["grant"]["grant_id"]
        d2 = self.store.delegate({
            "operation_id": _op("D2"), "source_grant_id": root,
            "from_holder": "team", "to_holder": "agent-b",
            "segments": [{"zone_id": "zone-a", "start": 40, "end": 80}],
        })["grant"]["grant_id"]
        # Reclaiming a range not inside the specified delegation is rejected whole.
        with self.assertRaises(ApiError) as ctx:
            self.store.reclaim({
                "operation_id": _op("RC"), "grant_id": d1, "grantor": "team",
                "segments": [{"zone_id": "zone-a", "start": 30, "end": 50}],
            })
        self.assertEqual(ctx.exception.code, "RECLAIM_OUT_OF_SCOPE")
        # Reclaim part of d1; d2 (other delegation) is untouched.
        self.store.reclaim({
            "operation_id": _op("RC2"), "grant_id": d1, "grantor": "team",
            "segments": [{"zone_id": "zone-a", "start": 0, "end": 10}],
        })
        with self.assertRaises(ApiError) as ctx:
            self.store.reclaim({
                "operation_id": _op("RC3"), "grant_id": d1, "grantor": "team",
                "segments": [{"zone_id": "zone-a", "start": 5, "end": 8}],
            })
        self.assertEqual(ctx.exception.code, "RECLAIM_OUT_OF_SCOPE")
        d2_row = self.store._grant_row(d2)
        self.assertEqual(self.store.effective_segments(d2_row),
                         [{"zone_id": "zone-a", "start": 40, "end": 80}])

    def test_idempotency_same_id_different_payload_rejected(self) -> None:
        root = self._root()
        body = {
            "operation_id": "OP-FIXED", "source_grant_id": root,
            "from_holder": "team", "to_holder": "agent",
            "segments": [{"zone_id": "zone-a", "start": 0, "end": 10}],
        }
        first = self.store.delegate(body)
        again = self.store.delegate(dict(body))
        self.assertEqual(again["grant"]["grant_id"], first["grant"]["grant_id"])
        self.assertTrue(again["idempotent"])
        changed = dict(body, segments=[{"zone_id": "zone-a", "start": 10, "end": 20}])
        with self.assertRaises(ApiError) as ctx:
            self.store.delegate(changed)
        self.assertEqual(ctx.exception.code, "OPERATION_ID_CONFLICT")

    def test_withdraw_releases_to_current_holder_not_upstream(self) -> None:
        root = self._root()
        d1 = self.store.delegate({
            "operation_id": _op("D1"), "source_grant_id": root,
            "from_holder": "team", "to_holder": "agent",
            "segments": [{"zone_id": "zone-a", "start": 0, "end": 40}],
        })["grant"]["grant_id"]
        booking = self.store.book({
            "operation_id": _op("BK"), "holder": "agent",
            "segments": [{"zone_id": "zone-a", "start": 0, "end": 10}],
        })["booking"]
        self.store.withdraw(booking["booking_id"],
                            {"operation_id": _op("WD"), "holder": "agent"})
        self.assertTrue(iv.contains(self.store.available_segments("agent"),
                                    [{"zone_id": "zone-a", "start": 0, "end": 10}]))
        self.assertFalse(iv.overlap(self.store.available_segments("team"),
                                    [{"zone_id": "zone-a", "start": 0, "end": 10}]))
        # The grant id d1 is still the one the agent holds.
        self.assertEqual(self.store._grant_row(d1)["holder"], "agent")


if __name__ == "__main__":
    unittest.main(verbosity=2)
