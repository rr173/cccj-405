#!/usr/bin/env python3
"""Unit tests for the batch rescheduling domain.

Runs fully in-process against a temporary in-memory SQLite database (no
network).  It pins the whole-batch acceptance rules, the append-only schedule
history and the continuous-retention rule for booking-bound playback permits.
The HTTP-level ordered scenario (including a real receiver playback) lives in
``reschedule_demo.py``.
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

import intervals as iv  # noqa: E402
from billing import BillingStore  # noqa: E402
from protocol import ApiError  # noqa: E402
from reschedules import RescheduleStore  # noqa: E402
from slots import SlotStore  # noqa: E402

# Minimal tables the three subsystems touch when running without the full
# service Store.
BASE_SCHEMA = """
CREATE TABLE zones (id TEXT PRIMARY KEY, label TEXT NOT NULL, token TEXT NOT NULL);
CREATE TABLE notices (id TEXT PRIMARY KEY, title TEXT, text TEXT, target_zones TEXT,
                      status TEXT NOT NULL, created_at REAL);
CREATE TABLE grants (
    id TEXT PRIMARY KEY, notice_id TEXT, zone_id TEXT, license_id TEXT,
    license_token TEXT, epoch INTEGER DEFAULT 1, status TEXT, play_seconds REAL DEFAULT 1.0,
    issued_at REAL, expires_at REAL, started_session_id TEXT, revoked_at REAL,
    revocation_id TEXT, revocation_note TEXT, booking_id TEXT,
    issued_booking_segments TEXT, valid_booking_segments TEXT
);
"""


def _op(tag: str) -> str:
    return f"OP-{tag}-{uuid.uuid4().hex[:8]}"


class FakeClock:
    def __init__(self, seconds: float) -> None:
        self.seconds = seconds

    def __call__(self) -> float:
        return self.seconds


class RescheduleDomainTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory(prefix="reschedule-test-")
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
        emit = lambda t, i, p: self.events.append((t, p))  # noqa: E731
        self.slots = SlotStore(self.conn, emit)
        self.billing = BillingStore(self.conn, emit)
        # Server minute fixed at 1000; every fixture slot lies in the future.
        self.clock = FakeClock(1000 * 60 + 30)
        self.rs = RescheduleStore(self.conn, emit, self.slots, clock=self.clock)

    def tearDown(self) -> None:
        self.conn.close()
        self.tmp.cleanup()

    # ------------------------------------------------------------- fixtures
    def _allot(self, holder: str, start: int, end: int, zone: str = "zone-a") -> str:
        return self.slots.register_initial({
            "operation_id": _op("ROOT"), "holder": holder,
            "segments": [{"zone_id": zone, "start": start, "end": end}],
        })["grant"]["grant_id"]

    def _confirmed(self, holder: str, start: int, end: int,
                   zone: str = "zone-a") -> dict:
        booking = self.slots.book({
            "operation_id": _op("BK"), "holder": holder,
            "segments": [{"zone_id": zone, "start": start, "end": end}],
        })["booking"]
        self.slots.confirm(booking["booking_id"], {"operation_id": _op("CF")})
        return self.slots.get_booking(booking["booking_id"])["booking"]

    def _permit(self, booking: dict) -> str:
        """Insert a still-issued booking-bound permit with schedule snapshots."""
        gid = f"G-{uuid.uuid4().hex[:8]}"
        snapshot = json.dumps(booking["segments"], ensure_ascii=False)
        self.conn.execute(
            "INSERT INTO grants(id,notice_id,zone_id,license_id,license_token,status,"
            "issued_at,booking_id,issued_booking_segments,valid_booking_segments) "
            "VALUES(?,?,?,?,?, 'issued', 1.0, ?,?,?)",
            (gid, "N-1", booking["segments"][0]["zone_id"], f"LIC-{gid}", f"tok-{gid}",
             booking["booking_id"], snapshot, snapshot),
        )
        return gid

    # ----------------------------------------------------------------- tests
    def test_swap_two_bookings_in_one_batch(self) -> None:
        self._allot("shop", 2000, 2100)
        b1 = self._confirmed("shop", 2000, 2010)
        b2 = self._confirmed("shop", 2010, 2020)
        result = self.rs.reschedule_batch({
            "operation_id": "OP-SWAP-1",
            "note": "两笔订位互换时段",
            "items": [
                {"booking_id": b1["booking_id"],
                 "remove_segments": [{"zone_id": "zone-a", "start": 2000, "end": 2010}],
                 "insert_segments": [{"zone_id": "zone-a", "start": 2010, "end": 2020}]},
                {"booking_id": b2["booking_id"],
                 "remove_segments": [{"zone_id": "zone-a", "start": 2010, "end": 2020}],
                 "insert_segments": [{"zone_id": "zone-a", "start": 2000, "end": 2010}]},
            ],
        })
        self.assertEqual(result["reschedule"]["item_count"], 2)
        self.assertEqual(result["reschedule"]["moved_minutes"], 20)
        after1 = self.slots.get_booking(b1["booking_id"])["booking"]
        after2 = self.slots.get_booking(b2["booking_id"])["booking"]
        # Ids, holders and original schedules are preserved; current swapped.
        self.assertEqual(after1["holder"], "shop")
        self.assertEqual(after1["segments"], [{"zone_id": "zone-a", "start": 2010, "end": 2020}])
        self.assertEqual(after1["original_segments"],
                         [{"zone_id": "zone-a", "start": 2000, "end": 2010}])
        self.assertEqual(after2["segments"], [{"zone_id": "zone-a", "start": 2000, "end": 2010}])
        self.assertEqual(after2["original_segments"],
                         [{"zone_id": "zone-a", "start": 2010, "end": 2020}])
        history = self.rs.history_for_booking(b1["booking_id"])
        self.assertEqual(len(history), 1)
        self.assertEqual(history[0]["before_segments"],
                         [{"zone_id": "zone-a", "start": 2000, "end": 2010}])
        self.assertEqual(history[0]["after_segments"],
                         [{"zone_id": "zone-a", "start": 2010, "end": 2020}])

    def test_reject_whole_batch_on_any_violation(self) -> None:
        self._allot("shop", 2000, 2100)
        b1 = self._confirmed("shop", 2000, 2010)
        b2 = self._confirmed("shop", 2010, 2020)
        good_item = {
            "booking_id": b2["booking_id"],
            "remove_segments": [{"zone_id": "zone-a", "start": 2010, "end": 2020}],
            "insert_segments": [{"zone_id": "zone-a", "start": 2020, "end": 2030}],
        }
        # Minute totals differ.
        with self.assertRaises(ApiError) as ctx:
            self.rs.reschedule_batch({
                "operation_id": _op("BAD"),
                "items": [good_item, {
                    "booking_id": b1["booking_id"],
                    "remove_segments": [{"zone_id": "zone-a", "start": 2000, "end": 2010}],
                    "insert_segments": [{"zone_id": "zone-a", "start": 2030, "end": 2035}],
                }],
            })
        self.assertEqual(ctx.exception.code, "RESCHEDULE_MINUTES_MISMATCH")
        # Remove outside the current schedule.
        with self.assertRaises(ApiError) as ctx:
            self.rs.reschedule_batch({
                "operation_id": _op("BAD2"),
                "items": [{
                    "booking_id": b1["booking_id"],
                    "remove_segments": [{"zone_id": "zone-a", "start": 2050, "end": 2060}],
                    "insert_segments": [{"zone_id": "zone-a", "start": 2060, "end": 2070}],
                }],
            })
        self.assertEqual(ctx.exception.code, "RESCHEDULE_REMOVE_OUTSIDE_CURRENT")
        # Remove/insert overlap on one booking.
        with self.assertRaises(ApiError) as ctx:
            self.rs.reschedule_batch({
                "operation_id": _op("BAD3"),
                "items": [{
                    "booking_id": b1["booking_id"],
                    "remove_segments": [{"zone_id": "zone-a", "start": 2000, "end": 2010}],
                    "insert_segments": [{"zone_id": "zone-a", "start": 2005, "end": 2015}],
                }],
            })
        self.assertEqual(ctx.exception.code, "RESCHEDULE_REMOVE_INSERT_OVERLAP")
        # Nothing was applied: schedules and history stay untouched.
        self.assertEqual(self.slots.get_booking(b1["booking_id"])["booking"]["segments"],
                         [{"zone_id": "zone-a", "start": 2000, "end": 2010}])
        self.assertEqual(self.rs.list_reschedules()["reschedules"], [])
        # Only confirmed bookings may be rescheduled; a booking listed twice is
        # rejected as well.
        held = self.slots.book({
            "operation_id": _op("HELD"), "holder": "shop",
            "segments": [{"zone_id": "zone-a", "start": 2040, "end": 2050}],
        })["booking"]
        with self.assertRaises(ApiError) as ctx:
            self.rs.reschedule_batch({
                "operation_id": _op("BAD4"),
                "items": [{
                    "booking_id": held["booking_id"],
                    "remove_segments": [{"zone_id": "zone-a", "start": 2040, "end": 2050}],
                    "insert_segments": [{"zone_id": "zone-a", "start": 2050, "end": 2060}],
                }],
            })
        self.assertEqual(ctx.exception.code, "BOOKING_NOT_RESCHEDULABLE")
        with self.assertRaises(ApiError) as ctx:
            self.rs.reschedule_batch({
                "operation_id": _op("BAD5"),
                "items": [
                    {"booking_id": b1["booking_id"],
                     "remove_segments": [{"zone_id": "zone-a", "start": 2000, "end": 2005}],
                     "insert_segments": [{"zone_id": "zone-a", "start": 2050, "end": 2055}]},
                    {"booking_id": b1["booking_id"],
                     "remove_segments": [{"zone_id": "zone-a", "start": 2005, "end": 2010}],
                     "insert_segments": [{"zone_id": "zone-a", "start": 2055, "end": 2060}]},
                ],
            })
        self.assertEqual(ctx.exception.code, "RESCHEDULE_DUPLICATE_BOOKING")

    def test_past_minutes_are_rejected_on_both_sides(self) -> None:
        self._allot("shop", 900, 2100)
        b1 = self._confirmed("shop", 900, 1100)
        with self.assertRaises(ApiError) as ctx:
            self.rs.reschedule_batch({
                "operation_id": _op("PAST"),
                "items": [{
                    "booking_id": b1["booking_id"],
                    "remove_segments": [{"zone_id": "zone-a", "start": 990, "end": 1000}],
                    "insert_segments": [{"zone_id": "zone-a", "start": 1500, "end": 1510}],
                }],
            })
        self.assertEqual(ctx.exception.code, "RESCHEDULE_PAST_SLOT")
        with self.assertRaises(ApiError) as ctx:
            self.rs.reschedule_batch({
                "operation_id": _op("PAST2"),
                "items": [{
                    "booking_id": b1["booking_id"],
                    "remove_segments": [{"zone_id": "zone-a", "start": 1001, "end": 1011}],
                    "insert_segments": [{"zone_id": "zone-a", "start": 995, "end": 1005}],
                }],
            })
        self.assertEqual(ctx.exception.code, "RESCHEDULE_PAST_SLOT")
        # start == current_minute + 1 is the earliest legal future boundary.
        ok = self.rs.reschedule_batch({
            "operation_id": _op("FUTURE"),
            "items": [{
                "booking_id": b1["booking_id"],
                "remove_segments": [{"zone_id": "zone-a", "start": 1001, "end": 1011}],
                "insert_segments": [{"zone_id": "zone-a", "start": 1500, "end": 1510}],
            }],
        })
        self.assertTrue(ok["ok"])

    def test_conflicts_include_held_bookings_but_freed_slots_are_reusable(self) -> None:
        self._allot("shop", 2000, 2200)
        target = self._confirmed("shop", 2050, 2060)
        mover = self._confirmed("shop", 2000, 2010)
        held = self.slots.book({
            "operation_id": _op("HELD"), "holder": "shop",
            "segments": [{"zone_id": "zone-a", "start": 2070, "end": 2080}],
        })["booking"]
        # A still-occupying held booking cannot be overwritten.
        with self.assertRaises(ApiError) as ctx:
            self.rs.reschedule_batch({
                "operation_id": _op("CONF"),
                "items": [{
                    "booking_id": mover["booking_id"],
                    "remove_segments": [{"zone_id": "zone-a", "start": 2000, "end": 2010}],
                    "insert_segments": [{"zone_id": "zone-a", "start": 2070, "end": 2080}],
                }],
            })
        self.assertEqual(ctx.exception.code, "RESCHEDULE_CONFLICT")
        self.assertEqual(ctx.exception.details["conflicts"][0]["conflicts_with"],
                         held["booking_id"])
        # The same minutes are reusable when another booking in the same batch
        # frees them (the swap case).
        swap = self.rs.reschedule_batch({
            "operation_id": _op("SWAP"),
            "items": [
                {"booking_id": mover["booking_id"],
                 "remove_segments": [{"zone_id": "zone-a", "start": 2000, "end": 2010}],
                 "insert_segments": [{"zone_id": "zone-a", "start": 2050, "end": 2060}]},
                {"booking_id": target["booking_id"],
                 "remove_segments": [{"zone_id": "zone-a", "start": 2050, "end": 2060}],
                 "insert_segments": [{"zone_id": "zone-a", "start": 2000, "end": 2010}]},
            ],
        })
        self.assertEqual(swap["reschedule"]["moved_minutes"], 20)
        # New occupancies inside one batch may not overlap.
        b3 = self._confirmed("shop", 2100, 2110)
        with self.assertRaises(ApiError) as ctx:
            self.rs.reschedule_batch({
                "operation_id": _op("INTERNAL"),
                "items": [
                    {"booking_id": mover["booking_id"],
                     "remove_segments": [{"zone_id": "zone-a", "start": 2050, "end": 2055}],
                     "insert_segments": [{"zone_id": "zone-a", "start": 2120, "end": 2125}]},
                    {"booking_id": b3["booking_id"],
                     "remove_segments": [{"zone_id": "zone-a", "start": 2100, "end": 2105}],
                     "insert_segments": [{"zone_id": "zone-a", "start": 2122, "end": 2127}]},
                ],
            })
        self.assertEqual(ctx.exception.code, "RESCHEDULE_CONFLICT")

    def test_insert_must_be_within_holder_entitlement(self) -> None:
        self._allot("shop-a", 2000, 2050)
        self._allot("shop-b", 2050, 2100)
        mine = self._confirmed("shop-a", 2000, 2010)
        # shop-a has no right to shop-b's allotment.
        with self.assertRaises(ApiError) as ctx:
            self.rs.reschedule_batch({
                "operation_id": _op("ENT"),
                "items": [{
                    "booking_id": mine["booking_id"],
                    "remove_segments": [{"zone_id": "zone-a", "start": 2000, "end": 2010}],
                    "insert_segments": [{"zone_id": "zone-a", "start": 2060, "end": 2070}],
                }],
            })
        self.assertEqual(ctx.exception.code, "RESCHEDULE_NOT_ENTITLED")
        # Delegation first: while the range is still passed on to another
        # holder, the original holder has lost the use right over it.
        root = self.conn.execute(
            "SELECT id FROM slot_grants WHERE holder='shop-a'").fetchone()["id"]
        deleg = self.slots.delegate({
            "operation_id": _op("D"), "source_grant_id": root,
            "from_holder": "shop-a", "to_holder": "shop-c",
            "segments": [{"zone_id": "zone-a", "start": 2020, "end": 2040}],
        })["grant"]["grant_id"]
        with self.assertRaises(ApiError) as ctx:
            self.rs.reschedule_batch({
                "operation_id": _op("ENT2"),
                "items": [{
                    "booking_id": mine["booking_id"],
                    "remove_segments": [{"zone_id": "zone-a", "start": 2000, "end": 2010}],
                    "insert_segments": [{"zone_id": "zone-a", "start": 2025, "end": 2035}],
                }],
            })
        self.assertEqual(ctx.exception.code, "RESCHEDULE_NOT_ENTITLED")
        # Reclaim part of the delegation: the range flows back along the
        # delegation path and becomes usable for shop-a again.
        self.slots.reclaim({
            "operation_id": _op("RC"), "grant_id": deleg, "grantor": "shop-a",
            "segments": [{"zone_id": "zone-a", "start": 2020, "end": 2030}],
        })
        # Still delegated [2030,2040) remains unusable.
        with self.assertRaises(ApiError) as ctx:
            self.rs.reschedule_batch({
                "operation_id": _op("ENT3"),
                "items": [{
                    "booking_id": mine["booking_id"],
                    "remove_segments": [{"zone_id": "zone-a", "start": 2000, "end": 2010}],
                    "insert_segments": [{"zone_id": "zone-a", "start": 2030, "end": 2040}],
                }],
            })
        self.assertEqual(ctx.exception.code, "RESCHEDULE_NOT_ENTITLED")
        # The reclaimed-back part of the holder's own allotment works.
        ok = self.rs.reschedule_batch({
            "operation_id": _op("ENT4"),
            "items": [{
                "booking_id": mine["booking_id"],
                "remove_segments": [{"zone_id": "zone-a", "start": 2000, "end": 2010}],
                "insert_segments": [{"zone_id": "zone-a", "start": 2020, "end": 2030}],
            }],
        })
        self.assertTrue(ok["ok"])

    def test_contract_notified_zones_are_enforced(self) -> None:
        self._allot("shop", 2000, 2100, zone="zone-a")
        self._allot("shop", 2000, 2100, zone="zone-b")
        booking = self._confirmed("shop", 2000, 2010)
        self.billing.register_contract({
            "operation_id": _op("CT"), "notice_id": "N-1", "payer": "adv",
            "max_paid_count": 3,
            "bookings": [{"booking_id": booking["booking_id"], "unit_price_cents": 100}],
        })
        with self.assertRaises(ApiError) as ctx:
            self.rs.reschedule_batch({
                "operation_id": _op("CZ"),
                "items": [{
                    "booking_id": booking["booking_id"],
                    "remove_segments": [{"zone_id": "zone-a", "start": 2000, "end": 2010}],
                    "insert_segments": [{"zone_id": "zone-b", "start": 2000, "end": 2010}],
                }],
            })
        self.assertEqual(ctx.exception.code, "RESCHEDULE_CONTRACT_ZONE")
        ok = self.rs.reschedule_batch({
            "operation_id": _op("CZ2"),
            "items": [{
                "booking_id": booking["booking_id"],
                "remove_segments": [{"zone_id": "zone-a", "start": 2000, "end": 2010}],
                "insert_segments": [{"zone_id": "zone-a", "start": 2050, "end": 2060}],
            }],
        })
        self.assertTrue(ok["ok"])

    def test_permit_continuous_retention_and_move_back_requires_reissue(self) -> None:
        self._allot("shop", 2000, 2200)
        booking = self._confirmed("shop", 2000, 2020)
        gid = self._permit(booking)
        # Batch 1: move [2000,2010) away to [2100,2110).
        self.rs.reschedule_batch({
            "operation_id": _op("RS1"),
            "items": [{
                "booking_id": booking["booking_id"],
                "remove_segments": [{"zone_id": "zone-a", "start": 2000, "end": 2010}],
                "insert_segments": [{"zone_id": "zone-a", "start": 2100, "end": 2110}],
            }],
        })
        grant = self.conn.execute("SELECT * FROM grants WHERE id=?", (gid,)).fetchone()
        self.assertEqual(json.loads(grant["valid_booking_segments"]),
                         [{"zone_id": "zone-a", "start": 2010, "end": 2020}])
        # The issuance snapshot never changes.
        self.assertEqual(json.loads(grant["issued_booking_segments"]),
                         [{"zone_id": "zone-a", "start": 2000, "end": 2020}])
        # Batch 2: schedule [2000,2010) back again (from the inserted band).
        self.rs.reschedule_batch({
            "operation_id": _op("RS2"),
            "items": [{
                "booking_id": booking["booking_id"],
                "remove_segments": [{"zone_id": "zone-a", "start": 2100, "end": 2110}],
                "insert_segments": [{"zone_id": "zone-a", "start": 2000, "end": 2010}],
            }],
        })
        grant = self.conn.execute("SELECT * FROM grants WHERE id=?", (gid,)).fetchone()
        booking_after = self.slots.get_booking(booking["booking_id"])["booking"]
        # The booking schedule is back to its original shape ...
        self.assertEqual(booking_after["segments"],
                         [{"zone_id": "zone-a", "start": 2000, "end": 2020}])
        # ... but the old permit must not revive: only continuously retained
        # minutes stay valid, the moved band requires a newly issued permit.
        self.assertEqual(json.loads(grant["valid_booking_segments"]),
                         [{"zone_id": "zone-a", "start": 2010, "end": 2020}])
        # Unaffected minutes survive several batches unchanged.
        history = self.rs.history_for_booking(booking["booking_id"])
        self.assertEqual([h["reschedule_id"].startswith("RS-") for h in history], [True, True])

    def test_idempotency_same_id_different_payload_rejected(self) -> None:
        self._allot("shop", 2000, 2200)
        b1 = self._confirmed("shop", 2000, 2010)
        body = {
            "operation_id": "OP-RS-IDEM",
            "items": [{
                "booking_id": b1["booking_id"],
                "remove_segments": [{"zone_id": "zone-a", "start": 2000, "end": 2010}],
                "insert_segments": [{"zone_id": "zone-a", "start": 2100, "end": 2110}],
            }],
        }
        first = self.rs.reschedule_batch(body)
        # Redelivery with items/segments in a different order is identical.
        again = self.rs.reschedule_batch({
            "operation_id": "OP-RS-IDEM",
            "items": [{
                "booking_id": b1["booking_id"],
                "insert_segments": [{"zone_id": "zone-a", "start": 2100, "end": 2110}],
                "remove_segments": [{"zone_id": "zone-a", "start": 2000, "end": 2010}],
            }],
        })
        self.assertTrue(again["idempotent"])
        self.assertEqual(again["reschedule"]["reschedule_id"],
                         first["reschedule"]["reschedule_id"])
        self.assertEqual(len(self.rs.list_reschedules()["reschedules"]), 1)
        with self.assertRaises(ApiError) as ctx:
            self.rs.reschedule_batch({
                "operation_id": "OP-RS-IDEM",
                "items": [{
                    "booking_id": b1["booking_id"],
                    "remove_segments": [{"zone_id": "zone-a", "start": 2010, "end": 2020}],
                    "insert_segments": [{"zone_id": "zone-a", "start": 2110, "end": 2120}],
                }],
            })
        self.assertEqual(ctx.exception.code, "OPERATION_ID_CONFLICT")

    def test_inventory_and_delegation_follow_current_occupancy(self) -> None:
        root = self._allot("shop", 2000, 2300)
        booking = self._confirmed("shop", 2000, 2020)
        self.rs.reschedule_batch({
            "operation_id": _op("RS"),
            "items": [{
                "booking_id": booking["booking_id"],
                "remove_segments": [{"zone_id": "zone-a", "start": 2000, "end": 2010}],
                "insert_segments": [{"zone_id": "zone-a", "start": 2100, "end": 2110}],
            }],
        })
        # Freed minutes return to the holder's bookable inventory immediately.
        self.assertTrue(iv.contains(self.slots.available_segments("shop"),
                                    [{"zone_id": "zone-a", "start": 2000, "end": 2010}]))
        inv = self.slots.inventory("zone-a", 2000, 2120)
        occupied = next(b for b in inv["occupying_bookings"]
                        if b["booking_id"] == booking["booking_id"])
        self.assertEqual(occupied["window_segments"], [
            {"zone_id": "zone-a", "start": 2010, "end": 2020},
            {"zone_id": "zone-a", "start": 2100, "end": 2110},
        ])
        # The freed band can be delegated and reclaimed through the normal
        # entitlement flow without touching the rescheduled booking.
        deleg = self.slots.delegate({
            "operation_id": _op("D"), "source_grant_id": root,
            "from_holder": "shop", "to_holder": "shop-c",
            "segments": [{"zone_id": "zone-a", "start": 2000, "end": 2010}],
        })["grant"]["grant_id"]
        self.slots.reclaim({
            "operation_id": _op("RC"), "grant_id": deleg, "grantor": "shop",
            "segments": [{"zone_id": "zone-a", "start": 2000, "end": 2005}],
        })
        # The rescheduled confirmed booking is still fully occupied elsewhere.
        view = self.slots.get_booking(booking["booking_id"])["booking"]
        self.assertEqual(view["status"], "confirmed")
        self.assertTrue(iv.contains(self.slots.available_segments("shop"),
                                    [{"zone_id": "zone-a", "start": 2000, "end": 2005}]))

    def test_multi_zone_and_long_interval_are_boundary_driven(self) -> None:
        self._allot("shop", 2000, 12_000_000)
        booking = self.slots.book({
            "operation_id": _op("BK"), "holder": "shop",
            "segments": [
                {"zone_id": "zone-a", "start": 2000, "end": 2010},
                {"zone_id": "zone-a", "start": 5_000_000, "end": 5_000_010},
            ],
        })["booking"]
        self.slots.confirm(booking["booking_id"], {"operation_id": _op("CF")})
        result = self.rs.reschedule_batch({
            "operation_id": _op("LONG"),
            "items": [{
                "booking_id": booking["booking_id"],
                "remove_segments": [
                    {"zone_id": "zone-a", "start": 2000, "end": 2005},
                    {"zone_id": "zone-a", "start": 5_000_000, "end": 5_000_005},
                ],
                "insert_segments": [
                    {"zone_id": "zone-a", "start": 2100, "end": 2105},
                    {"zone_id": "zone-a", "start": 6_000_000, "end": 6_000_005},
                ],
            }],
        })
        after = self.slots.get_booking(booking["booking_id"])["booking"]
        self.assertEqual(result["reschedule"]["moved_minutes"], 10)
        self.assertEqual(after["segments"], [
            {"zone_id": "zone-a", "start": 2005, "end": 2010},
            {"zone_id": "zone-a", "start": 2100, "end": 2105},
            {"zone_id": "zone-a", "start": 5_000_005, "end": 5_000_010},
            {"zone_id": "zone-a", "start": 6_000_000, "end": 6_000_005},
        ])
        # Original schedule stays immutable and compact (two interval rows).
        self.assertEqual(after["original_segments"], [
            {"zone_id": "zone-a", "start": 2000, "end": 2010},
            {"zone_id": "zone-a", "start": 5_000_000, "end": 5_000_010},
        ])
        self.assertTrue(iv.contains(self.slots.available_segments("shop"),
                                    [{"zone_id": "zone-a", "start": 2000, "end": 2005}]))


if __name__ == "__main__":
    unittest.main(verbosity=2)
