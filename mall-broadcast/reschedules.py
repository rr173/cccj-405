"""Batch slot rescheduling domain for confirmed bookings.

Operations staff sometimes have to move several future, already-confirmed
advertising bookings at once (two bookings may even exchange their time slots).
A *reschedule batch* moves each listed booking out of ``remove_segments`` and
gives it ``insert_segments`` of the same total minute count, while keeping the
booking id, holder and contract terms untouched.

Whole-batch acceptance rules (any violation rejects the entire batch)
---------------------------------------------------------------------
1. every booking is listed at most once and must be a ``confirmed`` booking;
2. the remove range must be entirely inside the booking's *current* schedule;
3. removed minutes and inserted minutes must be equal per booking;
4. both sides may only touch minutes strictly after the server's current
   minute (half-open ``[start, end)``, so ``start > current_minute``);
5. a booking's remove and insert ranges must not overlap;
6. the insert range must belong to segments the booking holder is still
   entitled to use at that moment, and — when the booking is contracted —
   every insert zone must be a zone covered by that contract;
7. judged on the occupancy *after the whole batch*, minutes freed by another
   booking in the same batch may be reused, but no still-occupying booking
   (including unconfirmed held bookings, minus this batch's removals) may be
   overwritten, and the new occupancies may not overlap each other.

History is append-only.  A booking keeps an immutable ``original_segments``
schedule; every accepted batch appends one ``slot_reschedules`` header plus one
row per moved booking with the before/after segment lists, so original
schedule, current schedule and the full reschedule trail are always queryable.

Bound playback permits carry the booking schedule captured at issuance and a
*valid* snapshot.  Each reschedule intersects the valid snapshot with the new
booking schedule: minutes that continuously remained part of the booking stay
usable, while minutes that moved away — even if a later batch schedules them
back again — drop out forever and require a newly issued permit.

All work is interval/boundary driven (see :mod:`intervals`); long slots are
never expanded minute by minute.  The shared process-wide write lock and one
SQLite transaction per batch give a single legal serial order across
reschedules, playback starts, bookings and entitlement changes, and every
change is durable before the HTTP response returns.
"""

from __future__ import annotations

import json
import sqlite3
import threading
from typing import Any, Callable

import intervals as iv
from protocol import ApiError, hash_object, new_id, now

RESCHEDULE_SCHEMA = """
CREATE TABLE IF NOT EXISTS slot_reschedules (
    id TEXT PRIMARY KEY,
    operation_id TEXT NOT NULL UNIQUE,
    note TEXT,
    accepted_minute INTEGER NOT NULL,
    item_count INTEGER NOT NULL,
    moved_minutes INTEGER NOT NULL,
    created_at REAL NOT NULL,
    payload_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS slot_reschedule_items (
    reschedule_id TEXT NOT NULL,
    line_no INTEGER NOT NULL,
    booking_id TEXT NOT NULL,
    holder TEXT NOT NULL,
    remove_segments TEXT NOT NULL,
    insert_segments TEXT NOT NULL,
    before_segments TEXT NOT NULL,
    after_segments TEXT NOT NULL,
    PRIMARY KEY (reschedule_id, line_no)
);
CREATE INDEX IF NOT EXISTS idx_slot_reschedule_items_booking
    ON slot_reschedule_items(booking_id);
CREATE TABLE IF NOT EXISTS slot_reschedule_operations (
    operation_id TEXT PRIMARY KEY,
    request_hash TEXT NOT NULL,
    response_status INTEGER NOT NULL,
    response_json TEXT NOT NULL,
    created_at REAL NOT NULL
);
"""

ACTIVE_BOOKING_STATUSES = ("held", "confirmed")


class RescheduleStore:
    def __init__(self, conn: sqlite3.Connection,
                 emit_event: Callable[[str, str | None, dict[str, Any]], int],
                 slots: Any,
                 lock: threading.RLock | None = None,
                 clock: Callable[[], float] = now):
        self.conn = conn
        self.emit_event = emit_event
        # The slot domain owns grant/booking entitlement derivation; reschedule
        # reuses it instead of re-implementing the grant tree.
        self.slots = slots
        self._lock = lock or threading.RLock()
        self._clock = clock
        self.conn.executescript(RESCHEDULE_SCHEMA)
        self.conn.commit()

    # ------------------------------------------------------------ utilities
    @staticmethod
    def _load(value: str | Any) -> Any:
        if isinstance(value, (list, dict)):
            return value
        return json.loads(value)

    def _valid_zone_ids(self) -> set[str]:
        return {r["id"] for r in self.conn.execute("SELECT id FROM zones").fetchall()}

    def _canonical(self, value: Any, field: str) -> list[dict[str, Any]]:
        if not isinstance(value, list) or not value:
            raise ApiError(400, "INVALID_SEGMENTS", f"{field} 必须是非空时段数组")
        try:
            segments = iv.normalize(value)
        except iv.IntervalError as exc:
            raise ApiError(400, "INVALID_SEGMENTS", str(exc)) from exc
        unknown = sorted({str(s["zone_id"]) for s in segments} - self._valid_zone_ids())
        if unknown:
            raise ApiError(400, "UNKNOWN_ZONE", f"未知分区: {unknown}")
        return segments

    @staticmethod
    def _non_empty_text(value: Any, field: str) -> str:
        if not isinstance(value, str) or not value.strip():
            raise ApiError(400, "INVALID_FIELD", f"{field} 不能为空")
        return value.strip()

    @staticmethod
    def _canonical_payload(value: Any) -> Any:
        """Order-insensitive copy for idempotency hashing.

        Batch items and their segment lists are set-valued: items are sorted by
        booking id and every segment list is canonicalised, so redeliveries in
        a different array order hash identically.
        """
        if isinstance(value, dict):
            return {k: RescheduleStore._canonical_payload(v) for k, v in value.items()}
        if isinstance(value, list):
            items = [RescheduleStore._canonical_payload(v) for v in value]
            if value and all(isinstance(x, dict) and "booking_id" in x for x in value):
                items = sorted(items,
                               key=lambda x: json.dumps(x, sort_keys=True, ensure_ascii=False))
                return items
            if value and all(isinstance(x, dict)
                             and {"zone_id", "start", "end"} <= set(x) for x in value):
                try:
                    return iv.normalize(value)
                except iv.IntervalError:
                    pass
            return items
        return value

    def _idempotent(self, operation_id: str | None, request_payload: dict[str, Any],
                    work: Callable[[], tuple[int, dict[str, Any]]]) -> dict[str, Any]:
        if not operation_id or not isinstance(operation_id, str):
            raise ApiError(400, "MISSING_OPERATION_ID", "换档写操作必须携带 operation_id")
        request_hash = hash_object(self._canonical_payload(request_payload))
        with self._lock:
            existing = self.conn.execute(
                "SELECT * FROM slot_reschedule_operations WHERE operation_id=?",
                (operation_id,),
            ).fetchone()
            if existing is not None:
                if existing["request_hash"] != request_hash:
                    raise ApiError(409, "OPERATION_ID_CONFLICT",
                                   "同一 operation_id 已用于不同内容，异参复用被拒绝",
                                   {"operation_id": operation_id})
                payload = json.loads(existing["response_json"])
                payload["idempotent"] = True
                payload["operation_id"] = operation_id
                return payload

            status, result = work()
            result["operation_id"] = operation_id
            self.conn.execute(
                "INSERT INTO slot_reschedule_operations(operation_id,request_hash,"
                "response_status,response_json,created_at) VALUES(?,?,?,?,?)",
                (operation_id, request_hash, status,
                 json.dumps(result, ensure_ascii=False), self._clock()),
            )
            self.conn.commit()
            return result

    # ------------------------------------------------------------- validation
    def _contract_zones(self, booking_id: str) -> tuple[str | None, set[str]]:
        """Return (contract_id, zones covered by the contract) for a booking."""
        row = self.conn.execute(
            "SELECT contract_id FROM ad_contract_bookings WHERE booking_id=?",
            (booking_id,),
        ).fetchone()
        if row is None:
            return None, set()
        contract_id = row["contract_id"]
        zones: set[str] = set()
        for cb in self.conn.execute(
            "SELECT sb.segments AS segments FROM ad_contract_bookings cb "
            "JOIN slot_bookings sb ON sb.id = cb.booking_id WHERE cb.contract_id=?",
            (contract_id,),
        ).fetchall():
            zones.update(str(s["zone_id"]) for s in self._load(cb["segments"]))
        return contract_id, zones

    def reschedule_batch(self, body: dict[str, Any]) -> dict[str, Any]:
        operation_id = body.get("operation_id")
        payload = {k: v for k, v in body.items() if k != "operation_id"}

        def _work() -> tuple[int, dict[str, Any]]:
            raw_items = body.get("items")
            if not isinstance(raw_items, list) or not raw_items:
                raise ApiError(400, "RESCHEDULE_INVALID_BATCH",
                               "换档批次必须包含至少一笔订位的 items 数组")
            current_minute = int(self._clock() // 60)

            seen_booking_ids: set[str] = set()
            parsed: list[dict[str, Any]] = []
            for raw in raw_items:
                if not isinstance(raw, dict):
                    raise ApiError(400, "RESCHEDULE_INVALID_BATCH", "items 元素必须是对象")
                booking_id = self._non_empty_text(raw.get("booking_id"), "booking_id")
                if booking_id in seen_booking_ids:
                    raise ApiError(400, "RESCHEDULE_DUPLICATE_BOOKING",
                                   "同一笔订位在一批换档中只能列一次",
                                   {"booking_id": booking_id})
                seen_booking_ids.add(booking_id)

                booking = self.conn.execute(
                    "SELECT * FROM slot_bookings WHERE id=?", (booking_id,),
                ).fetchone()
                if booking is None:
                    raise ApiError(404, "BOOKING_NOT_FOUND", f"订位不存在: {booking_id}")
                if booking["status"] != "confirmed":
                    raise ApiError(409, "BOOKING_NOT_RESCHEDULABLE",
                                   "只有已正式确认的订位可以批量换档",
                                   {"booking_id": booking_id, "status": booking["status"]})

                remove = self._canonical(raw.get("remove_segments"), "remove_segments")
                insert = self._canonical(raw.get("insert_segments"), "insert_segments")
                current = self._load(booking["segments"])

                # (2) remove must be fully inside the current schedule.
                if not iv.contains(current, remove):
                    raise ApiError(409, "RESCHEDULE_REMOVE_OUTSIDE_CURRENT",
                                   "移出区间必须全部属于该订位的当前排期，整批拒绝",
                                   {"booking_id": booking_id,
                                    "outside": iv.subtract(remove, current)})

                # (3) equal minute totals per booking.
                removed_minutes = iv.total_minutes(remove)
                if removed_minutes != iv.total_minutes(insert):
                    raise ApiError(409, "RESCHEDULE_MINUTES_MISMATCH",
                                   "每笔订位移出的总分钟数必须等于补入的总分钟数，整批拒绝",
                                   {"booking_id": booking_id,
                                    "removed_minutes": removed_minutes,
                                    "inserted_minutes": iv.total_minutes(insert)})

                # (4) both sides strictly later than the server's current minute.
                past = [s for s in iv.union(remove, insert)
                        if int(s["start"]) <= current_minute]
                if past:
                    raise ApiError(409, "RESCHEDULE_PAST_SLOT",
                                   "移出与替换区间都只能涉及服务端当前分钟之后的档期，整批拒绝",
                                   {"booking_id": booking_id, "server_minute": current_minute,
                                    "past_segments": past})

                # (5) remove and insert must not overlap for one booking.
                if iv.overlap(remove, insert):
                    raise ApiError(409, "RESCHEDULE_REMOVE_INSERT_OVERLAP",
                                   "同一笔订位的移出和替换范围不得重叠，整批拒绝",
                                   {"booking_id": booking_id,
                                    "overlap": iv.intersect(remove, insert)})

                # (6a) insert must be inside the holder's current entitlement.
                holder = booking["holder"]
                in_hand = self.slots.usable_segments(holder)
                if not iv.contains(in_hand, insert):
                    raise ApiError(409, "RESCHEDULE_NOT_ENTITLED",
                                   "替换位置必须属于该订位持有人当时仍有权使用的时段，整批拒绝",
                                   {"booking_id": booking_id, "holder": holder,
                                    "missing": iv.subtract(insert, in_hand)})

                # (6b) contracted bookings may only move inside contract zones.
                _contract_id, contract_zones = self._contract_zones(booking_id)
                if contract_zones:
                    bad_zones = sorted({str(s["zone_id"]) for s in insert}
                                       - contract_zones)
                    if bad_zones:
                        raise ApiError(409, "RESCHEDULE_CONTRACT_ZONE",
                                       "替换分区不在合同通知的目标分区内，整批拒绝",
                                       {"booking_id": booking_id, "bad_zones": bad_zones,
                                        "contract_zones": sorted(contract_zones)})

                retained = iv.subtract(current, remove)
                # A booking must not overwrite the part of itself it keeps.
                if iv.overlap(insert, retained):
                    raise ApiError(409, "RESCHEDULE_SELF_OVERLAP",
                                   "替换区间与该订位继续保留的排期重叠，整批拒绝",
                                   {"booking_id": booking_id,
                                    "overlap": iv.intersect(insert, retained)})
                after = iv.union(retained, insert)
                parsed.append({
                    "booking_id": booking_id,
                    "holder": holder,
                    "remove": remove,
                    "insert": insert,
                    "before": current,
                    "after": after,
                })

            # (7) Final-state conflict check over every active booking.
            batch_ids = {p["booking_id"] for p in parsed}
            new_occupancy = {p["booking_id"]: p["after"] for p in parsed}
            others = [
                row for row in self.conn.execute(
                    "SELECT * FROM slot_bookings WHERE status IN (?,?) ORDER BY created_at, id",
                    ACTIVE_BOOKING_STATUSES,
                ).fetchall()
                if row["id"] not in batch_ids
            ]
            conflicts: list[dict[str, Any]] = []
            # New occupancies vs every booking that keeps occupying its slots.
            for other in others:
                other_segments = self._load(other["segments"])
                for p in parsed:
                    clash = iv.intersect(new_occupancy[p["booking_id"]], other_segments)
                    if clash:
                        conflicts.append({
                            "booking_id": p["booking_id"],
                            "conflicts_with": other["id"],
                            "other_status": other["status"],
                            "segments": clash,
                        })
            # New occupancies must also be pairwise disjoint inside the batch.
            for i, left in enumerate(parsed):
                for right in parsed[i + 1:]:
                    clash = iv.intersect(left["after"], right["after"])
                    if clash:
                        conflicts.append({
                            "booking_id": left["booking_id"],
                            "conflicts_with": right["booking_id"],
                            "other_status": "same_batch",
                            "segments": clash,
                        })
            if conflicts:
                raise ApiError(409, "RESCHEDULE_CONFLICT",
                               "按整批完成后的占位判断存在冲突，整批拒绝",
                               {"conflicts": conflicts})

            # -------------------------------------------------- commit atomically
            reschedule_id = new_id("RS")
            ts = self._clock()
            moved_minutes = sum(iv.total_minutes(p["remove"]) for p in parsed)
            for line_no, p in enumerate(parsed, start=1):
                self.conn.execute(
                    "UPDATE slot_bookings SET segments=? WHERE id=?",
                    (json.dumps(p["after"], ensure_ascii=False), p["booking_id"]),
                )
                self.conn.execute(
                    "INSERT INTO slot_reschedule_items(reschedule_id,line_no,booking_id,"
                    "holder,remove_segments,insert_segments,before_segments,after_segments) "
                    "VALUES(?,?,?,?,?,?,?,?)",
                    (reschedule_id, line_no, p["booking_id"], p["holder"],
                     json.dumps(p["remove"], ensure_ascii=False),
                     json.dumps(p["insert"], ensure_ascii=False),
                     json.dumps(p["before"], ensure_ascii=False),
                     json.dumps(p["after"], ensure_ascii=False)),
                )
                # Permit continuity: shrink every still-usable bound permit to
                # the minutes that have continuously belonged to the booking.
                for g in self.conn.execute(
                    "SELECT * FROM grants WHERE booking_id=? AND status='issued'",
                    (p["booking_id"],),
                ).fetchall():
                    keys = g.keys()
                    if "valid_booking_segments" in keys and g["valid_booking_segments"]:
                        valid = self._load(g["valid_booking_segments"])
                    else:
                        # Defensive fallback for rows older than the feature.
                        valid = self._load(booking["segments"])
                    shrunk = iv.intersect(valid, p["after"])
                    self.conn.execute(
                        "UPDATE grants SET valid_booking_segments=? WHERE id=?",
                        (json.dumps(shrunk, ensure_ascii=False), g["id"]),
                    )

            items_payload = [
                {
                    "line_no": line_no,
                    "booking_id": p["booking_id"],
                    "holder": p["holder"],
                    "remove_segments": p["remove"],
                    "insert_segments": p["insert"],
                    "before_segments": p["before"],
                    "after_segments": p["after"],
                }
                for line_no, p in enumerate(parsed, start=1)
            ]
            snapshot = {
                "reschedule_id": reschedule_id,
                "operation_id": operation_id,
                "note": body.get("note"),
                "accepted_minute": current_minute,
                "item_count": len(parsed),
                "moved_minutes": moved_minutes,
                "created_at": ts,
                "items": items_payload,
            }
            self.conn.execute(
                "INSERT INTO slot_reschedules(id,operation_id,note,accepted_minute,"
                "item_count,moved_minutes,created_at,payload_json) VALUES(?,?,?,?,?,?,?,?)",
                (reschedule_id, operation_id, body.get("note"), current_minute,
                 len(parsed), moved_minutes, ts,
                 json.dumps(snapshot, ensure_ascii=False)),
            )
            self.conn.commit()
            self.emit_event("SLOT_RESCHEDULE_COMMITTED", reschedule_id, {
                "operation_id": operation_id,
                "accepted_minute": current_minute,
                "bookings": [p["booking_id"] for p in parsed],
                "moved_minutes": moved_minutes,
            })
            return 201, {"ok": True, "reschedule": snapshot}

        return self._idempotent(operation_id, payload, _work)

    # ---------------------------------------------------------------- queries
    def _row_dict(self, row: sqlite3.Row) -> dict[str, Any]:
        snapshot = json.loads(row["payload_json"])
        items = [
            {
                "line_no": r["line_no"],
                "booking_id": r["booking_id"],
                "holder": r["holder"],
                "remove_segments": self._load(r["remove_segments"]),
                "insert_segments": self._load(r["insert_segments"]),
                "before_segments": self._load(r["before_segments"]),
                "after_segments": self._load(r["after_segments"]),
            }
            for r in self.conn.execute(
                "SELECT * FROM slot_reschedule_items WHERE reschedule_id=? ORDER BY line_no",
                (row["id"],),
            ).fetchall()
        ]
        snapshot["items"] = items
        return snapshot

    def list_reschedules(self) -> dict[str, Any]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM slot_reschedules ORDER BY created_at, id").fetchall()
            return {"ok": True, "reschedules": [self._row_dict(r) for r in rows]}

    def get_reschedule(self, reschedule_id: str) -> dict[str, Any]:
        with self._lock:
            row = self.conn.execute(
                "SELECT * FROM slot_reschedules WHERE id=?", (reschedule_id,),
            ).fetchone()
            if row is None:
                raise ApiError(404, "RESCHEDULE_NOT_FOUND",
                               f"换档批次不存在: {reschedule_id}")
            return {"ok": True, "reschedule": self._row_dict(row)}

    def history_for_booking(self, booking_id: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT r.* FROM slot_reschedules r "
                "JOIN slot_reschedule_items i ON i.reschedule_id = r.id "
                "WHERE i.booking_id=? ORDER BY r.created_at, r.id",
                (booking_id,),
            ).fetchall()
            out: list[dict[str, Any]] = []
            for row in rows:
                snapshot = self._row_dict(row)
                item = next(it for it in snapshot["items"]
                             if it["booking_id"] == booking_id)
                out.append({
                    "reschedule_id": snapshot["reschedule_id"],
                    "operation_id": snapshot["operation_id"],
                    "accepted_minute": snapshot["accepted_minute"],
                    "created_at": snapshot["created_at"],
                    "note": snapshot["note"],
                    **item,
                })
            return out
