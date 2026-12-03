"""Slot allocation, delegation, booking and reclaim domain.

The model is a grant tree whose leaves and roots are *allotments*::

    root allotment (operations registers non-overlapping initial slots + holder)
       └─ delegation grant (holder gives part of one source grant to someone)
             └─ delegation grant ...

Reclaim semantics are implemented without rewriting history:

* ``original_segments`` on a grant never changes after creation;
* every reclaim appends one row to ``slot_reclaims`` and one range to the
  target grant's ``reclaimed_segments``;
* a grant's *effective* range is its original range minus the reclaim ranges of
  itself and every ancestor grant — so reclaim flows down all layers together;
* confirmed bookings stay forever and keep occupying their segments even after
  the underlying grant range has been reclaimed away;
* a still-unconfirmed (held) booking is cancelled wholesale as soon as any part
  of it falls inside a reclaimed range.

Everything is stored as canonical interval lists (see :mod:`intervals`); work
and storage grow with the number of touched boundaries, never with minute
count.  A single process-wide write lock plus one SQLite transaction per
command gives a legal serial order for concurrent reclaim/delegation/booking
operations, and every state change is durable in SQLite before the HTTP
response is returned, so a restart can resume and answer queries.
"""

from __future__ import annotations

import json
import sqlite3
import threading
from typing import Any, Callable

import intervals as iv
from protocol import ApiError, hash_object, new_id, now

SLOT_SCHEMA = """
CREATE TABLE IF NOT EXISTS slot_grants (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,                 -- root | delegation
    parent_grant_id TEXT,
    source_grant_id TEXT,               -- delegation: the grant it was carved from
    holder TEXT NOT NULL,
    holder_name TEXT,
    grantor TEXT,                       -- who performed the delegation (None for root)
    original_segments TEXT NOT NULL,    -- canonical JSON, immutable after creation
    reclaimed_segments TEXT NOT NULL DEFAULT '[]',
    status TEXT NOT NULL,               -- active (reclaim is tracked as ranges)
    created_at REAL NOT NULL,
    operation_id TEXT
);
CREATE TABLE IF NOT EXISTS slot_reclaims (
    id TEXT PRIMARY KEY,
    grant_id TEXT NOT NULL,
    grantor TEXT NOT NULL,
    segments TEXT NOT NULL,             -- canonical JSON, inside grant effective range
    reason TEXT,
    operation_id TEXT NOT NULL,
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS slot_bookings (
    id TEXT PRIMARY KEY,
    holder TEXT NOT NULL,
    holder_name TEXT,
    segments TEXT NOT NULL,             -- canonical JSON, CURRENT schedule (moved by reschedules)
    original_segments TEXT NOT NULL DEFAULT '[]',  -- immutable schedule captured at booking time
    status TEXT NOT NULL,               -- held | confirmed | cancelled
    note TEXT,
    operation_id TEXT NOT NULL,
    created_at REAL NOT NULL,
    confirmed_at REAL,
    cancelled_at REAL,
    cancel_reason TEXT,
    cancel_reclaim_id TEXT,
    cancel_operation_id TEXT
);
CREATE INDEX IF NOT EXISTS idx_slot_grants_holder ON slot_grants(holder);
CREATE INDEX IF NOT EXISTS idx_slot_grants_parent ON slot_grants(parent_grant_id);
CREATE INDEX IF NOT EXISTS idx_slot_bookings_holder ON slot_bookings(holder);
CREATE INDEX IF NOT EXISTS idx_slot_bookings_status ON slot_bookings(status);
CREATE TABLE IF NOT EXISTS slot_operations (
    operation_id TEXT PRIMARY KEY,
    request_hash TEXT NOT NULL,
    response_status INTEGER NOT NULL,
    response_json TEXT NOT NULL,
    created_at REAL NOT NULL
);
"""

ACTIVE_BOOKING_STATUSES = ("held", "confirmed")


class SlotStore:
    def __init__(self, conn: sqlite3.Connection, emit_event: Callable[[str, str | None, dict[str, Any]], int],
                 lock: threading.RLock | None = None):
        self.conn = conn
        self.emit_event = emit_event
        # Shared with the host Store when present, so notice/session writes and
        # slot writes linearise through one process-wide lock.
        self._lock = lock or threading.RLock()
        self.conn.executescript(SLOT_SCHEMA)
        self.conn.commit()

    # ------------------------------------------------------------------ utils
    def _valid_zone_ids(self) -> set[str]:
        return {r["id"] for r in self.conn.execute("SELECT id FROM zones").fetchall()}

    def _canonical_segments(self, body: dict[str, Any], field: str = "segments") -> list[dict[str, Any]]:
        raw = body.get(field)
        if not isinstance(raw, list) or not raw:
            raise ApiError(400, "INVALID_SEGMENTS", "segments 必须是非空时段数组")
        try:
            segments = iv.normalize(raw)
        except iv.IntervalError as exc:
            raise ApiError(400, "INVALID_SEGMENTS", str(exc)) from exc
        known = self._valid_zone_ids()
        unknown = sorted({str(s["zone_id"]) for s in segments} - known)
        if unknown:
            raise ApiError(400, "UNKNOWN_ZONE", f"未知分区: {unknown}")
        return segments

    @staticmethod
    def _load_segments(value: str | list[Any]) -> list[dict[str, Any]]:
        if isinstance(value, list):
            return value
        return json.loads(value)

    def _grant_row(self, grant_id: str) -> sqlite3.Row:
        row = self.conn.execute("SELECT * FROM slot_grants WHERE id=?", (grant_id,)).fetchone()
        if row is None:
            raise ApiError(404, "GRANT_NOT_FOUND", f"时段分配/转授不存在: {grant_id}")
        return row

    def _booking_row(self, booking_id: str) -> sqlite3.Row:
        row = self.conn.execute("SELECT * FROM slot_bookings WHERE id=?", (booking_id,)).fetchone()
        if row is None:
            raise ApiError(404, "BOOKING_NOT_FOUND", f"订位不存在: {booking_id}")
        return row

    def _all_grants(self) -> list[sqlite3.Row]:
        return self.conn.execute("SELECT * FROM slot_grants ORDER BY created_at, id").fetchall()

    def _all_bookings(self) -> list[sqlite3.Row]:
        return self.conn.execute("SELECT * FROM slot_bookings ORDER BY created_at, id").fetchall()

    # ------------------------------------------------------- derived ranges
    def _ancestor_chain(self, row: sqlite3.Row) -> list[sqlite3.Row]:
        chain: list[sqlite3.Row] = []
        current = row
        seen: set[str] = set()
        while current is not None:
            if current["id"] in seen:
                raise ApiError(500, "GRANT_CYCLE", "转授关系出现环路，数据异常")
            seen.add(current["id"])
            chain.append(current)
            parent_id = current["parent_grant_id"]
            if parent_id is None:
                break
            current = self._grant_row(parent_id)
        return chain

    def effective_segments(self, row: sqlite3.Row) -> list[dict[str, Any]]:
        """Original range minus reclaims on this grant and every ancestor.

        Reclaim only travels back up the *specified* delegation's own path:
        reclaims attached to unrelated grants never enter the subtraction.
        """
        result = self._load_segments(row["original_segments"])
        for ancestor in self._ancestor_chain(row):
            result = iv.subtract(result, self._load_segments(ancestor["reclaimed_segments"]))
        return result

    def _grants_of_holder(self, holder: str) -> list[sqlite3.Row]:
        return self.conn.execute(
            "SELECT * FROM slot_grants WHERE holder=? ORDER BY created_at, id", (holder,)
        ).fetchall()

    def _active_bookings(self) -> list[sqlite3.Row]:
        return self.conn.execute(
            "SELECT * FROM slot_bookings WHERE status IN (?,?) ORDER BY created_at, id",
            ACTIVE_BOOKING_STATUSES,
        ).fetchall()

    def holder_segments(self, holder: str) -> list[dict[str, Any]]:
        """Union of effective ranges the holder currently has in hand."""
        merged: list[dict[str, Any]] = []
        for row in self._grants_of_holder(holder):
            merged = iv.union(merged, self.effective_segments(row))
        return merged

    def available_segments(self, holder: str) -> list[dict[str, Any]]:
        """What the holder may still book or delegate: in hand, not passed on,
        not occupied by an active (held/confirmed) booking."""
        result = self.usable_segments(holder)
        for booking in self._active_bookings():
            if booking["holder"] == holder:
                result = iv.subtract(result, self._load_segments(booking["segments"]))
        return result

    def usable_segments(self, holder: str) -> list[dict[str, Any]]:
        """Ranges the holder still retains the right to *use*: the effective
        in-hand ranges minus ranges currently passed on through child
        delegations.

        Active bookings are intentionally NOT subtracted: a booking keeps
        occupying its range while the holder retains the underlying use right,
        and occupancy conflicts are judged separately (so a batch reschedule
        may move one booking into a slot another booking frees in the same
        batch).
        """
        result = self.holder_segments(holder)
        for row in self._grants_of_holder(holder):
            children = self.conn.execute(
                "SELECT * FROM slot_grants WHERE parent_grant_id=?", (row["id"],)
            ).fetchall()
            for child in children:
                result = iv.subtract(result, self.effective_segments(child))
        return result

    def available_in_grant(self, grant_row: sqlite3.Row) -> list[dict[str, Any]]:
        """Available part of one specific source grant for its current holder."""
        result = self.effective_segments(grant_row)
        children = self.conn.execute(
            "SELECT * FROM slot_grants WHERE parent_grant_id=?", (grant_row["id"],)
        ).fetchall()
        for child in children:
            result = iv.subtract(result, self.effective_segments(child))
        for booking in self._active_bookings():
            if booking["holder"] == grant_row["holder"]:
                result = iv.subtract(result, self._load_segments(booking["segments"]))
        return result

    # ------------------------------------------------------------- idempotency
    @staticmethod
    def _canonical_payload(value: Any) -> Any:
        """Order-insensitive copy for idempotency hashing.

        Segment lists are set-valued (their JSON element order carries no
        meaning), so they are normalised before hashing; two redeliveries with
        the same segments in a different order therefore hash identically.
        """
        if isinstance(value, dict):
            return {k: SlotStore._canonical_payload(v) for k, v in value.items()}
        if isinstance(value, list):
            if value and all(isinstance(x, dict) and {"zone_id", "start", "end"} <= set(x) for x in value):
                try:
                    return iv.normalize(value)
                except iv.IntervalError:
                    pass
            return [SlotStore._canonical_payload(v) for v in value]
        return value

    def _idempotent(self, operation_id: str | None, request_payload: dict[str, Any],
                    work: Callable[[], tuple[int, dict[str, Any]]]) -> dict[str, Any]:
        if not operation_id or not isinstance(operation_id, str):
            raise ApiError(400, "MISSING_OPERATION_ID", "写操作必须携带 operation_id")
        request_hash = hash_object(self._canonical_payload(request_payload))
        with self._lock:
            existing = self.conn.execute(
                "SELECT * FROM slot_operations WHERE operation_id=?", (operation_id,)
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
                "INSERT INTO slot_operations(operation_id,request_hash,response_status,response_json,created_at) "
                "VALUES(?,?,?,?,?)",
                (operation_id, request_hash, status,
                 json.dumps(result, ensure_ascii=False), now()),
            )
            self.conn.commit()
            return result

    # --------------------------------------------------------------- commands
    def register_initial(self, body: dict[str, Any]) -> dict[str, Any]:
        operation_id = body.get("operation_id")
        payload = {k: v for k, v in body.items() if k != "operation_id"}

        def _work() -> tuple[int, dict[str, Any]]:
            holder = body.get("holder")
            if not isinstance(holder, str) or not holder:
                raise ApiError(400, "INVALID_HOLDER", "初始分配必须指定持有人 holder")
            try:
                segments = iv.assert_no_overlap(body.get("segments"))
            except iv.IntervalError as exc:
                raise ApiError(400, "INVALID_SEGMENTS", str(exc)) from exc
            known = self._valid_zone_ids()
            unknown = sorted({str(s["zone_id"]) for s in segments} - known)
            if unknown:
                raise ApiError(400, "UNKNOWN_ZONE", f"未知分区: {unknown}")

            # Initial allotments of the same partition must not overlap.
            roots = self.conn.execute(
                "SELECT * FROM slot_grants WHERE kind='root'"
            ).fetchall()
            existing: list[dict[str, Any]] = []
            for root in roots:
                existing = iv.union(existing, self._load_segments(root["original_segments"]))
            if iv.overlap(existing, segments):
                raise ApiError(409, "INITIAL_SLOT_OVERLAP",
                               "初始时段与已登记的初始时段重叠，必须互不重叠",
                               {"overlap": iv.intersect(existing, segments)})

            grant_id = new_id("SG")
            ts = now()
            self.conn.execute(
                "INSERT INTO slot_grants(id,kind,parent_grant_id,source_grant_id,holder,holder_name,"
                "grantor,original_segments,reclaimed_segments,status,created_at,operation_id) "
                "VALUES(?, 'root', NULL, NULL, ?, ?, ?, ?, '[]', 'active', ?, ?)",
                (grant_id, holder, body.get("holder_name") or holder, body.get("grantor") or "operations",
                 json.dumps(segments, ensure_ascii=False), ts, operation_id),
            )
            self.conn.commit()
            row = self._grant_row(grant_id)
            self.emit_event("SLOT_INITIAL_REGISTERED", grant_id,
                            {"holder": holder, "segments": segments, "minutes": iv.total_minutes(segments)})
            return 201, {"ok": True, "grant": self.grant_dict(row)}

        return self._idempotent(operation_id, payload, _work)

    def delegate(self, body: dict[str, Any]) -> dict[str, Any]:
        operation_id = body.get("operation_id")
        payload = {k: v for k, v in body.items() if k != "operation_id"}

        def _work() -> tuple[int, dict[str, Any]]:
            source_id = body.get("source_grant_id")
            source = self._grant_row(source_id)
            from_holder = body.get("from_holder")
            if not isinstance(from_holder, str) or not from_holder:
                raise ApiError(400, "INVALID_HOLDER", "转授必须指定 from_holder")
            if source["holder"] != from_holder:
                raise ApiError(403, "NOT_GRANT_HOLDER",
                               "转授人不是该来源分配/转授的当前持有人",
                               {"source_grant_id": source_id, "current_holder": source["holder"]})
            to_holder = body.get("to_holder")
            if not isinstance(to_holder, str) or not to_holder:
                raise ApiError(400, "INVALID_HOLDER", "转授必须指定接手人 to_holder")
            if to_holder == from_holder:
                raise ApiError(400, "SELF_DELEGATION", "不能转授给自己")
            segments = self._canonical_segments(body)

            available = self.available_in_grant(source)
            if not iv.contains(available, segments):
                raise ApiError(409, "RANGE_NOT_AVAILABLE",
                               "转授范围必须全部是来源下尚未订出、尚未转授且未被收回的时段",
                               {"missing": iv.subtract(segments, available)})

            grant_id = new_id("SG")
            ts = now()
            self.conn.execute(
                "INSERT INTO slot_grants(id,kind,parent_grant_id,source_grant_id,holder,holder_name,"
                "grantor,original_segments,reclaimed_segments,status,created_at,operation_id) "
                "VALUES(?, 'delegation', ?, ?, ?, ?, ?, ?, '[]', 'active', ?, ?)",
                (grant_id, source_id, source_id, to_holder, body.get("to_holder_name") or to_holder,
                 from_holder, json.dumps(segments, ensure_ascii=False), ts, operation_id),
            )
            self.conn.commit()
            row = self._grant_row(grant_id)
            self.emit_event("SLOT_DELEGATED", grant_id,
                            {"from_holder": from_holder, "to_holder": to_holder,
                             "source_grant_id": source_id, "segments": segments})
            return 201, {"ok": True, "grant": self.grant_dict(row)}

        return self._idempotent(operation_id, payload, _work)

    def book(self, body: dict[str, Any]) -> dict[str, Any]:
        operation_id = body.get("operation_id")
        payload = {k: v for k, v in body.items() if k != "operation_id"}

        def _work() -> tuple[int, dict[str, Any]]:
            holder = body.get("holder")
            if not isinstance(holder, str) or not holder:
                raise ApiError(400, "INVALID_HOLDER", "订位必须指定持有人 holder")
            segments = self._canonical_segments(body)
            # Whole-order acceptance: every segment across every zone must be
            # available to this holder, otherwise the entire booking is rejected.
            available = self.available_segments(holder)
            if not iv.contains(available, segments):
                raise ApiError(409, "BOOKING_NOT_COVERED",
                               "所选范围未全部在持有人手上或已被订走，整单拒绝",
                               {"missing": iv.subtract(segments, available)})

            booking_id = new_id("SLB")
            ts = now()
            self.conn.execute(
                "INSERT INTO slot_bookings(id,holder,holder_name,segments,original_segments,"
                "status,note,operation_id,created_at) "
                "VALUES(?,?,?,?,?,'held',?,?,?)",
                (booking_id, holder, body.get("holder_name") or holder,
                 json.dumps(segments, ensure_ascii=False),
                 json.dumps(segments, ensure_ascii=False),
                 body.get("note"), operation_id, ts),
            )
            self.conn.commit()
            row = self._booking_row(booking_id)
            self.emit_event("SLOT_BOOKING_HELD", booking_id,
                            {"holder": holder, "segments": segments,
                             "minutes": iv.total_minutes(segments)})
            return 201, {"ok": True, "booking": self.booking_dict(row)}

        return self._idempotent(operation_id, payload, _work)

    def withdraw(self, booking_id: str, body: dict[str, Any]) -> dict[str, Any]:
        operation_id = body.get("operation_id")
        payload = {"booking_id": booking_id, **{k: v for k, v in body.items() if k != "operation_id"}}

        def _work() -> tuple[int, dict[str, Any]]:
            row = self._booking_row(booking_id)
            holder = body.get("holder")
            if row["holder"] != holder:
                raise ApiError(403, "NOT_BOOKING_HOLDER", "只有订位持有人可以撤单")
            if row["status"] == "cancelled":
                raise ApiError(409, "BOOKING_ALREADY_CANCELLED",
                               "订位已取消，不能重复撤单",
                               {"cancel_reason": row["cancel_reason"]})
            if row["status"] == "confirmed":
                raise ApiError(409, "BOOKING_CONFIRMED", "已正式确认的订位不能撤单")
            ts = now()
            self.conn.execute(
                "UPDATE slot_bookings SET status='cancelled',cancelled_at=?,cancel_reason=?,"
                "cancel_operation_id=? WHERE id=?",
                (ts, "withdrawn_by_holder", operation_id, booking_id),
            )
            self.conn.commit()
            row = self._booking_row(booking_id)
            self.emit_event("SLOT_BOOKING_WITHDRAWN", booking_id,
                            {"holder": holder, "segments": self._load_segments(row["segments"])})
            return 200, {"ok": True, "booking": self.booking_dict(row)}

        return self._idempotent(operation_id, payload, _work)

    def confirm(self, booking_id: str, body: dict[str, Any]) -> dict[str, Any]:
        operation_id = body.get("operation_id")
        payload = {"booking_id": booking_id, **{k: v for k, v in body.items() if k != "operation_id"}}

        def _work() -> tuple[int, dict[str, Any]]:
            row = self._booking_row(booking_id)
            if row["status"] == "confirmed":
                return 200, {"ok": True, "booking": self.booking_dict(row)}
            if row["status"] == "cancelled":
                raise ApiError(409, "BOOKING_ALREADY_CANCELLED",
                               "订位已取消（可能因收回而取消），不能确认",
                               {"cancel_reason": row["cancel_reason"]})
            ts = now()
            self.conn.execute(
                "UPDATE slot_bookings SET status='confirmed',confirmed_at=? WHERE id=?",
                (ts, booking_id),
            )
            self.conn.commit()
            row = self._booking_row(booking_id)
            self.emit_event("SLOT_BOOKING_CONFIRMED", booking_id,
                            {"holder": row["holder"],
                             "segments": self._load_segments(row["segments"])})
            return 200, {"ok": True, "booking": self.booking_dict(row)}

        return self._idempotent(operation_id, payload, _work)

    def reclaim(self, body: dict[str, Any]) -> dict[str, Any]:
        operation_id = body.get("operation_id")
        payload = {k: v for k, v in body.items() if k != "operation_id"}

        def _work() -> tuple[int, dict[str, Any]]:
            grant_id = body.get("grant_id")
            grant = self._grant_row(grant_id)
            grantor = body.get("grantor")
            if not isinstance(grantor, str) or not grantor:
                raise ApiError(400, "INVALID_HOLDER", "收回必须指定 grantor")
            if grant["kind"] != "delegation":
                raise ApiError(400, "ROOT_NOT_RECLAIMABLE", "初始分配没有上游转授人，不能按转授收回")
            if grant["grantor"] != grantor:
                raise ApiError(403, "NOT_GRANTOR",
                               "只有该笔转授的转授人可以收回",
                               {"grant_id": grant_id, "grantor_of_record": grant["grantor"]})
            segments = self._canonical_segments(body)

            # The whole requested range must still belong to this delegation's
            # effective range; anything already reclaimed (here or upstream)
            # rejects the entire operation.
            effective = self.effective_segments(grant)
            if not iv.contains(effective, segments):
                raise ApiError(409, "RECLAIM_OUT_OF_SCOPE",
                               "收回范围必须全部仍属该笔转授的有效范围，整次拒绝",
                               {"outside": iv.subtract(segments, effective)})

            reclaim_id = new_id("RC")
            ts = now()
            self.conn.execute(
                "INSERT INTO slot_reclaims(id,grant_id,grantor,segments,reason,operation_id,created_at) "
                "VALUES(?,?,?,?,?,?,?)",
                (reclaim_id, grant_id, grantor, json.dumps(segments, ensure_ascii=False),
                 body.get("reason"), operation_id, ts),
            )
            new_reclaimed = iv.union(self._load_segments(grant["reclaimed_segments"]), segments)
            self.conn.execute(
                "UPDATE slot_grants SET reclaimed_segments=? WHERE id=?",
                (json.dumps(new_reclaimed, ensure_ascii=False), grant_id),
            )

            # Held bookings touching the reclaimed range are cancelled
            # *wholesale*; confirmed bookings keep occupying their segments.
            cancelled_bookings: list[dict[str, Any]] = []
            pinned_bookings: list[dict[str, Any]] = []
            for booking in self._active_bookings():
                bseg = self._load_segments(booking["segments"])
                if not iv.overlap(bseg, segments):
                    continue
                if booking["status"] == "held":
                    self.conn.execute(
                        "UPDATE slot_bookings SET status='cancelled',cancelled_at=?,cancel_reason=?,"
                        "cancel_reclaim_id=?,cancel_operation_id=? WHERE id=?",
                        (ts, "reclaimed", reclaim_id, operation_id, booking["id"]),
                    )
                    cancelled_bookings.append({"booking_id": booking["id"], "holder": booking["holder"],
                                               "segments": bseg})
                else:
                    pinned_bookings.append({"booking_id": booking["id"], "holder": booking["holder"],
                                            "segments": iv.intersect(bseg, segments)})

            self.conn.commit()
            self.emit_event("SLOT_RECLAIMED", reclaim_id,
                            {"grant_id": grant_id, "grantor": grantor, "segments": segments,
                             "cancelled_bookings": [b["booking_id"] for b in cancelled_bookings],
                             "pinned_confirmed": [b["booking_id"] for b in pinned_bookings]})
            return 200, {
                "ok": True,
                "reclaim_id": reclaim_id,
                "grant": self.grant_dict(self._grant_row(grant_id)),
                "cancelled_bookings": cancelled_bookings,
                "pinned_confirmed_bookings": pinned_bookings,
            }

        return self._idempotent(operation_id, payload, _work)

    # ------------------------------------------------------------- serializers
    def grant_dict(self, row: sqlite3.Row) -> dict[str, Any]:
        original = self._load_segments(row["original_segments"])
        reclaimed = self._load_segments(row["reclaimed_segments"])
        effective = self.effective_segments(row)
        return {
            "grant_id": row["id"],
            "kind": row["kind"],
            "parent_grant_id": row["parent_grant_id"],
            "source_grant_id": row["source_grant_id"],
            "holder": row["holder"],
            "holder_name": row["holder_name"],
            "grantor": row["grantor"],
            "status": row["status"],
            "original_segments": original,
            "reclaimed_segments": reclaimed,
            "effective_segments": effective,
            "available_segments": self.available_in_grant(row),
            "created_at": row["created_at"],
            "operation_id": row["operation_id"],
        }

    def booking_dict(self, row: sqlite3.Row) -> dict[str, Any]:
        keys = row.keys()
        original: list[dict[str, Any]] = []
        if "original_segments" in keys and row["original_segments"]:
            original = self._load_segments(row["original_segments"])
        else:
            # Rows created before the reschedule feature: the original schedule
            # equals the current one at the time the column is backfilled.
            original = self._load_segments(row["segments"])
        return {
            "booking_id": row["id"],
            "holder": row["holder"],
            "holder_name": row["holder_name"],
            "segments": self._load_segments(row["segments"]),
            "original_segments": original,
            "status": row["status"],
            "note": row["note"],
            "created_at": row["created_at"],
            "confirmed_at": row["confirmed_at"],
            "cancelled_at": row["cancelled_at"],
            "cancel_reason": row["cancel_reason"],
            "cancel_reclaim_id": row["cancel_reclaim_id"],
            "operation_id": row["operation_id"],
        }

    # ----------------------------------------------------------------- queries
    def list_grants(self) -> dict[str, Any]:
        with self._lock:
            grants = [self.grant_dict(r) for r in self._all_grants()]
            reclaims = [
                {
                    "reclaim_id": r["id"],
                    "grant_id": r["grant_id"],
                    "grantor": r["grantor"],
                    "segments": self._load_segments(r["segments"]),
                    "reason": r["reason"],
                    "operation_id": r["operation_id"],
                    "created_at": r["created_at"],
                }
                for r in self.conn.execute(
                    "SELECT * FROM slot_reclaims ORDER BY created_at, id").fetchall()
            ]
            return {"ok": True, "grants": grants, "reclaims": reclaims}

    def list_bookings(self, status: str | None = None) -> dict[str, Any]:
        with self._lock:
            if status:
                if status not in ("held", "confirmed", "cancelled"):
                    raise ApiError(400, "INVALID_STATUS", "status 只能是 held/confirmed/cancelled")
                rows = self.conn.execute(
                    "SELECT * FROM slot_bookings WHERE status=? ORDER BY created_at, id", (status,))
            else:
                rows = self.conn.execute("SELECT * FROM slot_bookings ORDER BY created_at, id")
            return {"ok": True, "bookings": [self.booking_dict(r) for r in rows]}

    def get_booking(self, booking_id: str) -> dict[str, Any]:
        with self._lock:
            return {"ok": True, "booking": self.booking_dict(self._booking_row(booking_id))}

    def holder_overview(self, holder: str) -> dict[str, Any]:
        with self._lock:
            grants = [self.grant_dict(r) for r in self._grants_of_holder(holder)]
            bookings = [
                self.booking_dict(r)
                for r in self.conn.execute(
                    "SELECT * FROM slot_bookings WHERE holder=? ORDER BY created_at, id", (holder,))
            ]
            return {
                "ok": True,
                "holder": holder,
                "in_hand_segments": self.holder_segments(holder),
                "available_segments": self.available_segments(holder),
                "grants": grants,
                "bookings": bookings,
            }

    def inventory(self, zone_id: str, start: int, end: int) -> dict[str, Any]:
        if not isinstance(start, int) or not isinstance(end, int) or isinstance(start, bool) or isinstance(end, bool):
            raise ApiError(400, "INVALID_WINDOW", "start/end 必须是整数分钟坐标")
        if end <= start:
            raise ApiError(400, "INVALID_WINDOW", "半开查询窗口要求 start < end")
        known = self._valid_zone_ids()
        if zone_id not in known:
            raise ApiError(400, "UNKNOWN_ZONE", f"未知分区: {zone_id}")
        window = [{"zone_id": zone_id, "start": start, "end": end}]
        with self._lock:
            # Current holders: effective range of every grant clipped to window.
            holders: dict[str, list[dict[str, Any]]] = {}
            for row in self._all_grants():
                part = iv.intersect(self.effective_segments(row), window)
                if part:
                    holders.setdefault(row["holder"], [])
                    holders[row["holder"]] = iv.union(holders[row["holder"]], part)

            # Bookable minutes per holder plus a merged union view.
            bookable_per_holder: dict[str, list[dict[str, Any]]] = {}
            bookable_union: list[dict[str, Any]] = []
            for row in self._all_grants():
                part = iv.intersect(self.available_segments(row["holder"]), window)
                if part:
                    bookable_per_holder.setdefault(row["holder"], [])
                    bookable_per_holder[row["holder"]] = iv.union(
                        bookable_per_holder[row["holder"]], part)
                    bookable_union = iv.union(bookable_union, part)

            # Active bookings still occupying slots inside the window.  Confirmed
            # bookings remain listed even when their underlying range was later
            # reclaimed away.
            occupying: list[dict[str, Any]] = []
            for booking in self._active_bookings():
                part = iv.intersect(self._load_segments(booking["segments"]), window)
                if part:
                    item = self.booking_dict(booking)
                    item["window_segments"] = part
                    occupying.append(item)

            return {
                "ok": True,
                "zone_id": zone_id,
                "window": {"start": start, "end": end},
                "current_holders": [
                    {"holder": holder, "segments": segments}
                    for holder, segments in sorted(holders.items())
                ],
                "bookable_segments": bookable_union,
                "bookable_per_holder": [
                    {"holder": holder, "segments": segments}
                    for holder, segments in sorted(bookable_per_holder.items())
                ],
                "occupying_bookings": occupying,
            }
