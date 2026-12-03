"""Advertising-contract billing domain.

This module adds contract-based settlement on top of the existing notice /
trial-license / playback-audit flow and the slot-booking domain, without
changing any of their entrypoints.

Settlement facts
----------------
* A contract fixes, at registration time: the payer (advertiser), one existing
  notice, a set of *confirmed* slot bookings, a positive integer unit price
  (fractional currency units, e.g. cents) per booking and a maximum number of
  paid plays for the whole contract.  A booking can belong to at most one
  contract and the terms never change after registration.
* A play can only be billed to a booking when the play permit issued for the
  notice was *bound* to that booking.  Unbound trial permits keep running
  exactly as before and are never billable.
* Settlement uses the booking/zone bound at permit issuance and the server
  acceptance time of ``/v1/receiver/start`` (its Unix minute, half-open).
* Only a play that has received a ``completed`` audit through the existing
  audit flow counts.  Unbound, not-yet-reported and interrupted plays never
  count.  Finance can additionally exclude a false audit by audit number;
  the original playback audit row is never deleted or rewritten.

Selection rules (deterministic, recomputed from scratch every time)
-------------------------------------------------------------------
1. For every (booking, zone, minute) at most one play counts: the earliest
   still-eligible play, ordered by server start time and then session id.
2. Per contract, candidates are taken in that same order up to the contract's
   maximum paid count.
3. Late reports and audit exclusions therefore reshuffle which bookings hold
   the paid slots; billing never mutates history, it only posts the delta.

Bills are immutable snapshots.  Each new bill fixes the current delta against
the net state already posted by earlier bills: a previously posted play that
is pushed out, swapped to another audit or excluded produces an explicit
reversal line followed by the new charge line, even when the bill total nets
to zero.  Without a delta no bill is created.

All finance write operations require a business ``operation_id``: re-sending
the same id with the same content returns the first result, reusing the id
with different content is rejected.  Every state change is committed to
SQLite before the HTTP response is returned, so the service can be restarted
and queries / catch-up bills keep working.
"""

from __future__ import annotations

import json
import sqlite3
import threading
from typing import Any, Callable

import intervals as iv
from protocol import ApiError, hash_object, new_id, now

BILLING_SCHEMA = """
CREATE TABLE IF NOT EXISTS ad_contracts (
    id TEXT PRIMARY KEY,
    notice_id TEXT NOT NULL,
    payer TEXT NOT NULL,
    max_paid_count INTEGER NOT NULL,
    note TEXT,
    status TEXT NOT NULL,
    created_at REAL NOT NULL,
    operation_id TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS ad_contract_bookings (
    contract_id TEXT NOT NULL,
    booking_id TEXT PRIMARY KEY,
    unit_price_cents INTEGER NOT NULL,
    created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_ad_contract_bookings_contract
    ON ad_contract_bookings(contract_id);
CREATE TABLE IF NOT EXISTS audit_exclusions (
    audit_no TEXT PRIMARY KEY,
    reason TEXT NOT NULL,
    operation_id TEXT NOT NULL,
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS bills (
    id TEXT PRIMARY KEY,
    seq INTEGER NOT NULL UNIQUE,
    total_amount_cents INTEGER NOT NULL,
    line_count INTEGER NOT NULL,
    note TEXT,
    operation_id TEXT NOT NULL,
    created_at REAL NOT NULL,
    payload_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS bill_lines (
    bill_id TEXT NOT NULL,
    line_no INTEGER NOT NULL,
    contract_id TEXT NOT NULL,
    booking_id TEXT NOT NULL,
    payer TEXT NOT NULL,
    payee TEXT NOT NULL,
    zone_id TEXT NOT NULL,
    minute INTEGER NOT NULL,
    audit_no TEXT,
    amount_cents INTEGER NOT NULL,
    kind TEXT NOT NULL,
    PRIMARY KEY (bill_id, line_no)
);
CREATE INDEX IF NOT EXISTS idx_bill_lines_bill ON bill_lines(bill_id, line_no);
CREATE TABLE IF NOT EXISTS billing_operations (
    operation_id TEXT PRIMARY KEY,
    request_hash TEXT NOT NULL,
    response_status INTEGER NOT NULL,
    response_json TEXT NOT NULL,
    created_at REAL NOT NULL
);
"""

# A bill line is identified by the exact settlement slot it occupies.  The
# audit number attached to that slot may change (late report / exclusion), in
# which case the old line is reversed and a new one is posted.
KIND_ORDER = {"reversal": 0, "charge": 1}


class BillingStore:
    def __init__(self, conn: sqlite3.Connection,
                 emit_event: Callable[[str, str | None, dict[str, Any]], int],
                 lock: threading.RLock | None = None):
        self.conn = conn
        self.emit_event = emit_event
        # Shared with the host Store / SlotStore so reports, exclusions and
        # bill issuance linearise through one process-wide serial order.
        self._lock = lock or threading.RLock()
        self.conn.executescript(BILLING_SCHEMA)
        self.conn.commit()

    # ------------------------------------------------------------ utilities
    @staticmethod
    def _load(value: str | Any) -> Any:
        if isinstance(value, (list, dict)):
            return value
        return json.loads(value)

    @staticmethod
    def _positive_int(value: Any, field: str) -> int:
        if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
            raise ApiError(400, "INVALID_AMOUNT", f"{field} 必须是正整数，收到: {value!r}")
        return value

    @staticmethod
    def _non_empty_text(value: Any, field: str) -> str:
        if not isinstance(value, str) or not value.strip():
            raise ApiError(400, "INVALID_FIELD", f"{field} 不能为空")
        return value.strip()

    @staticmethod
    def _canonical_payload(value: Any) -> Any:
        """Order-insensitive copy for idempotency hashing.

        The contract booking list is set-valued (element order carries no
        meaning), so its entries are canonicalised by booking id before
        hashing; redeliveries in a different order therefore hash identically.
        """
        if isinstance(value, dict):
            return {k: BillingStore._canonical_payload(v) for k, v in value.items()}
        if isinstance(value, list):
            items = [BillingStore._canonical_payload(v) for v in value]
            if value and all(isinstance(x, dict) and "booking_id" in x for x in value):
                items = sorted(items,
                               key=lambda x: json.dumps(x, sort_keys=True, ensure_ascii=False))
            return items
        return value

    def _idempotent(self, operation_id: str | None, request_payload: dict[str, Any],
                    work: Callable[[], tuple[int, dict[str, Any]]]) -> dict[str, Any]:
        if not operation_id or not isinstance(operation_id, str):
            raise ApiError(400, "MISSING_OPERATION_ID", "财务写操作必须携带 operation_id")
        request_hash = hash_object(self._canonical_payload(request_payload))
        with self._lock:
            existing = self.conn.execute(
                "SELECT * FROM billing_operations WHERE operation_id=?", (operation_id,)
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
                "INSERT INTO billing_operations(operation_id,request_hash,response_status,"
                "response_json,created_at) VALUES(?,?,?,?,?)",
                (operation_id, request_hash, status,
                 json.dumps(result, ensure_ascii=False), now()),
            )
            self.conn.commit()
            return result

    def _notice_exists(self, notice_id: str) -> bool:
        return self.conn.execute(
            "SELECT 1 FROM notices WHERE id=?", (notice_id,)
        ).fetchone() is not None

    def _booking_row(self, booking_id: str) -> sqlite3.Row:
        row = self.conn.execute(
            "SELECT * FROM slot_bookings WHERE id=?", (booking_id,)
        ).fetchone()
        if row is None:
            raise ApiError(404, "BOOKING_NOT_FOUND", f"订位不存在: {booking_id}")
        return row

    def _contract_row(self, contract_id: str) -> sqlite3.Row:
        row = self.conn.execute(
            "SELECT * FROM ad_contracts WHERE id=?", (contract_id,)
        ).fetchone()
        if row is None:
            raise ApiError(404, "CONTRACT_NOT_FOUND", f"投放合同不存在: {contract_id}")
        return row

    # ------------------------------------------------------------ contracts
    def register_contract(self, body: dict[str, Any]) -> dict[str, Any]:
        operation_id = body.get("operation_id")
        payload = {k: v for k, v in body.items() if k != "operation_id"}

        def _work() -> tuple[int, dict[str, Any]]:
            notice_id = self._non_empty_text(body.get("notice_id"), "notice_id")
            if not self._notice_exists(notice_id):
                raise ApiError(404, "NOTICE_NOT_FOUND", f"通知不存在: {notice_id}")
            payer = self._non_empty_text(body.get("payer"), "payer")
            max_paid = self._positive_int(body.get("max_paid_count"), "max_paid_count")

            raw_bookings = body.get("bookings")
            if not isinstance(raw_bookings, list) or not raw_bookings:
                raise ApiError(400, "INVALID_BOOKINGS", "合同必须包含至少一笔已确认订位")
            seen: set[str] = set()
            bookings: list[dict[str, Any]] = []
            for item in raw_bookings:
                if not isinstance(item, dict):
                    raise ApiError(400, "INVALID_BOOKINGS", "bookings 元素必须是对象")
                booking_id = self._non_empty_text(item.get("booking_id"), "booking_id")
                if booking_id in seen:
                    raise ApiError(400, "DUPLICATE_BOOKING", f"订位在合同内重复: {booking_id}")
                seen.add(booking_id)
                price = self._positive_int(item.get("unit_price_cents"), "unit_price_cents")
                booking = self._booking_row(booking_id)
                if booking["status"] != "confirmed":
                    raise ApiError(409, "BOOKING_NOT_CONFIRMED",
                                   "只有已正式确认的订位才能登记进合同",
                                   {"booking_id": booking_id, "status": booking["status"]})
                already = self.conn.execute(
                    "SELECT contract_id FROM ad_contract_bookings WHERE booking_id=?",
                    (booking_id,),
                ).fetchone()
                if already is not None:
                    raise ApiError(409, "BOOKING_ALREADY_CONTRACTED",
                                   "订位只能归一份合同",
                                   {"booking_id": booking_id,
                                    "contract_id": already["contract_id"]})
                bookings.append({"booking_id": booking_id, "unit_price_cents": price})

            contract_id = new_id("AC")
            ts = now()
            self.conn.execute(
                "INSERT INTO ad_contracts(id,notice_id,payer,max_paid_count,note,status,"
                "created_at,operation_id) VALUES(?,?,?,?,?,'active',?,?)",
                (contract_id, notice_id, payer, max_paid, body.get("note"), ts, operation_id),
            )
            for item in bookings:
                self.conn.execute(
                    "INSERT INTO ad_contract_bookings(contract_id,booking_id,unit_price_cents,"
                    "created_at) VALUES(?,?,?,?)",
                    (contract_id, item["booking_id"], item["unit_price_cents"], ts),
                )
            self.conn.commit()
            self.emit_event("AD_CONTRACT_REGISTERED", contract_id,
                            {"notice_id": notice_id, "payer": payer,
                             "max_paid_count": max_paid,
                             "bookings": [b["booking_id"] for b in bookings]})
            return 201, {"ok": True, "contract": self.contract_dict(self._contract_row(contract_id))}

        return self._idempotent(operation_id, payload, _work)

    def contract_dict(self, row: sqlite3.Row) -> dict[str, Any]:
        items = self.conn.execute(
            "SELECT cb.*, sb.holder, sb.holder_name, sb.segments "
            "FROM ad_contract_bookings cb JOIN slot_bookings sb ON sb.id=cb.booking_id "
            "WHERE cb.contract_id=? ORDER BY cb.booking_id",
            (row["id"],),
        ).fetchall()
        return {
            "contract_id": row["id"],
            "notice_id": row["notice_id"],
            "payer": row["payer"],
            "max_paid_count": row["max_paid_count"],
            "note": row["note"],
            "status": row["status"],
            "created_at": row["created_at"],
            "operation_id": row["operation_id"],
            "bookings": [
                {
                    "booking_id": item["booking_id"],
                    "payee": item["holder"],
                    "holder_name": item["holder_name"],
                    "unit_price_cents": item["unit_price_cents"],
                    "segments": self._load(item["segments"]),
                }
                for item in items
            ],
        }

    def list_contracts(self) -> dict[str, Any]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM ad_contracts ORDER BY created_at, id").fetchall()
            return {"ok": True, "contracts": [self.contract_dict(r) for r in rows]}

    def get_contract(self, contract_id: str) -> dict[str, Any]:
        with self._lock:
            return {"ok": True, "contract": self.contract_dict(self._contract_row(contract_id))}

    # ---------------------------------------------------------- exclusions
    def exclude_audit(self, audit_no: str, body: dict[str, Any]) -> dict[str, Any]:
        operation_id = body.get("operation_id")
        payload = {"audit_no": audit_no,
                   **{k: v for k, v in body.items() if k != "operation_id"}}

        def _work() -> tuple[int, dict[str, Any]]:
            reason = self._non_empty_text(body.get("reason"), "reason")
            audit = self.conn.execute(
                "SELECT * FROM audits WHERE audit_no=?", (audit_no,)).fetchone()
            if audit is None:
                raise ApiError(404, "AUDIT_NOT_FOUND", f"播放审计不存在: {audit_no}")
            prior = self.conn.execute(
                "SELECT * FROM audit_exclusions WHERE audit_no=?", (audit_no,)).fetchone()
            if prior is not None:
                raise ApiError(409, "AUDIT_ALREADY_EXCLUDED",
                               "该审计已被排除出结算，原始审计仍可查询",
                               {"audit_no": audit_no,
                                "existing_reason": prior["reason"],
                                "existing_operation_id": prior["operation_id"]})
            ts = now()
            self.conn.execute(
                "INSERT INTO audit_exclusions(audit_no,reason,operation_id,created_at) "
                "VALUES(?,?,?,?)",
                (audit_no, reason, operation_id, ts),
            )
            self.conn.commit()
            self.emit_event("AUDIT_EXCLUDED_FROM_SETTLEMENT", audit_no,
                            {"reason": reason, "session_id": audit["session_id"]})
            return 200, {
                "ok": True,
                "exclusion": {
                    "audit_no": audit_no,
                    "reason": reason,
                    "operation_id": operation_id,
                    "created_at": ts,
                },
                "audit_still_available": True,
            }

        return self._idempotent(operation_id, payload, _work)

    def list_exclusions(self) -> dict[str, Any]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM audit_exclusions ORDER BY created_at, audit_no").fetchall()
            return {"ok": True, "exclusions": [dict(r) for r in rows]}

    # -------------------------------------------------- evidence lookup
    def get_audit_evidence(self, audit_no: str) -> dict[str, Any]:
        """Return the immutable audit plus every settlement pointer for it."""
        with self._lock:
            audit = self.conn.execute(
                "SELECT * FROM audits WHERE audit_no=?", (audit_no,)).fetchone()
            if audit is None:
                raise ApiError(404, "AUDIT_NOT_FOUND", f"播放审计不存在: {audit_no}")
            session = self.conn.execute(
                "SELECT * FROM sessions WHERE id=?", (audit["session_id"],)).fetchone()
            grant = self.conn.execute(
                "SELECT * FROM grants WHERE id=?", (session["grant_id"],)).fetchone()
            exclusion = self.conn.execute(
                "SELECT * FROM audit_exclusions WHERE audit_no=?", (audit_no,)).fetchone()
            contract_info = None
            if grant and grant["booking_id"]:
                cb = self.conn.execute(
                    "SELECT * FROM ad_contract_bookings WHERE booking_id=?",
                    (grant["booking_id"],),
                ).fetchone()
                if cb is not None:
                    contract = self._contract_row(cb["contract_id"])
                    contract_info = {
                        "contract_id": contract["id"],
                        "payer": contract["payer"],
                        "unit_price_cents": cb["unit_price_cents"],
                    }
            bill_refs = [
                {
                    "bill_id": r["bill_id"],
                    "line_no": r["line_no"],
                    "kind": r["kind"],
                    "amount_cents": r["amount_cents"],
                }
                for r in self.conn.execute(
                    "SELECT bill_id,line_no,kind,amount_cents FROM bill_lines "
                    "WHERE audit_no=? ORDER BY bill_id, line_no", (audit_no,)).fetchall()
            ]
            return {
                "ok": True,
                "audit": json.loads(audit["payload_json"]),
                "session": {
                    "session_id": session["id"],
                    "zone_id": session["zone_id"],
                    "started_at": session["started_at"],
                    "slot_minute": session["slot_minute"],
                    "booking_id": session["booking_id"],
                    "outcome": session["outcome"],
                    "fact_id": session["fact_id"],
                    "fact_sha256": session["fact_sha256"],
                },
                "bound_booking_id": grant["booking_id"] if grant else None,
                "contract": contract_info,
                "excluded": exclusion is not None,
                "exclusion": dict(exclusion) if exclusion else None,
                "bill_lines": bill_refs,
            }

    # -------------------------------------------------- eligibility engine
    def _eligible_candidates(self) -> list[dict[str, Any]]:
        """Raw eligible plays before per-slot dedup and contract capping."""
        rows = self.conn.execute(
            """
            SELECT a.audit_no, a.created_at AS audit_created_at,
                   s.id AS session_id, s.started_at, s.zone_id, s.slot_minute,
                   g.booking_id, cb.contract_id, cb.unit_price_cents,
                   c.payer, sb.holder AS payee
            FROM audits a
            JOIN sessions s ON s.id = a.session_id
            JOIN grants g ON g.id = s.grant_id
            JOIN ad_contract_bookings cb ON cb.booking_id = g.booking_id
            JOIN ad_contracts c ON c.id = cb.contract_id
            JOIN slot_bookings sb ON sb.id = cb.booking_id
            WHERE a.outcome = 'completed'
              AND NOT EXISTS (
                  SELECT 1 FROM audit_exclusions x WHERE x.audit_no = a.audit_no
              )
            ORDER BY s.started_at ASC, s.id ASC
            """
        ).fetchall()
        return [dict(r) for r in rows]

    def current_due(self) -> list[dict[str, Any]]:
        """Recompute the full set of plays that should currently be paid.

        Step 1: at most one play per (booking, zone, minute), earliest wins.
        Step 2: per contract, keep the earliest candidates within the cap.
        """
        with self._lock:
            return self._compute_due()

    def _compute_due(self) -> list[dict[str, Any]]:
        candidates = self._eligible_candidates()  # already ordered by start, session
        # Per-slot dedup: first candidate wins the (booking, zone, minute) slot.
        per_slot: dict[tuple[str, str, int], dict[str, Any]] = {}
        for cand in candidates:
            key = (cand["booking_id"], cand["zone_id"], int(cand["slot_minute"]))
            if key not in per_slot:
                per_slot[key] = cand

        # Per-contract cap, applied in the same global ordering.
        per_contract: dict[str, list[dict[str, Any]]] = {}
        caps = {r["id"]: int(r["max_paid_count"])
                for r in self.conn.execute("SELECT id,max_paid_count FROM ad_contracts")}
        due: list[dict[str, Any]] = []
        for cand in candidates:
            if per_slot.get((cand["booking_id"], cand["zone_id"],
                             int(cand["slot_minute"]))) is not cand:
                continue  # lost the per-slot dedup
            chosen = per_contract.setdefault(cand["contract_id"], [])
            if len(chosen) >= caps.get(cand["contract_id"], 0):
                continue
            chosen.append(cand)
            due.append(cand)
        return [self._due_entry(c) for c in due]

    @staticmethod
    def _line_key(entry: dict[str, Any]) -> tuple[str, str, int]:
        return entry["booking_id"], entry["zone_id"], int(entry["minute"])

    def _due_entry(self, cand: dict[str, Any]) -> dict[str, Any]:
        return {
            "contract_id": cand["contract_id"],
            "payer": cand["payer"],
            "payee": cand["payee"],
            "booking_id": cand["booking_id"],
            "zone_id": cand["zone_id"],
            "minute": int(cand["slot_minute"]),
            "audit_no": cand["audit_no"],
            "session_id": cand["session_id"],
            "started_at": cand["started_at"],
            "amount_cents": int(cand["unit_price_cents"]),
        }

    def _posted_state(self) -> dict[tuple[str, str, int], dict[str, Any]]:
        """Replay every issued bill in order to get the net posted entries."""
        posted: dict[tuple[str, str, int], dict[str, Any]] = {}
        bills = self.conn.execute("SELECT id FROM bills ORDER BY seq").fetchall()
        for bill in bills:
            lines = self.conn.execute(
                "SELECT * FROM bill_lines WHERE bill_id=? ORDER BY line_no", (bill["id"],))
            for line in lines:
                key = (line["booking_id"], line["zone_id"], int(line["minute"]))
                if line["kind"] == "charge":
                    posted[key] = dict(line)
                else:  # reversal always clears the slot it references
                    posted.pop(key, None)
        return posted

    def _pending_delta(self) -> list[dict[str, Any]]:
        due = self._compute_due()
        due_by_key = {self._line_key(e): e for e in due}
        posted = self._posted_state()
        lines: list[dict[str, Any]] = []

        # Pushed-out or excluded slots: reverse what was posted.
        for key, old in sorted(posted.items()):
            if key not in due_by_key:
                lines.append(self._reversal_line(old))
        # New slots and slots whose winning audit changed: reverse then charge.
        for key, entry in sorted(due_by_key.items()):
            old = posted.get(key)
            if old is None:
                lines.append(self._charge_line(entry))
            elif old["audit_no"] != entry["audit_no"]:
                lines.append(self._reversal_line(old))
                lines.append(self._charge_line(entry))
        lines.sort(key=lambda line: (
            line["zone_id"], int(line["minute"]), line["booking_id"],
            KIND_ORDER[line["kind"]],
        ))
        for idx, line in enumerate(lines, start=1):
            line["line_no"] = idx
        return lines

    @staticmethod
    def _charge_line(entry: dict[str, Any]) -> dict[str, Any]:
        return {
            "kind": "charge",
            "contract_id": entry["contract_id"],
            "payer": entry["payer"],
            "payee": entry["payee"],
            "booking_id": entry["booking_id"],
            "zone_id": entry["zone_id"],
            "minute": int(entry["minute"]),
            "audit_no": entry["audit_no"],
            "amount_cents": int(entry["amount_cents"]),
        }

    def _reversal_line(self, old: sqlite3.Row | dict[str, Any]) -> dict[str, Any]:
        return {
            "kind": "reversal",
            "contract_id": old["contract_id"],
            "payer": old["payer"],
            "payee": old["payee"],
            "booking_id": old["booking_id"],
            "zone_id": old["zone_id"],
            "minute": int(old["minute"]),
            "audit_no": old["audit_no"],
            "amount_cents": -abs(int(old["amount_cents"])),
        }

    # ------------------------------------------------------------- workspace
    def workspace(self) -> dict[str, Any]:
        with self._lock:
            due = self._compute_due()
            posted_map = self._posted_state()
            delta = self._pending_delta()
            posted = [
                {
                    "contract_id": line["contract_id"],
                    "payer": line["payer"],
                    "payee": line["payee"],
                    "booking_id": line["booking_id"],
                    "zone_id": line["zone_id"],
                    "minute": int(line["minute"]),
                    "audit_no": line["audit_no"],
                    "amount_cents": int(line["amount_cents"]),
                }
                for line in sorted(posted_map.values(),
                                   key=lambda l: (l["zone_id"], int(l["minute"]),
                                                  l["booking_id"]))
            ]
            next_seq = self.conn.execute(
                "SELECT COALESCE(MAX(seq),0)+1 FROM bills").fetchone()[0]
            return {
                "ok": True,
                "current_due": due,
                "posted": posted,
                "pending_delta": delta,
                "totals": {
                    "due_cents": sum(e["amount_cents"] for e in due),
                    "posted_cents": sum(e["amount_cents"] for e in posted),
                    "delta_cents": sum(e["amount_cents"] for e in delta),
                    "due_count": len(due),
                    "posted_count": len(posted),
                },
                "next_bill_seq": int(next_seq),
            }

    # ------------------------------------------------------------------ bills
    def issue_bill(self, body: dict[str, Any]) -> dict[str, Any]:
        operation_id = body.get("operation_id")
        payload = {k: v for k, v in body.items() if k != "operation_id"}

        def _work() -> tuple[int, dict[str, Any]]:
            lines = self._pending_delta()
            if not lines:
                # No delta: by contract no new bill is created.  The result is
                # still stored so an operation-id retry returns the same answer.
                return 200, {"ok": True, "created": False, "bill": None,
                             "message": "当前没有待补差额，不生成新账单"}

            seq_row = self.conn.execute("SELECT COALESCE(MAX(seq),0)+1 AS seq FROM bills")
            seq = int(seq_row.fetchone()["seq"])
            bill_id = new_id("BL")
            ts = now()
            total = sum(int(line["amount_cents"]) for line in lines)
            bill = {
                "bill_id": bill_id,
                "seq": seq,
                "created_at": ts,
                "note": body.get("note"),
                "total_amount_cents": total,
                "line_count": len(lines),
                "lines": lines,
            }
            for line in lines:
                self.conn.execute(
                    "INSERT INTO bill_lines(bill_id,line_no,contract_id,booking_id,payer,payee,"
                    "zone_id,minute,audit_no,amount_cents,kind) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                    (bill_id, line["line_no"], line["contract_id"], line["booking_id"],
                     line["payer"], line["payee"], line["zone_id"], int(line["minute"]),
                     line["audit_no"], int(line["amount_cents"]), line["kind"]),
                )
            snapshot = {"ok": True, "created": True, "bill": bill}
            self.conn.execute(
                "INSERT INTO bills(id,seq,total_amount_cents,line_count,note,operation_id,"
                "created_at,payload_json) VALUES(?,?,?,?,?,?,?,?)",
                (bill_id, seq, total, len(lines), body.get("note"), operation_id, ts,
                 json.dumps(snapshot, ensure_ascii=False)),
            )
            self.conn.commit()
            self.emit_event("SETTLEMENT_BILL_ISSUED", bill_id,
                            {"seq": seq, "total_amount_cents": total,
                             "line_count": len(lines)})
            return 201, snapshot

        return self._idempotent(operation_id, payload, _work)

    def list_bills(self) -> dict[str, Any]:
        with self._lock:
            rows = self.conn.execute("SELECT * FROM bills ORDER BY seq").fetchall()
            bills = []
            for row in rows:
                snapshot = json.loads(row["payload_json"])
                bills.append(snapshot["bill"])
            return {"ok": True, "bills": bills}

    def get_bill(self, bill_id: str) -> dict[str, Any]:
        with self._lock:
            row = self.conn.execute(
                "SELECT * FROM bills WHERE id=?", (bill_id,)).fetchone()
            if row is None:
                raise ApiError(404, "BILL_NOT_FOUND", f"账单不存在: {bill_id}")
            # The stored snapshot is returned verbatim: an issued bill never
            # changes content, even when later bills reverse its lines.
            return json.loads(row["payload_json"])
