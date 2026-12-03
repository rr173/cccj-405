#!/usr/bin/env python3
"""Store-local broadcast service.

A single Python standard-library HTTP service owns notices, revocable trial
licenses, playback sessions, final field reports and stable audit numbers.

The important invariant is implemented at the start authorization point:
once a notice revocation is committed, ``/v1/receiver/start`` rejects every
license for that notice before any new playback session can be created.  An
already-started session is never rolled back by revocation; its final report
still creates the immutable audit record.
"""

from __future__ import annotations

import argparse
import json
import os
import secrets
import sqlite3
import sys
import threading
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlparse, parse_qs

sys.path.insert(0, str(Path(__file__).resolve().parent))

from protocol import (  # noqa: E402
    ApiError,
    audit_id,
    atomic_write_json,
    hash_object,
    hash_token,
    new_id,
    now,
    sha256_hex,
)
from slots import SlotStore  # noqa: E402
from billing import BillingStore  # noqa: E402
import intervals as iv  # noqa: E402

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS zones (
    id TEXT PRIMARY KEY,
    label TEXT NOT NULL,
    token TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS notices (
    id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    text TEXT NOT NULL,
    target_zones TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at REAL NOT NULL,
    revoked_at REAL,
    closed_at REAL,
    revocation_id TEXT
);
CREATE TABLE IF NOT EXISTS grants (
    id TEXT PRIMARY KEY,
    notice_id TEXT NOT NULL,
    zone_id TEXT NOT NULL,
    license_id TEXT NOT NULL,
    license_token TEXT NOT NULL,
    epoch INTEGER NOT NULL DEFAULT 1,
    status TEXT NOT NULL,
    play_seconds REAL NOT NULL,
    issued_at REAL NOT NULL,
    expires_at REAL,
    started_session_id TEXT,
    revoked_at REAL,
    revocation_id TEXT,
    revocation_note TEXT
);
CREATE TABLE IF NOT EXISTS capacity_loans (
    id TEXT PRIMARY KEY,
    zone_id TEXT NOT NULL,
    token TEXT NOT NULL,
    seconds REAL NOT NULL,
    ttl_seconds REAL NOT NULL,
    status TEXT NOT NULL,
    note TEXT,
    issued_at REAL NOT NULL,
    expires_at REAL NOT NULL,
    consumed_at REAL,
    session_id TEXT
);
CREATE TABLE IF NOT EXISTS sessions (
    id TEXT PRIMARY KEY,
    grant_id TEXT NOT NULL,
    notice_id TEXT NOT NULL,
    zone_id TEXT NOT NULL,
    license_id TEXT NOT NULL,
    status TEXT NOT NULL,
    clip_seconds REAL NOT NULL,
    authorized_seconds REAL NOT NULL,
    started_at REAL NOT NULL,
    deadline_at REAL NOT NULL,
    local_started_at REAL,
    local_finished_at REAL,
    finished_at REAL,
    outcome TEXT,
    fact_id TEXT,
    fact_sha256 TEXT,
    fact_json TEXT,
    report_json TEXT,
    audit_no TEXT,
    capacity_loan_id TEXT
);
CREATE TABLE IF NOT EXISTS audits (
    audit_no TEXT PRIMARY KEY,
    session_id TEXT NOT NULL UNIQUE,
    notice_id TEXT NOT NULL,
    zone_id TEXT NOT NULL,
    outcome TEXT NOT NULL,
    text_sha256 TEXT NOT NULL,
    fact_sha256 TEXT NOT NULL,
    revocation_after_start INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL,
    payload_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS revocations (
    id TEXT PRIMARY KEY,
    notice_id TEXT,
    scope TEXT NOT NULL,
    status TEXT NOT NULL,
    reason TEXT,
    created_at REAL NOT NULL,
    committed_at REAL NOT NULL,
    payload_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS preloads (
    id TEXT PRIMARY KEY,
    notice_id TEXT NOT NULL,
    zone_id TEXT NOT NULL,
    bundle_json TEXT NOT NULL,
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL NOT NULL,
    type TEXT NOT NULL,
    aggregate_id TEXT,
    payload_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS http_requests (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL NOT NULL,
    zone_id TEXT,
    method TEXT NOT NULL,
    path TEXT NOT NULL,
    status INTEGER NOT NULL
);
"""

# Columns added for contract billing and batch rescheduling.  SQLite ALTER
# TABLE keeps existing databases (e.g. the run/demo state) usable across
# service restarts.
MIGRATIONS = (
    ("grants", "booking_id", "ALTER TABLE grants ADD COLUMN booking_id TEXT"),
    ("sessions", "booking_id", "ALTER TABLE sessions ADD COLUMN booking_id TEXT"),
    ("sessions", "slot_minute", "ALTER TABLE sessions ADD COLUMN slot_minute INTEGER"),
    # Batch rescheduling: immutable original booking schedule and the permit
    # snapshots that implement continuous-retention license validity.
    ("slot_bookings", "original_segments",
     "ALTER TABLE slot_bookings ADD COLUMN original_segments TEXT NOT NULL DEFAULT '[]'"),
    ("grants", "issued_booking_segments",
     "ALTER TABLE grants ADD COLUMN issued_booking_segments TEXT"),
    ("grants", "valid_booking_segments",
     "ALTER TABLE grants ADD COLUMN valid_booking_segments TEXT"),
)


class Store:
    def __init__(self, state_dir: str | Path, admin_token: str, zone_tokens: dict[str, str]):
        self.dir = Path(state_dir)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.db_path = self.dir / "service.sqlite3"
        self.conn = sqlite3.connect(str(self.db_path), check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        # One shared connection is used by every HTTP worker thread, so every
        # mutating transaction takes this process-wide write lock.  Reads stay
        # lock-free (WAL allows them concurrently), while all writes — notices,
        # playback sessions and slot operations — are linearised into one legal
        # serial order.
        self.write_lock = threading.RLock()
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA foreign_keys=ON")
        self.conn.executescript(SCHEMA)
        self._apply_migrations()
        self.conn.commit()
        try:
            self.db_path.chmod(0o600)
        except OSError:
            pass

        self.admin_token_hash = hash_token(admin_token)
        self.set_meta("admin_token_hash", self.admin_token_hash)
        if self.get_meta("business_open") is None:
            self.set_meta("business_open", "1")

        for zone_id, token in zone_tokens.items():
            label = zone_id
            self.conn.execute(
                "INSERT INTO zones(id,label,token) VALUES(?,?,?) "
                "ON CONFLICT(id) DO UPDATE SET token=excluded.token",
                (zone_id, label, token),
            )
        self.conn.commit()

        # Future broadcast-slot allocation/delegation/booking subsystem.
        # Shares the host write lock and SQLite connection.
        self.slots = SlotStore(self.conn, self.event, lock=self.write_lock)
        # Advertising-contract billing on top of notices, permits, audits and
        # slot bookings.  Same lock and connection -> one serial acceptance
        # order across reports, exclusions and bill issuance.
        self.billing = BillingStore(self.conn, self.event, lock=self.write_lock)
        # Batch rescheduling of confirmed bookings, on top of the slot domain.
        # Same lock and connection -> reschedules linearise with playback
        # starts, bookings, delegations and entitlement changes.
        from reschedules import RescheduleStore
        self.reschedules = RescheduleStore(
            self.conn, self.event, self.slots, lock=self.write_lock)
        # Backfill rescheduling columns for databases created before the
        # feature; must run after every subsystem table exists.
        self._backfill_reschedule_columns()
        self.conn.commit()

    def _backfill_reschedule_columns(self) -> None:
        """Populate rescheduling columns added to pre-existing databases."""
        # Bookings created before the feature: their original schedule is the
        # schedule they currently hold.
        for row in self.conn.execute(
            "SELECT id, segments FROM slot_bookings WHERE original_segments IS NULL "
            "OR original_segments = '' OR original_segments = '[]'"
        ).fetchall():
            self.conn.execute(
                "UPDATE slot_bookings SET original_segments=segments WHERE id=?",
                (row["id"],),
            )
        # Booking-bound permits issued before the feature: at feature rollout
        # their valid range is exactly the booking schedule captured now, and
        # future reschedules shrink it from there.
        for row in self.conn.execute(
            "SELECT id, booking_id FROM grants WHERE booking_id IS NOT NULL"
        ).fetchall():
            booking = self.conn.execute(
                "SELECT segments FROM slot_bookings WHERE id=?", (row["booking_id"],)
            ).fetchone()
            if booking is None:
                continue
            self.conn.execute(
                "UPDATE grants SET issued_booking_segments=?, valid_booking_segments=? "
                "WHERE id=? AND issued_booking_segments IS NULL",
                (booking["segments"], booking["segments"], row["id"]),
            )

    def _apply_migrations(self) -> None:
        existing = {
            r["name"]: {col["name"] for col in self.conn.execute(f"PRAGMA table_info({r['name']})")}
            for r in self.conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'").fetchall()
        }
        for table, column, ddl in MIGRATIONS:
            if table in existing and column not in existing[table]:
                self.conn.execute(ddl)

    def close(self) -> None:
        try:
            self.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        except sqlite3.DatabaseError:
            pass
        self.conn.close()

    def set_meta(self, key: str, value: str) -> None:
        self.conn.execute(
            "INSERT INTO meta(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, str(value)),
        )
        self.conn.commit()

    def get_meta(self, key: str) -> str | None:
        row = self.conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return row["value"] if row else None

    @property
    def business_open(self) -> bool:
        return self.get_meta("business_open") == "1"

    def event(self, event_type: str, aggregate_id: str | None, payload: dict[str, Any]) -> int:
        cur = self.conn.execute(
            "INSERT INTO events(ts,type,aggregate_id,payload_json) VALUES(?,?,?,?)",
            (now(), event_type, aggregate_id, json.dumps(payload, ensure_ascii=False)),
        )
        self.conn.commit()
        return int(cur.lastrowid)

    def record_http(self, zone_id: str | None, method: str, path: str, status: int) -> None:
        self.conn.execute(
            "INSERT INTO http_requests(ts,zone_id,method,path,status) VALUES(?,?,?,?,?)",
            (now(), zone_id, method, path[:240], status),
        )
        self.conn.commit()

    def http_log(self, limit: int = 200) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT seq,ts,zone_id,method,path,status FROM http_requests ORDER BY seq DESC LIMIT ?",
            (limit,),
        ).fetchall()
        return [dict(r) for r in reversed(rows)]

    def verify_admin(self, token: str | None) -> bool:
        return bool(token) and secrets.compare_digest(hash_token(token), self.admin_token_hash)

    def authenticate_zone(self, token: str | None) -> sqlite3.Row | None:
        if not token:
            return None
        row = self.conn.execute("SELECT * FROM zones WHERE token=?", (token,)).fetchone()
        return row

    def zone_dict(self, row: sqlite3.Row) -> dict[str, Any]:
        return {"id": row["id"], "label": row["label"]}

    def require_zone(self, zone_id: str) -> sqlite3.Row:
        row = self.conn.execute("SELECT * FROM zones WHERE id=?", (zone_id,)).fetchone()
        if row is None:
            raise ApiError(404, "ZONE_NOT_FOUND", f"未知分区: {zone_id}")
        return row

    def notice_dict(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "id": row["id"],
            "title": row["title"],
            "text": row["text"],
            "text_sha256": sha256_hex(row["text"]),
            "target_zones": json.loads(row["target_zones"]),
            "status": row["status"],
            "created_at": row["created_at"],
            "revoked_at": row["revoked_at"],
            "closed_at": row["closed_at"],
            "revocation_id": row["revocation_id"],
        }

    def license_dict(self, row: sqlite3.Row) -> dict[str, Any]:
        notice = self.conn.execute("SELECT * FROM notices WHERE id=?", (row["notice_id"],)).fetchone()
        booking_id = row["booking_id"] if "booking_id" in row.keys() else None
        keys = row.keys()
        issued_segments = json.loads(row["issued_booking_segments"]) if (
            "issued_booking_segments" in keys and row["issued_booking_segments"]) else None
        valid_segments = json.loads(row["valid_booking_segments"]) if (
            "valid_booking_segments" in keys and row["valid_booking_segments"]) else None
        return {
            "type": "mall-trial-play-license/v1",
            "license_id": row["license_id"],
            "grant_id": row["id"],
            "notice_id": row["notice_id"],
            "zone_id": row["zone_id"],
            "epoch": row["epoch"],
            "license_token": row["license_token"],
            "issued_at": row["issued_at"],
            "expires_at": row["expires_at"],
            "play_seconds": row["play_seconds"],
            "text_sha256": notice["text"] and sha256_hex(notice["text"]) if notice else None,
            "notice_status": notice["status"] if notice else None,
            "status": row["status"],
            "revocation_id": row["revocation_id"],
            "revoked_at": row["revoked_at"],
            "booking_id": booking_id,
            "issued_booking_segments": issued_segments,
            "valid_booking_segments": valid_segments,
        }

    def loan_dict(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "type": "mall-advance-play-capacity/v1",
            "capacity_loan_id": row["id"],
            "zone_id": row["zone_id"],
            "capacity_token": row["token"],
            "borrow_seconds": row["seconds"],
            "ttl_seconds": row["ttl_seconds"],
            "note": row["note"],
            "status": row["status"],
            "issued_at": row["issued_at"],
            "expires_at": row["expires_at"],
            "consumed_at": row["consumed_at"],
            "session_id": row["session_id"],
        }

    def session_dict(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "session_id": row["id"],
            "grant_id": row["grant_id"],
            "notice_id": row["notice_id"],
            "zone_id": row["zone_id"],
            "license_id": row["license_id"],
            "status": row["status"],
            "clip_seconds": row["clip_seconds"],
            "authorized_seconds": row["authorized_seconds"],
            "started_at": row["started_at"],
            "deadline_at": row["deadline_at"],
            "local_started_at": row["local_started_at"],
            "local_finished_at": row["local_finished_at"],
            "finished_at": row["finished_at"],
            "outcome": row["outcome"],
            "fact_id": row["fact_id"],
            "fact_sha256": row["fact_sha256"],
            "audit_no": row["audit_no"],
            "capacity_loan_id": row["capacity_loan_id"],
            "booking_id": row["booking_id"] if "booking_id" in row.keys() else None,
            "slot_minute": row["slot_minute"] if "slot_minute" in row.keys() else None,
        }

    def audit_dict(self, row: sqlite3.Row) -> dict[str, Any]:
        return json.loads(row["payload_json"])

    def create_notice(self, body: dict[str, Any]) -> dict[str, Any]:
        text = (body.get("text") or "").strip()
        title = (body.get("title") or "门店短通知").strip()
        zones = body.get("zones") or []
        if not text:
            raise ApiError(400, "INVALID_NOTICE", "通知文本不能为空")
        if not isinstance(zones, list) or not zones:
            raise ApiError(400, "INVALID_ZONES", "至少需要一个目标分区")
        if not self.business_open:
            raise ApiError(409, "BUSINESS_CLOSED", "门店已关闭，不能创建新的营业广播通知")
        valid = {r["id"] for r in self.conn.execute("SELECT id FROM zones").fetchall()}
        unknown = [z for z in zones if z not in valid]
        if unknown:
            raise ApiError(400, "UNKNOWN_ZONE", f"未知分区: {unknown}")
        if len(set(zones)) != len(zones):
            raise ApiError(400, "DUPLICATE_ZONE", "目标分区重复")
        nid = new_id("N")
        ts = now()
        self.conn.execute(
            "INSERT INTO notices(id,title,text,target_zones,status,created_at) VALUES(?,?,?,?,?,?)",
            (nid, title, text, json.dumps(zones, ensure_ascii=False), "active", ts),
        )
        self.conn.commit()
        notice = self.notice_dict(self.conn.execute("SELECT * FROM notices WHERE id=?", (nid,)).fetchone())
        self.event("NOTICE_CREATED", nid, {"title": title, "zones": zones, "text_sha256": notice["text_sha256"]})
        return notice

    def issue_permits(self, notice_id: str, body: dict[str, Any]) -> list[dict[str, Any]]:
        notice_row = self.conn.execute("SELECT * FROM notices WHERE id=?", (notice_id,)).fetchone()
        if notice_row is None:
            raise ApiError(404, "NOTICE_NOT_FOUND", f"通知不存在: {notice_id}")
        notice = self.notice_dict(notice_row)
        if notice["status"] == "revoked":
            raise ApiError(409, "NOTICE_REVOKED", "通知已撤销，不能再签发试播许可")
        if not self.business_open:
            raise ApiError(409, "BUSINESS_CLOSED", "营业已关闭，不能签发新许可")

        requested = body.get("zones") or notice["target_zones"]
        targets = notice["target_zones"]
        bad = [z for z in requested if z not in targets]
        if bad:
            raise ApiError(400, "ZONE_NOT_TARGET", f"分区不在通知目标内: {bad}")
        ttl = float(body.get("license_ttl_seconds", 3600))
        play_seconds = float(body.get("play_seconds", 1.0))
        if ttl < 0 or play_seconds <= 0 or play_seconds > 300:
            raise ApiError(400, "INVALID_DURATION", "时长参数非法")

        # Optional booking binding: billing a contracted booking is only
        # possible through a permit bound to it at issuance.  Unbound permits
        # keep the original trial-playback behaviour unchanged.
        booking_id = body.get("booking_id")
        booking_segments: list[dict[str, Any]] = []
        if booking_id is not None:
            booking = self.conn.execute(
                "SELECT * FROM slot_bookings WHERE id=?", (booking_id,)).fetchone()
            if booking is None:
                raise ApiError(404, "BOOKING_NOT_FOUND", f"订位不存在: {booking_id}")
            if booking["status"] != "confirmed":
                raise ApiError(409, "BOOKING_NOT_CONFIRMED",
                               "只有已正式确认的订位可以绑定播放许可",
                               {"booking_id": booking_id, "status": booking["status"]})
            contract_b = self.conn.execute(
                "SELECT c.notice_id, c.id FROM ad_contract_bookings cb "
                "JOIN ad_contracts c ON c.id=cb.contract_id WHERE cb.booking_id=?",
                (booking_id,),
            ).fetchone()
            if contract_b is None:
                raise ApiError(409, "BOOKING_NOT_CONTRACTED",
                               "订位尚未登记进任何投放合同，不能绑定计费许可",
                               {"booking_id": booking_id})
            if contract_b["notice_id"] != notice_id:
                raise ApiError(409, "BOOKING_CONTRACT_NOTICE_MISMATCH",
                               "订位所属合同不是为该通知登记的",
                               {"booking_id": booking_id, "notice_id": notice_id,
                                "contract_notice_id": contract_b["notice_id"]})
            booking_segments = json.loads(booking["segments"])
            covered_zones = {s["zone_id"] for s in booking_segments}
            uncovered = [z for z in requested if z not in covered_zones]
            if uncovered:
                raise ApiError(400, "BOOKING_ZONE_NOT_COVERED",
                               "订位不覆盖许可的目标分区，整单拒绝",
                               {"booking_id": booking_id, "uncovered_zones": uncovered})

        permits: list[dict[str, Any]] = []
        ts = now()
        # The permit snapshots the booking schedule at issuance; the valid
        # snapshot is later intersected with every accepted reschedule.
        booking_snapshot_json = (
            json.dumps(booking_segments, ensure_ascii=False) if booking_id is not None else None
        )
        for zone_id in requested:
            self.require_zone(zone_id)
            grant_id = new_id("G")
            license_id = new_id("LIC")
            token = secrets.token_urlsafe(24)
            expires_at = ts + ttl if ttl > 0 else None
            self.conn.execute(
                "INSERT INTO grants(id,notice_id,zone_id,license_id,license_token,epoch,status,"
                "play_seconds,issued_at,expires_at,booking_id,issued_booking_segments,"
                "valid_booking_segments) "
                "VALUES(?,?,?,?,?,1,'issued',?,?,?,?,?,?)",
                (grant_id, notice_id, zone_id, license_id, token, play_seconds,
                 ts, expires_at, booking_id, booking_snapshot_json, booking_snapshot_json),
            )
            row = self.conn.execute("SELECT * FROM grants WHERE id=?", (grant_id,)).fetchone()
            license = self.license_dict(row)
            permits.append({"grant_id": grant_id, "zone_id": zone_id, "license": license})
        self.conn.commit()
        self.event("TRIAL_PERMITS_ISSUED", notice_id, {"permits": [p["grant_id"] for p in permits]})
        return permits

    def create_capacity_loan(self, body: dict[str, Any]) -> dict[str, Any]:
        zone_id = body.get("zone_id")
        self.require_zone(zone_id)
        seconds = float(body.get("seconds", 2.0))
        ttl = float(body.get("ttl_seconds", 30.0))
        if seconds <= 0 or seconds > 3600 or ttl <= 0 or ttl > 86400:
            raise ApiError(400, "INVALID_CAPACITY", "借用时长或有效期限非法")
        loan_id = new_id("CAP")
        token = "cap_" + secrets.token_urlsafe(20)
        ts = now()
        self.conn.execute(
            "INSERT INTO capacity_loans(id,zone_id,token,seconds,ttl_seconds,status,note,"
            "issued_at,expires_at) VALUES(?,?,?,?,?,'available',?,?,?)",
            (loan_id, zone_id, token, seconds, ttl, body.get("note", ""), ts, ts + ttl),
        )
        self.conn.commit()
        row = self.conn.execute("SELECT * FROM capacity_loans WHERE id=?", (loan_id,)).fetchone()
        loan = self.loan_dict(row)
        self.event("ADVANCE_CAPACITY_LOANED", zone_id, {"loan_id": loan_id, "seconds": seconds, "ttl": ttl})
        return loan

    def create_preload_bundle(self, notice_id: str, body: dict[str, Any]) -> dict[str, Any]:
        notice_row = self.conn.execute("SELECT * FROM notices WHERE id=?", (notice_id,)).fetchone()
        if notice_row is None:
            raise ApiError(404, "NOTICE_NOT_FOUND", f"通知不存在: {notice_id}")
        notice = self.notice_dict(notice_row)
        zone_id = body.get("zone_id")
        self.require_zone(zone_id)
        if zone_id not in notice["target_zones"]:
            raise ApiError(400, "ZONE_NOT_TARGET", "预载分区不是该通知目标")

        bundle: dict[str, Any] = {
            "type": "mall-offline-preload/v1",
            "bundle_id": new_id("BUNDLE"),
            "created_at": now(),
            "zone_id": zone_id,
            "notice": notice,
            "delivery": "offline-private-inbox",
        }
        if body.get("include_license"):
            grant_id = body.get("grant_id")
            if grant_id:
                grow = self.conn.execute("SELECT * FROM grants WHERE id=? AND zone_id=? AND notice_id=?",
                                         (grant_id, zone_id, notice_id)).fetchone()
            else:
                grow = self.conn.execute(
                    "SELECT * FROM grants WHERE notice_id=? AND zone_id=? ORDER BY issued_at DESC LIMIT 1",
                    (notice_id, zone_id),
                ).fetchone()
            if grow is None:
                raise ApiError(409, "LICENSE_NOT_AVAILABLE", "该分区尚无试播许可可放入预载包")
            bundle["license"] = self.license_dict(grow)
        if body.get("capacity_loan_id"):
            lrow = self.conn.execute("SELECT * FROM capacity_loans WHERE id=? AND zone_id=?",
                                     (body["capacity_loan_id"], zone_id)).fetchone()
            if lrow is None:
                raise ApiError(404, "CAPACITY_NOT_FOUND", "借用能力不存在或不属于该分区")
            bundle["capacity_loan"] = self.loan_dict(lrow)

        self.conn.execute(
            "INSERT INTO preloads(id,notice_id,zone_id,bundle_json,created_at) VALUES(?,?,?,?,?)",
            (bundle["bundle_id"], notice_id, zone_id, json.dumps(bundle, ensure_ascii=False), bundle["created_at"]),
        )
        self.conn.commit()
        self.event("NOTICE_PRELOADED", notice_id, {"bundle_id": bundle["bundle_id"], "zone_id": zone_id})
        return bundle

    def revoke_notice(self, notice_id: str, reason: str = "center revocation") -> dict[str, Any]:
        notice_row = self.conn.execute("SELECT * FROM notices WHERE id=?", (notice_id,)).fetchone()
        if notice_row is None:
            raise ApiError(404, "NOTICE_NOT_FOUND", f"通知不存在: {notice_id}")
        notice = self.notice_dict(notice_row)

        if notice["status"] == "revoked" and notice["revocation_id"]:
            rev = self.conn.execute("SELECT * FROM revocations WHERE id=?", (notice["revocation_id"],)).fetchone()
            return {
                "ok": True,
                "idempotent": True,
                "revocation": json.loads(rev["payload_json"]) if rev else {"id": notice["revocation_id"]},
                "notice": notice,
                "revoked_grants": [],
                "protected_sessions": [],
            }

        rev_id = new_id("R")
        ts = now()
        revoked_grants: list[dict[str, Any]] = []
        protected: list[dict[str, Any]] = []
        grants = self.conn.execute("SELECT * FROM grants WHERE notice_id=?", (notice_id,)).fetchall()
        for g in grants:
            if g["status"] == "issued":
                self.conn.execute(
                    "UPDATE grants SET status='revoked',revoked_at=?,revocation_id=?,revocation_note=? WHERE id=?",
                    (ts, rev_id, reason, g["id"]),
                )
                revoked_grants.append({"grant_id": g["id"], "zone_id": g["zone_id"], "mode": "block_before_start"})
            else:
                # A start has already happened.  Revocation marks the permit but
                # must not rewrite or delete the playback session/audit path.
                self.conn.execute(
                    "UPDATE grants SET revoked_at=?,revocation_id=?,revocation_note=? WHERE id=?",
                    (ts, rev_id, reason, g["id"]),
                )
                sess = self.conn.execute("SELECT id,status,audit_no FROM sessions WHERE grant_id=?",
                                         (g["id"],)).fetchone()
                protected.append({
                    "grant_id": g["id"],
                    "zone_id": g["zone_id"],
                    "grant_status_at_revocation": g["status"],
                    "session_id": sess["id"] if sess else None,
                    "session_status": sess["status"] if sess else None,
                    "audit_no": sess["audit_no"] if sess else None,
                    "protection": "started_playback_audit_immutable",
                })

        revocation_payload = {
            "id": rev_id,
            "notice_id": notice_id,
            "scope": "notice:all-target-zones",
            "status": "committed",
            "reason": reason,
            "created_at": ts,
            "committed_at": ts,
            "linearization_point": ts,
        }
        self.conn.execute(
            "INSERT INTO revocations(id,notice_id,scope,status,reason,created_at,committed_at,payload_json) "
            "VALUES(?,?,?,'committed',?,?,?,?)",
            (rev_id, notice_id, "notice:all-target-zones", reason, ts, ts,
             json.dumps(revocation_payload, ensure_ascii=False)),
        )
        self.conn.execute(
            "UPDATE notices SET status='revoked',revoked_at=?,revocation_id=? WHERE id=?",
            (ts, rev_id, notice_id),
        )
        self.conn.commit()
        self.event("NOTICE_REVOCATION_COMMITTED", notice_id,
                   {"revocation_id": rev_id, "blocked": len(revoked_grants), "protected": len(protected)})
        return {
            "ok": True,
            "idempotent": False,
            "revocation": revocation_payload,
            "notice": self.notice_dict(self.conn.execute("SELECT * FROM notices WHERE id=?", (notice_id,)).fetchone()),
            "revoked_grants": revoked_grants,
            "protected_sessions": protected,
        }

    def close_business(self, reason: str) -> dict[str, Any]:
        ts = now()
        rev_id = new_id("R-CLOSE")
        revoked: list[dict[str, Any]] = []
        protected: list[dict[str, Any]] = []
        for g in self.conn.execute("SELECT * FROM grants").fetchall():
            if g["status"] == "issued":
                self.conn.execute(
                    "UPDATE grants SET status='revoked',revoked_at=?,revocation_id=?,revocation_note=? WHERE id=?",
                    (ts, rev_id, f"business close: {reason}", g["id"]),
                )
                revoked.append({"grant_id": g["id"], "zone_id": g["zone_id"], "notice_id": g["notice_id"],
                                "mode": "block_before_start"})
            elif g["status"] == "started" and not g["revocation_id"]:
                # Closing can mark an in-flight permit, but the started session
                # and its eventual final audit remain protected.
                self.conn.execute(
                    "UPDATE grants SET revoked_at=?,revocation_id=?,revocation_note=? WHERE id=?",
                    (ts, rev_id, f"business close during playback: {reason}", g["id"]),
                )
                sess = self.conn.execute("SELECT id,status,audit_no FROM sessions WHERE grant_id=?",
                                         (g["id"],)).fetchone()
                protected.append({"grant_id": g["id"], "zone_id": g["zone_id"],
                                  "session_id": sess["id"] if sess else None,
                                  "session_status": sess["status"] if sess else None,
                                  "protection": "started_playback_audit_immutable"})
        self.conn.execute("UPDATE notices SET status='closed',closed_at=? WHERE status='active'", (ts,))
        payload = {"id": rev_id, "scope": "business-close:all-zones", "status": "committed",
                   "reason": reason, "committed_at": ts, "revoked_grants": len(revoked),
                   "protected_sessions": len(protected)}
        self.conn.execute(
            "INSERT INTO revocations(id,notice_id,scope,status,reason,created_at,committed_at,payload_json) "
            "VALUES(?,NULL,'business-close:all-zones','committed',?,?,?,?)",
            (rev_id, reason, ts, ts, json.dumps(payload, ensure_ascii=False)),
        )
        self.set_meta("business_open", "0")
        self.event("BUSINESS_CLOSED", "mall", payload)
        return {"ok": True, "business_open": False, "revocation": payload,
                "revoked_grants": revoked, "protected_sessions": protected}

    def open_business(self) -> dict[str, Any]:
        self.set_meta("business_open", "1")
        self.event("BUSINESS_OPENED", "mall", {"at": now()})
        return {"ok": True, "business_open": True}

    def receiver_licenses(self, zone: sqlite3.Row) -> list[dict[str, Any]]:
        rows = self.conn.execute("SELECT * FROM grants WHERE zone_id=? ORDER BY issued_at", (zone["id"],)).fetchall()
        return [self.license_dict(r) for r in rows]

    def receiver_bundles(self, zone: sqlite3.Row) -> list[dict[str, Any]]:
        rows = self.conn.execute("SELECT bundle_json FROM preloads WHERE zone_id=? ORDER BY created_at",
                                 (zone["id"],)).fetchall()
        return [json.loads(r["bundle_json"]) for r in rows]

    def start_playback(self, zone: sqlite3.Row, body: dict[str, Any]) -> dict[str, Any]:
        token = body.get("license_token") or ""
        if not token:
            raise ApiError(400, "MISSING_LICENSE_TOKEN", "缺少试播许可令牌")
        g = self.conn.execute("SELECT * FROM grants WHERE license_token=?", (token,)).fetchone()
        if g is None:
            raise ApiError(404, "LICENSE_UNKNOWN", "服务端没有该许可令牌（可能是伪造或旧包）")
        if g["zone_id"] != zone["id"]:
            raise ApiError(403, "LICENSE_ZONE_MISMATCH", "许可不属于当前接收器分区")

        notice = self.conn.execute("SELECT * FROM notices WHERE id=?", (g["notice_id"],)).fetchone()
        if g["status"] == "revoked" or notice["status"] == "revoked" or g["revocation_id"]:
            raise ApiError(409, "STALE_LICENSE", "许可已被中心撤销，不能开始播放",
                            {"reason": "revoked", "revocation_id": g["revocation_id"]})
        if not self.business_open:
            raise ApiError(409, "BUSINESS_CLOSED", "门店已停止营业，不能开始新播放")
        if g["status"] != "issued":
            raise ApiError(409, "STALE_LICENSE", "该许可已经使用或已进入终态，不能重复开始",
                            {"reason": f"grant_status_{g['status']}"})
        if g["expires_at"] and now() > float(g["expires_at"]):
            raise ApiError(409, "LICENSE_EXPIRED", "试播许可已超过有效期")

        # Contract-bound permits may only start inside the zone/minutes the
        # permit is still valid for, judged on the server-side acceptance Unix
        # minute with half-open [start, end) intervals.  The permit's valid
        # snapshot starts as the booking schedule at issuance and is intersected
        # with every later reschedule: minutes moved away (even if scheduled
        # back later) require a newly issued permit.
        booking_id = g["booking_id"] if "booking_id" in g.keys() else None
        slot_minute: int | None = None
        if booking_id:
            booking = self.conn.execute(
                "SELECT * FROM slot_bookings WHERE id=?", (booking_id,)).fetchone()
            if booking is None or booking["status"] != "confirmed":
                raise ApiError(409, "BOOKING_NOT_AVAILABLE",
                               "绑定的订位不存在或已不再是确认状态",
                               {"booking_id": booking_id})
            slot_minute = int(now() // 60)
            if "valid_booking_segments" in g.keys() and g["valid_booking_segments"]:
                permit_segments = json.loads(g["valid_booking_segments"])
            else:
                # Permits issued before the reschedule feature.
                permit_segments = json.loads(booking["segments"])
            covered = iv.contains(
                iv.filter_zone(permit_segments, zone["id"]),
                [{"zone_id": zone["id"], "start": slot_minute, "end": slot_minute + 1}],
            )
            if not covered:
                raise ApiError(409, "OUTSIDE_BOOKED_SLOT",
                               "服务端受理开播的 Unix 分钟不在该许可仍有效的分区/半开区间内"
                               "（档期可能已被换档，移走后再排回须重新签发许可）",
                               {"booking_id": booking_id, "zone_id": zone["id"],
                                "server_minute": slot_minute})

        loan_row = None
        loan_id = None
        if body.get("capacity_token"):
            loan_row = self.conn.execute("SELECT * FROM capacity_loans WHERE token=?",
                                         (body["capacity_token"],)).fetchone()
            if loan_row is None:
                raise ApiError(404, "CAPACITY_UNKNOWN", "借用播放能力令牌不存在")
            if loan_row["zone_id"] != zone["id"]:
                raise ApiError(403, "CAPACITY_ZONE_MISMATCH", "借用能力不属于当前分区")
            if loan_row["status"] != "available":
                raise ApiError(409, "CAPACITY_NOT_AVAILABLE", "借用能力已使用或终止")
            if now() > float(loan_row["expires_at"]):
                raise ApiError(409, "CAPACITY_EXPIRED", "提前借用的有限时长能力已过期")
            loan_id = loan_row["id"]

        ts = now()
        sid = new_id("S")
        clip_seconds = float(g["play_seconds"])
        authorized_seconds = float(loan_row["seconds"]) if loan_row else max(clip_seconds + 2.0, 5.0)
        deadline = ts + authorized_seconds
        self.conn.execute(
            "INSERT INTO sessions(id,grant_id,notice_id,zone_id,license_id,status,clip_seconds,"
            "authorized_seconds,started_at,deadline_at,capacity_loan_id,booking_id,slot_minute) "
            "VALUES(?,?,?,?,?,'started',?,?,?,?,?,?,?)",
            (sid, g["id"], g["notice_id"], zone["id"], g["license_id"], clip_seconds,
             authorized_seconds, ts, deadline, loan_id, booking_id, slot_minute),
        )
        self.conn.execute("UPDATE grants SET status='started',started_session_id=? WHERE id=?", (sid, g["id"]))
        if loan_row is not None:
            self.conn.execute(
                "UPDATE capacity_loans SET status='consumed',consumed_at=?,session_id=? WHERE id=?",
                (ts, sid, loan_row["id"]),
            )
        self.conn.commit()
        srow = self.conn.execute("SELECT * FROM sessions WHERE id=?", (sid,)).fetchone()
        result = self.session_dict(srow)
        result["server_time"] = ts
        result["booking_id"] = booking_id
        result["slot_minute"] = slot_minute
        self.event("PLAYBACK_STARTED", sid, {"notice_id": g["notice_id"], "zone_id": zone["id"],
                                             "license_id": g["license_id"],
                                             "capacity_loan_id": loan_id,
                                             "booking_id": booking_id,
                                             "slot_minute": slot_minute})
        return result

    def report_playback(self, zone: sqlite3.Row, sid: str, body: dict[str, Any]) -> dict[str, Any]:
        s = self.conn.execute("SELECT * FROM sessions WHERE id=?", (sid,)).fetchone()
        if s is None:
            raise ApiError(404, "SESSION_NOT_FOUND", f"播放会话不存在: {sid}")
        if s["zone_id"] != zone["id"]:
            raise ApiError(403, "SESSION_ZONE_MISMATCH", "会话不属于当前接收器")
        if s["audit_no"]:
            a = self.conn.execute("SELECT * FROM audits WHERE audit_no=?", (s["audit_no"],)).fetchone()
            return {"ok": True, "idempotent": True, "audit": self.audit_dict(a)}

        outcome = body.get("outcome")
        if outcome not in ("completed", "interrupted"):
            raise ApiError(400, "INVALID_OUTCOME", "现场结果必须是 completed 或 interrupted")
        fact = body.get("fact") or {}
        fact_id = body.get("fact_id") or fact.get("fact_id")
        fact_hash = body.get("fact_sha256") or fact.get("fact_sha256")
        if not fact_id or not fact_hash:
            raise ApiError(400, "MISSING_FIELD_FACT", "最终现场消息必须携带本地事实编号和哈希")
        recomputed = hash_object({k: v for k, v in fact.items() if k != "fact_sha256"})
        if recomputed != fact_hash:
            raise ApiError(409, "FACT_HASH_MISMATCH", "本地播放事实哈希校验失败")

        notice = self.conn.execute("SELECT * FROM notices WHERE id=?", (s["notice_id"],)).fetchone()
        text_hash = sha256_hex(notice["text"]) if notice else ""
        if fact.get("text_sha256") and fact["text_sha256"] != text_hash:
            raise ApiError(409, "TEXT_HASH_MISMATCH", "现场事实中的通知文本哈希不一致")

        grant = self.conn.execute("SELECT * FROM grants WHERE id=?", (s["grant_id"],)).fetchone()
        rev_after_start = 0
        if grant and grant["revocation_id"]:
            rev = self.conn.execute("SELECT committed_at FROM revocations WHERE id=?",
                                    (grant["revocation_id"],)).fetchone()
            if rev and float(rev["committed_at"]) >= float(s["started_at"]):
                rev_after_start = 1

        audit_no = audit_id()
        ts = now()
        audit_payload = {
            "audit_no": audit_no,
            "session_id": sid,
            "grant_id": s["grant_id"],
            "notice_id": s["notice_id"],
            "zone_id": s["zone_id"],
            "outcome": outcome,
            "stable": True,
            "text_sha256": text_hash,
            "fact_id": fact_id,
            "fact_sha256": fact_hash,
            "local_started_at": body.get("local_started_at") or fact.get("local_started_at"),
            "local_finished_at": body.get("local_finished_at") or fact.get("local_finished_at"),
            "revocation_after_start": bool(rev_after_start),
            "revocation_id": grant["revocation_id"] if grant else None,
            "received_at": ts,
        }
        self.conn.execute(
            "INSERT INTO audits(audit_no,session_id,notice_id,zone_id,outcome,text_sha256,"
            "fact_sha256,revocation_after_start,created_at,payload_json) VALUES(?,?,?,?,?,?,?,?,?,?)",
            (audit_no, sid, s["notice_id"], s["zone_id"], outcome, text_hash, fact_hash,
             rev_after_start, ts, json.dumps(audit_payload, ensure_ascii=False)),
        )
        self.conn.execute(
            "UPDATE sessions SET status=?,outcome=?,finished_at=?,fact_id=?,fact_sha256=?,"
            "fact_json=?,report_json=?,audit_no=? WHERE id=?",
            (outcome, outcome, ts, fact_id, fact_hash,
             json.dumps(fact, ensure_ascii=False),
             json.dumps(body, ensure_ascii=False), audit_no, sid),
        )
        # Playback has reached a final field state.  Preserve revocation marker
        # columns while moving the grant lifecycle to its terminal outcome.
        self.conn.execute("UPDATE grants SET status=? WHERE id=?", (outcome, s["grant_id"]))
        self.conn.commit()
        self.event("AUDIT_NUMBER_ISSUED", audit_no, {"session_id": sid, "outcome": outcome,
                                                     "revocation_after_start": bool(rev_after_start)})
        return {"ok": True, "idempotent": False, "audit": audit_payload}

    def overview(self) -> dict[str, Any]:
        notices = [self.notice_dict(r) for r in self.conn.execute("SELECT * FROM notices ORDER BY created_at")]
        grants = [self.license_dict(r) for r in self.conn.execute("SELECT * FROM grants ORDER BY issued_at")]
        sessions = [self.session_dict(r) for r in self.conn.execute("SELECT * FROM sessions ORDER BY started_at")]
        audits = [self.audit_dict(r) for r in self.conn.execute(
            "SELECT payload_json FROM audits ORDER BY created_at")]
        loans = [self.loan_dict(r) for r in self.conn.execute("SELECT * FROM capacity_loans ORDER BY issued_at")]
        revocations = [json.loads(r["payload_json"]) for r in
                       self.conn.execute("SELECT payload_json FROM revocations ORDER BY created_at")]
        slot_view = self.slots.list_grants()
        return {
            "ok": True,
            "business_open": self.business_open,
            "zones": [dict(r) for r in self.conn.execute("SELECT id,label FROM zones ORDER BY id")],
            "notices": notices,
            "grants": grants,
            "capacity_loans": loans,
            "sessions": sessions,
            "audits": audits,
            "revocations": revocations,
            "slot_grants": slot_view["grants"],
            "slot_reclaims": slot_view["reclaims"],
            "slot_bookings": self.slots.list_bookings()["bookings"],
            "slot_reschedules": self.reschedules.list_reschedules()["reschedules"],
            "ad_contracts": self.billing.list_contracts()["contracts"],
            "audit_exclusions": self.billing.list_exclusions()["exclusions"],
            "bills": self.billing.list_bills()["bills"],
        }


# Every method that mutates SQLite runs under the process-wide write lock so
# concurrent HTTP workers can never interleave statements on the shared
# connection.  RLock keeps nested calls (e.g. a command that also emits an
# event) safe.  Read-only methods are intentionally left untouched.
_MUTATING_STORE_METHODS = (
    "set_meta",
    "event",
    "record_http",
    "create_notice",
    "issue_permits",
    "create_capacity_loan",
    "create_preload_bundle",
    "revoke_notice",
    "close_business",
    "open_business",
    "start_playback",
    "report_playback",
)


def _serialise_writes() -> None:
    for name in _MUTATING_STORE_METHODS:
        original = getattr(Store, name)

        def make_wrapper(fn: Any):
            def wrapper(self: "Store", *args: Any, **kwargs: Any) -> Any:
                with self.write_lock:
                    return fn(self, *args, **kwargs)
            wrapper.__name__ = getattr(fn, "__name__", "wrapped")
            return wrapper

        setattr(Store, name, make_wrapper(original))


_serialise_writes()


class Handler(BaseHTTPRequestHandler):
    server_version = "MallBroadcast/1.0"
    protocol_version = "HTTP/1.1"

    store: Store
    auth_zone: sqlite3.Row | None = None
    response_status = 200

    def log_message(self, fmt: str, *args: Any) -> None:
        # Keep stderr concise; structured request records are in SQLite.
        print(f"[service-http] {self.address_string()} {fmt % args}", flush=True)

    def _send_json(self, status: int, payload: dict[str, Any]) -> None:
        self.response_status = status
        data = json.dumps(payload, ensure_ascii=False, allow_nan=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(data)

    def _bearer(self) -> str | None:
        header = self.headers.get("Authorization", "")
        if header.startswith("Bearer "):
            return header[7:].strip()
        return None

    def _read_body(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0") or "0")
        if length <= 0:
            return {}
        raw = self.rfile.read(length)
        try:
            value = json.loads(raw.decode("utf-8"))
        except json.JSONDecodeError as exc:
            raise ApiError(400, "INVALID_JSON", f"请求体不是合法 JSON: {exc}")
        if not isinstance(value, dict):
            raise ApiError(400, "INVALID_BODY", "请求体必须是 JSON 对象")
        return value

    def _handle(self, method: str) -> None:
        parsed = urlparse(self.path)
        path = parsed.path
        body = self._read_body() if method == "POST" else {}
        store = self.store

        if path == "/health" and method == "GET":
            self._send_json(200, {"ok": True, "service": "mall-broadcast", "business_open": store.business_open,
                                  "time": now()})
            return

        if path.startswith("/admin/"):
            if not store.verify_admin(self._bearer()):
                raise ApiError(401, "ADMIN_UNAUTHORIZED", "管理令牌无效")
            parts = path.strip("/").split("/")
            if path == "/admin/overview" and method == "GET":
                self._send_json(200, store.overview())
            elif path == "/admin/request-log" and method == "GET":
                self._send_json(200, {"ok": True, "requests": store.http_log()})
            elif path == "/admin/notices" and method == "POST":
                self._send_json(201, {"ok": True, "notice": store.create_notice(body)})
            elif len(parts) == 4 and parts[:2] == ["admin", "notices"] and parts[3] == "permits" and method == "POST":
                self._send_json(201, {"ok": True, "permits": store.issue_permits(parts[2], body)})
            elif len(parts) == 4 and parts[:2] == ["admin", "notices"] and parts[3] == "preload" and method == "POST":
                self._send_json(201, {"ok": True, "bundle": store.create_preload_bundle(parts[2], body)})
            elif len(parts) == 4 and parts[:2] == ["admin", "notices"] and parts[3] == "revoke" and method == "POST":
                self._send_json(200, store.revoke_notice(parts[2], body.get("reason", "center revocation")))
            elif path == "/admin/capacity-loans" and method == "POST":
                self._send_json(201, {"ok": True, "loan": store.create_capacity_loan(body)})
            elif path == "/admin/business/close" and method == "POST":
                self._send_json(200, store.close_business(body.get("reason", "营业关闭")))
            elif path == "/admin/business/open" and method == "POST":
                self._send_json(200, store.open_business())

            # ---- Future broadcast-slot allocation / booking -------------
            elif path == "/admin/slots/initial" and method == "POST":
                self._send_json(201, store.slots.register_initial(body))
            elif path == "/admin/slots/delegate" and method == "POST":
                self._send_json(201, store.slots.delegate(body))
            elif path == "/admin/slots/bookings" and method == "POST":
                self._send_json(201, store.slots.book(body))
            elif len(parts) == 5 and parts[:3] == ["admin", "slots", "bookings"] and parts[4] == "withdraw" and method == "POST":
                self._send_json(200, store.slots.withdraw(parts[3], body))
            elif len(parts) == 5 and parts[:3] == ["admin", "slots", "bookings"] and parts[4] == "confirm" and method == "POST":
                self._send_json(200, store.slots.confirm(parts[3], body))
            elif path == "/admin/slots/reclaim" and method == "POST":
                self._send_json(200, store.slots.reclaim(body))
            elif path == "/admin/slots/grants" and method == "GET":
                self._send_json(200, store.slots.list_grants())
            elif path == "/admin/slots/bookings" and method == "GET":
                q = parse_qs(parsed.query)
                self._send_json(200, store.slots.list_bookings((q.get("status") or [None])[0]))
            elif len(parts) == 4 and parts[:3] == ["admin", "slots", "bookings"] and method == "GET":
                self._send_json(200, store.slots.get_booking(parts[3]))
            elif path == "/admin/slots/holders" and method == "GET":
                q = parse_qs(parsed.query)
                holder = (q.get("holder") or [""])[0]
                if not holder:
                    raise ApiError(400, "MISSING_HOLDER", "查询需要 holder 参数")
                self._send_json(200, store.slots.holder_overview(holder))
            elif path == "/admin/slots/inventory" and method == "GET":
                q = parse_qs(parsed.query)
                try:
                    zone_id = (q.get("zone_id") or [""])[0]
                    start = int((q.get("start") or [""])[0])
                    end = int((q.get("end") or [""])[0])
                except ValueError as exc:
                    raise ApiError(400, "INVALID_WINDOW", "需要整数 start/end 分钟坐标") from exc
                self._send_json(200, store.slots.inventory(zone_id, start, end))

            # ---- Batch rescheduling of confirmed bookings -------------------
            elif path == "/admin/slots/reschedules" and method == "POST":
                self._send_json(201, store.reschedules.reschedule_batch(body))
            elif path == "/admin/slots/reschedules" and method == "GET":
                self._send_json(200, store.reschedules.list_reschedules())
            elif (len(parts) == 4 and parts[:3] == ["admin", "slots", "reschedules"]
                  and method == "GET"):
                self._send_json(200, store.reschedules.get_reschedule(parts[3]))
            elif (len(parts) == 5 and parts[:3] == ["admin", "slots", "bookings"]
                  and parts[4] == "reschedules" and method == "GET"):
                result = store.slots.get_booking(parts[3])
                result["reschedules"] = store.reschedules.history_for_booking(parts[3])
                self._send_json(200, result)

            # ---- Advertising-contract billing ------------------------------
            elif path == "/admin/contracts" and method == "POST":
                self._send_json(201, store.billing.register_contract(body))
            elif path == "/admin/contracts" and method == "GET":
                self._send_json(200, store.billing.list_contracts())
            elif len(parts) == 3 and parts[:2] == ["admin", "contracts"] and method == "GET":
                self._send_json(200, store.billing.get_contract(parts[2]))
            elif (len(parts) == 4
                  and parts[:2] == ["admin", "audits"] and parts[3] == "exclude" and method == "POST"):
                self._send_json(200, store.billing.exclude_audit(parts[2], body))
            elif len(parts) == 3 and parts[:2] == ["admin", "audits"] and method == "GET":
                self._send_json(200, store.billing.get_audit_evidence(parts[2]))
            elif path == "/admin/audit-exclusions" and method == "GET":
                self._send_json(200, store.billing.list_exclusions())
            elif path == "/admin/settlement/workspace" and method == "GET":
                self._send_json(200, store.billing.workspace())
            elif path == "/admin/settlement/bills" and method == "POST":
                result = store.billing.issue_bill(body)
                self._send_json(201 if result.get("created") else 200, result)
            elif path == "/admin/settlement/bills" and method == "GET":
                self._send_json(200, store.billing.list_bills())
            elif (len(parts) == 4
                  and parts[:3] == ["admin", "settlement", "bills"] and method == "GET"):
                self._send_json(200, store.billing.get_bill(parts[3]))
            else:
                raise ApiError(404, "ADMIN_ROUTE_NOT_FOUND", f"未知管理路由: {method} {path}")
            return

        if path.startswith("/v1/receiver/"):
            zone = store.authenticate_zone(self._bearer())
            if zone is None:
                raise ApiError(401, "RECEIVER_UNAUTHORIZED", "接收器分区令牌无效")
            self.auth_zone = zone
            if path == "/v1/receiver/licenses" and method == "GET":
                self._send_json(200, {"ok": True, "zone": store.zone_dict(zone),
                                      "licenses": store.receiver_licenses(zone)})
            elif path == "/v1/receiver/preloads" and method == "GET":
                self._send_json(200, {"ok": True, "bundles": store.receiver_bundles(zone)})
            elif path == "/v1/receiver/start" and method == "POST":
                self._send_json(201, {"ok": True, "session": store.start_playback(zone, body)})
            elif len(parts := path.strip("/").split("/")) == 5 and parts[:3] == ["v1", "receiver", "sessions"] and parts[4] == "report" and method == "POST":
                self._send_json(200, store.report_playback(zone, parts[3], body))
            else:
                raise ApiError(404, "RECEIVER_ROUTE_NOT_FOUND", f"未知接收器路由: {method} {path}")
            return

        raise ApiError(404, "ROUTE_NOT_FOUND", f"未知路由: {method} {path}")

    def do_GET(self) -> None:
        self._dispatch("GET")

    def do_POST(self) -> None:
        self._dispatch("POST")

    def _dispatch(self, method: str) -> None:
        try:
            self._handle(method)
        except ApiError as exc:
            try:
                self._send_json(exc.status, exc.to_payload())
            except (BrokenPipeError, ConnectionResetError):
                pass
        except Exception as exc:  # noqa: BLE001 - simulation service must report JSON
            traceback.print_exc()
            try:
                self._send_json(500, ApiError(500, "INTERNAL", str(exc)).to_payload())
            except (BrokenPipeError, ConnectionResetError):
                pass
        finally:
            zone_id = self.auth_zone["id"] if self.auth_zone is not None else None
            try:
                self.store.record_http(zone_id, method, urlparse(self.path).path, self.response_status)
            except Exception:  # noqa: BLE001
                pass


def build_server(args: argparse.Namespace) -> tuple[ThreadingHTTPServer, Store]:
    zone_tokens: dict[str, str] = {}
    for item in args.zone_token:
        if "=" not in item:
            raise SystemExit("--zone-token must be zone-id=token")
        zid, token = item.split("=", 1)
        zone_tokens[zid] = token
    store = Store(args.state_dir, args.admin_token, zone_tokens)

    handler = type("BoundHandler", (Handler,), {"store": store})
    httpd = ThreadingHTTPServer((args.host, args.port), handler)
    httpd.daemon_threads = True
    return httpd, store


def main() -> int:
    parser = argparse.ArgumentParser(description="Mall store-local broadcast service")
    parser.add_argument("--state-dir", required=True)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=0)
    parser.add_argument("--admin-token", required=True)
    parser.add_argument("--zone-token", action="append", default=[], help="zone-id=token")
    args = parser.parse_args()

    httpd, store = build_server(args)
    actual_port = httpd.server_address[1]
    info = {
        "type": "service_ready",
        "pid": os.getpid(),
        "host": args.host,
        "port": actual_port,
        "url": f"http://{args.host}:{actual_port}",
        "state_dir": str(Path(args.state_dir).resolve()),
        "started_at": now(),
    }
    atomic_write_json(Path(args.state_dir) / "service.json", info, mode=0o644)
    print(json.dumps(info, ensure_ascii=False), flush=True)

    def _graceful_stop(signum: int, frame: object) -> None:  # noqa: ARG001
        raise KeyboardInterrupt

    import signal
    signal.signal(signal.SIGTERM, _graceful_stop)
    try:
        httpd.serve_forever(poll_interval=0.2)
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()
        store.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
