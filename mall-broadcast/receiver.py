#!/usr/bin/env python3
"""Independent receiver process for one mall zone.

It is driven by JSON lines on stdin and emits JSON lines on stdout.  It only
knows its own state directory, zone token and per-receiver link gate.  All
durable playback/termination facts are written inside its private directory.

The receiver never starts a notice merely because text was preloaded.  A
start requires an explicit command and a successful authorization call to the
service through the currently configured link.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

from protocol import atomic_write_json, hash_object, hash_token, new_id  # noqa: E402


class LinkUnavailable(RuntimeError):
    pass


class ServiceRejected(RuntimeError):
    def __init__(self, code: str, message: str, details: dict[str, Any] | None = None, status: int = 409):
        super().__init__(message)
        self.code = code
        self.message = message
        self.details = details or {}
        self.status = status


class Receiver:
    def __init__(self, state_dir: Path, gate_url: str, zone_id: str, label: str, token: str):
        self.state_dir = state_dir
        self.gate_url = gate_url.rstrip("/")
        self.zone_id = zone_id
        self.label = label
        self.token = token
        self.pid = os.getpid()

        for name in ("facts", "licenses", "preloads", "loans", "sessions", "inbox",
                     "inbox/processed", "incoming", "logs", "audits", "reports"):
            (self.state_dir / name).mkdir(parents=True, exist_ok=True)
            try:
                (self.state_dir / name).chmod(0o700)
            except OSError:
                pass
        try:
            self.state_dir.chmod(0o700)
        except OSError:
            pass

        self.state_path = self.state_dir / "receiver-state.json"
        self.state_lock = threading.RLock()
        self.stdout_lock = threading.Lock()
        self.state = self._load_state()

        threading.Thread(target=self._watch_inbox, name="inbox-watcher", daemon=True).start()
        threading.Thread(target=self._watch_capacity_expiry, name="capacity-watcher", daemon=True).start()
        threading.Thread(target=self._watch_license_expiry, name="license-watcher", daemon=True).start()

    def _load_state(self) -> dict[str, Any]:
        if self.state_path.exists():
            try:
                return json.loads(self.state_path.read_text(encoding="utf-8"))
            except Exception:  # noqa: BLE001 - corrupt state should not prevent process start
                pass
        return {
            "schema": "mall-receiver-state/v1",
            "zone_id": self.zone_id,
            "label": self.label,
            "pid_at_start": self.pid,
            "started_at": time.time(),
            "licenses": {},
            "bundles": {},
            "notices": {},
            "loans": {},
            "sessions": {},
            "facts": [],
            "audits": {},
            "last_error": None,
        }

    def save_state(self) -> None:
        atomic_write_json(self.state_path, self.state, mode=0o600)

    def emit(self, message: dict[str, Any]) -> None:
        message.setdefault("ts", time.time())
        with self.stdout_lock:
            print(json.dumps(message, ensure_ascii=False, allow_nan=False), flush=True)

    def event(self, name: str, **payload: Any) -> None:
        self.emit({"type": "event", "name": name, "zone_id": self.zone_id, **payload})

    def log(self, message: str) -> None:
        line = f"{time.strftime('%Y-%m-%dT%H:%M:%S')} [{self.zone_id}] {message}\n"
        try:
            with (self.state_dir / "logs" / "receiver.log").open("a", encoding="utf-8") as fh:
                fh.write(line)
        except OSError:
            pass

    # ------------------------------------------------------------------ HTTP
    def api(self, method: str, path: str, body: dict[str, Any] | None = None, timeout: float = 3.0) -> dict[str, Any]:
        url = self.gate_url + path
        data = None
        headers = {"Authorization": f"Bearer {self.token}", "Accept": "application/json"}
        if body is not None:
            data = json.dumps(body, ensure_ascii=False, allow_nan=False).encode("utf-8")
            headers["Content-Type"] = "application/json; charset=utf-8"
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read()
                return json.loads(raw.decode("utf-8")) if raw else {}
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", errors="replace")
            try:
                payload = json.loads(raw)
                err = payload.get("error", payload)
            except json.JSONDecodeError:
                err = {"code": f"HTTP_{exc.code}", "message": raw[:200]}
            raise ServiceRejected(err.get("code", "SERVICE_ERROR"), err.get("message", str(exc)),
                                  {k: v for k, v in err.items() if k not in ("code", "message")},
                                  status=exc.code) from exc
        except (urllib.error.URLError, OSError, TimeoutError) as exc:
            reason = getattr(exc, "reason", exc)
            raise LinkUnavailable(f"link to service unavailable: {reason}") from exc

    def probe_service(self) -> dict[str, Any]:
        try:
            health = self.api("GET", "/health", timeout=1.5)
            return {"reachable": True, "health": health}
        except LinkUnavailable as exc:
            self._record_error("LINK_UNAVAILABLE", str(exc))
            return {"reachable": False, "error": {"code": "LINK_UNAVAILABLE", "message": str(exc)}}
        except ServiceRejected as exc:
            return {"reachable": True, "http_rejected": {"code": exc.code, "message": exc.message}}

    def _record_error(self, code: str, message: str) -> None:
        with self.state_lock:
            self.state["last_error"] = {"code": code, "message": message, "at": time.time()}
            self.save_state()
        self.log(f"error {code}: {message}")

    # ------------------------------------------------------------- local data
    def store_license(self, license_obj: dict[str, Any], source: str = "delivery") -> None:
        lid = license_obj["license_id"]
        with self.state_lock:
            license_obj.setdefault("local_source", source)
            license_obj["local_stored_at"] = time.time()
            self.state["licenses"][lid] = license_obj
            atomic_write_json(self.state_dir / "licenses" / f"{lid}.json", license_obj)
            self.save_state()
        self.log(f"stored license {lid} from {source}")

    def store_loan(self, loan: dict[str, Any], context_notice_id: str | None = None) -> None:
        lid = loan["capacity_loan_id"]
        with self.state_lock:
            loan["local_stored_at"] = time.time()
            if context_notice_id:
                loan["context_notice_id"] = context_notice_id
            self.state["loans"][lid] = loan
            atomic_write_json(self.state_dir / "loans" / f"{lid}.json", loan)
            self.save_state()
        self.log(f"stored capacity loan {lid}")

    def store_session(self, session: dict[str, Any]) -> None:
        sid = session["session_id"]
        with self.state_lock:
            self.state["sessions"][sid] = session
            atomic_write_json(self.state_dir / "sessions" / f"{sid}.json", session)
            self.save_state()

    def load_bundle(self, bundle: dict[str, Any]) -> dict[str, Any]:
        bid = bundle.get("bundle_id") or new_id("BUNDLE-LOCAL")
        with self.state_lock:
            if bid in self.state["bundles"]:
                return {"already_loaded": True, "bundle_id": bid}
            self.state["bundles"][bid] = {"bundle_id": bid, "loaded_at": time.time(),
                                           "type": bundle.get("type")}
            atomic_write_json(self.state_dir / "preloads" / f"{bid}.json", bundle)
            notice = bundle.get("notice")
            if notice:
                self.state["notices"][notice["id"]] = notice
            if bundle.get("license"):
                lic = bundle["license"]
                lic["local_source"] = "offline-preload-bundle"
                self.state["licenses"][lic["license_id"]] = lic
                atomic_write_json(self.state_dir / "licenses" / f"{lic['license_id']}.json", lic)
            if bundle.get("capacity_loan"):
                loan = bundle["capacity_loan"]
                loan["local_source"] = "offline-preload-bundle"
                if notice:
                    loan["context_notice_id"] = notice["id"]
                self.state["loans"][loan["capacity_loan_id"]] = loan
                atomic_write_json(self.state_dir / "loans" / f"{loan['capacity_loan_id']}.json", loan)
            self.save_state()
        self.log(f"loaded preload bundle {bid}")
        self.event("bundle_loaded", bundle_id=bid,
                   notice_id=(notice or {}).get("id"),
                   text_sha256=(notice or {}).get("text_sha256"),
                   has_license=bool(bundle.get("license")),
                   has_capacity_loan=bool(bundle.get("capacity_loan")))
        return {"loaded": True, "bundle_id": bid}

    def _watch_inbox(self) -> None:
        inbox = self.state_dir / "inbox"
        processed = inbox / "processed"
        while True:
            try:
                for path in sorted(inbox.glob("*.json")):
                    try:
                        bundle = json.loads(path.read_text(encoding="utf-8"))
                        result = self.load_bundle(bundle)
                        target = processed / path.name
                        path.replace(target)
                        self.event("inbox_file_processed", path=path.name, result=result)
                    except Exception as exc:  # noqa: BLE001
                        self.log(f"inbox processing failed for {path.name}: {exc}")
            except Exception:  # noqa: BLE001
                pass
            time.sleep(0.15)

    def _watch_capacity_expiry(self) -> None:
        while True:
            try:
                with self.state_lock:
                    loans = list(self.state["loans"].values())
                for loan in loans:
                    if loan.get("status") == "available" and time.time() >= float(loan["expires_at"]):
                        self.terminate_capacity_expired(loan)
            except Exception:  # noqa: BLE001
                pass
            time.sleep(0.1)

    def _write_termination_fact(self, payload: dict[str, Any]) -> dict[str, Any]:
        fact_id = payload["fact_id"]
        payload["fact_sha256"] = hash_object(payload)
        atomic_write_json(self.state_dir / "facts" / f"{fact_id}.json", payload)
        with self.state_lock:
            self.state["facts"].append({"fact_id": fact_id, "kind": payload.get("kind"),
                                        "created_at": payload["created_at"]})
            self.save_state()
        return payload

    def terminate_capacity_expired(self, loan: dict[str, Any]) -> dict[str, Any]:
        lid = loan["capacity_loan_id"]
        with self.state_lock:
            current = self.state["loans"].get(lid, loan)
            if current.get("status") != "available":
                return {"skipped": True, "capacity_loan_id": lid}
            observed = time.time()
            fact = {
                "schema": "mall-capability-termination/v1",
                "fact_id": new_id("TERM"),
                "kind": "capability_termination",
                "termination_kind": "advance_play_capacity_loan",
                "zone_id": self.zone_id,
                "receiver_pid": self.pid,
                "created_at": observed,
                "capability_id": lid,
                "capability_token_sha256": hash_token(loan.get("capacity_token", "")),
                "context_notice_id": loan.get("context_notice_id"),
                "issued_at": loan.get("issued_at"),
                "expires_at": loan.get("expires_at"),
                "observed_at": observed,
                "reason": "finite_duration_expired",
                "start_attempted": False,
                "local_state": "terminated_unused",
            }
            written = self._write_termination_fact(fact)
            current["status"] = "local_expired"
            current["local_termination_fact_id"] = written["fact_id"]
            current["local_terminated_at"] = observed
            self.state["loans"][lid] = current
            atomic_write_json(self.state_dir / "loans" / f"{lid}.json", current)
            self.save_state()
        self.log(f"capacity loan {lid} expired and wrote termination fact {written['fact_id']}")
        self.event("local_capability_terminated", fact_id=written["fact_id"],
                   capability_id=lid, termination_kind="advance_play_capacity_loan",
                   reason="finite_duration_expired", zone_id=self.zone_id)
        return written

    def _watch_license_expiry(self) -> None:
        while True:
            try:
                with self.state_lock:
                    licenses = list(self.state["licenses"].values())
                    used_license_ids = {s.get("license_id") for s in self.state["sessions"].values()}
                for lic in licenses:
                    expires_at = lic.get("expires_at")
                    if (expires_at and lic.get("status") == "issued"
                            and lic.get("license_id") not in used_license_ids
                            and not lic.get("local_termination_fact_id")
                            and time.time() >= float(expires_at)):
                        self.terminate_license_expired(lic)
            except Exception:  # noqa: BLE001
                pass
            time.sleep(0.1)

    def terminate_license_expired(self, lic: dict[str, Any]) -> dict[str, Any]:
        lid = lic["license_id"]
        with self.state_lock:
            current = self.state["licenses"].get(lid, lic)
            if current.get("local_termination_fact_id") or current.get("status") != "issued":
                return {"skipped": True, "license_id": lid}
            observed = time.time()
            fact = {
                "schema": "mall-capability-termination/v1",
                "fact_id": new_id("TERM"),
                "kind": "capability_termination",
                "termination_kind": "trial_play_permit",
                "zone_id": self.zone_id,
                "receiver_pid": self.pid,
                "created_at": observed,
                "capability_id": lid,
                "grant_id": lic.get("grant_id"),
                "notice_id": lic.get("notice_id"),
                "text_sha256": lic.get("text_sha256"),
                "issued_at": lic.get("issued_at"),
                "expires_at": lic.get("expires_at"),
                "observed_at": observed,
                "reason": "finite_license_expired",
                "start_attempted": False,
                "local_state": "terminated_unused_expired",
            }
            written = self._write_termination_fact(fact)
            current["status"] = "local_expired"
            current["local_termination_fact_id"] = written["fact_id"]
            current["local_terminated_at"] = observed
            self.state["licenses"][lid] = current
            atomic_write_json(self.state_dir / "licenses" / f"{lid}.json", current)
            self.save_state()
        self.log(f"trial license {lid} expired unused and wrote termination fact {written['fact_id']}")
        self.event("local_capability_terminated", fact_id=written["fact_id"],
                   capability_id=lid, termination_kind="trial_play_permit",
                   reason="finite_license_expired", zone_id=self.zone_id)
        return written

    def make_playback_facts(self, session: dict[str, Any], license_obj: dict[str, Any],
                            outcome: str, played_seconds: float,
                            local_started_at: float, local_finished_at: float) -> tuple[dict[str, Any], dict[str, Any]]:
        playback = {
            "schema": "mall-receiver-playback-fact/v1",
            "fact_id": new_id("FACT"),
            "kind": "playback",
            "zone_id": self.zone_id,
            "receiver_pid": self.pid,
            "created_at": local_finished_at,
            "notice_id": session["notice_id"],
            "license_id": session["license_id"],
            "grant_id": session["grant_id"],
            "session_id": session["session_id"],
            "text_sha256": license_obj.get("text_sha256"),
            "local_started_at": local_started_at,
            "local_finished_at": local_finished_at,
            "expected_seconds": session["clip_seconds"],
            "played_seconds": played_seconds,
            "outcome": outcome,
            "report_state_at_creation": "pending",
            "nonce": secrets_token_hex(),
        }
        playback["fact_sha256"] = hash_object(playback)
        atomic_write_json(self.state_dir / "facts" / f"{playback['fact_id']}.json", playback)
        with self.state_lock:
            self.state["facts"].append({"fact_id": playback["fact_id"], "kind": "playback",
                                        "created_at": local_finished_at})
            self.save_state()

        termination = {
            "schema": "mall-capability-termination/v1",
            "fact_id": new_id("TERM"),
            "kind": "capability_termination",
            "termination_kind": "trial_play_permit",
            "zone_id": self.zone_id,
            "receiver_pid": self.pid,
            "created_at": local_finished_at,
            "capability_id": license_obj["license_id"],
            "grant_id": session["grant_id"],
            "notice_id": session["notice_id"],
            "session_id": session["session_id"],
            "linked_playback_fact_id": playback["fact_id"],
            "observed_at": local_finished_at,
            "reason": "playback_completed" if outcome == "completed" else "playback_interrupted",
            "start_attempted": True,
            "outcome": outcome,
            "local_state": "terminated_by_playback",
        }
        termination["fact_sha256"] = hash_object(termination)
        atomic_write_json(self.state_dir / "facts" / f"{termination['fact_id']}.json", termination)
        with self.state_lock:
            self.state["facts"].append({"fact_id": termination["fact_id"], "kind": "capability_termination",
                                        "created_at": local_finished_at})
            self.save_state()
        return playback, termination

    # -------------------------------------------------------------- commands
    def cmd_status(self, _msg: dict[str, Any]) -> dict[str, Any]:
        with self.state_lock:
            return {
                "zone_id": self.zone_id,
                "label": self.label,
                "pid": self.pid,
                "state_dir": str(self.state_dir),
                "gate_url": self.gate_url,
                "licenses": list(self.state["licenses"].values()),
                "loans": list(self.state["loans"].values()),
                "sessions": list(self.state["sessions"].values()),
                "facts": self.state["facts"],
                "audits": list(self.state["audits"].values()),
                "last_error": self.state.get("last_error"),
            }

    def cmd_sync(self, _msg: dict[str, Any]) -> dict[str, Any]:
        lic_resp = self.api("GET", "/v1/receiver/licenses", timeout=4)
        licenses = lic_resp.get("licenses", [])
        for lic in licenses:
            self.store_license(lic, source="sync")
        bundle_resp = self.api("GET", "/v1/receiver/preloads", timeout=4)
        bundles = []
        for bundle in bundle_resp.get("bundles", []):
            bundles.append(self.load_bundle(bundle))
        self.event("synced", license_count=len(licenses), bundle_count=len(bundles))
        return {"synced_licenses": len(licenses), "synced_bundles": len(bundles),
                "license_ids": [x["license_id"] for x in licenses]}

    def cmd_load_bundle(self, msg: dict[str, Any]) -> dict[str, Any]:
        bundle = msg.get("bundle")
        if not isinstance(bundle, dict):
            raise ValueError("bundle must be an object")
        return self.load_bundle(bundle)

    def cmd_scan_inbox(self, _msg: dict[str, Any]) -> dict[str, Any]:
        inbox = self.state_dir / "inbox"
        loaded = []
        for path in sorted(inbox.glob("*.json")):
            bundle = json.loads(path.read_text(encoding="utf-8"))
            result = self.load_bundle(bundle)
            path.replace(inbox / "processed" / path.name)
            loaded.append(result)
        return {"processed": loaded}

    def _resolve_license(self, msg: dict[str, Any], persist_inline: bool = True) -> dict[str, Any]:
        if isinstance(msg.get("license"), dict):
            lic = msg["license"]
            if persist_inline:
                self.store_license(lic, source=msg.get("source", "operator-delivery"))
            return lic
        lid = msg.get("license_id")
        with self.state_lock:
            lic = self.state["licenses"].get(lid or "")
        if lic is None:
            raise KeyError(f"本地没有许可: {lid}")
        return lic

    def _resolve_capacity_token(self, msg: dict[str, Any]) -> str | None:
        if msg.get("capacity_token"):
            return msg["capacity_token"]
        loan_id = msg.get("capacity_loan_id")
        if loan_id:
            with self.state_lock:
                loan = self.state["loans"].get(loan_id)
            if loan is None:
                raise KeyError(f"本地没有借用能力: {loan_id}")
            return loan["capacity_token"]
        return None

    def cmd_try_license(self, msg: dict[str, Any]) -> dict[str, Any]:
        try:
            # A replayed/operator-mis-sent license is an attempt, not necessarily
            # a replacement for the receiver's durable local capability state.
            lic = self._resolve_license(msg, persist_inline=False)
            token = self._resolve_capacity_token(msg)
            resp = self.api("POST", "/v1/receiver/start",
                            {"license_token": lic["license_token"], "capacity_token": token}, timeout=4)
            session = resp["session"]
            self.store_session(session)
            if token:
                with self.state_lock:
                    for loan in self.state["loans"].values():
                        if loan.get("capacity_token") == token:
                            loan["status"] = "consumed"
                            loan["session_id"] = session["session_id"]
            self.event("start_accepted", session_id=session["session_id"], license_id=lic["license_id"])
            return {"accepted": True, "session": session}
        except ServiceRejected as exc:
            result = {"accepted": False, "error": {"code": exc.code, "message": exc.message, **exc.details}}
            self._record_error(exc.code, exc.message)
            self.event("start_rejected", code=exc.code, message=exc.message)
            return result
        except LinkUnavailable as exc:
            result = {"accepted": False, "link_error": True,
                      "error": {"code": "LINK_UNAVAILABLE", "message": str(exc)}}
            self._record_error("LINK_UNAVAILABLE", str(exc))
            self.event("start_link_failed", message=str(exc))
            return result

    def cmd_start(self, msg: dict[str, Any]) -> dict[str, Any]:
        # Strict start: transport or service rejection is raised to caller.
        lic = self._resolve_license(msg)
        token = self._resolve_capacity_token(msg)
        resp = self.api("POST", "/v1/receiver/start",
                        {"license_token": lic["license_token"], "capacity_token": token}, timeout=4)
        session = resp["session"]
        self.store_session(session)
        self.event("session_started", session_id=session["session_id"])
        return {"started": True, "session": session}

    def cmd_play(self, msg: dict[str, Any]) -> dict[str, Any]:
        lic = self._resolve_license(msg)
        token = self._resolve_capacity_token(msg)
        start_resp = self.api("POST", "/v1/receiver/start",
                              {"license_token": lic["license_token"], "capacity_token": token}, timeout=4)
        session = start_resp["session"]
        self.store_session(session)
        if token:
            with self.state_lock:
                for loan in self.state["loans"].values():
                    if loan.get("capacity_token") == token:
                        loan["status"] = "consumed"
                        loan["session_id"] = session["session_id"]
                        atomic_write_json(self.state_dir / "loans" / f"{loan['capacity_loan_id']}.json", loan)
                self.save_state()

        outcome = msg.get("outcome", "completed")
        if outcome not in ("completed", "interrupted"):
            raise ValueError("outcome must be completed or interrupted")
        clip = float(session["clip_seconds"])
        if outcome == "interrupted":
            played = float(msg.get("played_seconds", max(0.05, clip * 0.4)))
            played = min(played, clip)
        else:
            played = clip

        local_started_at = time.time()
        self.event("playback_started", session_id=session["session_id"],
                   license_id=lic["license_id"], clip_seconds=clip, outcome=outcome)
        self.log(f"playing {session['session_id']} for {played:.3f}s outcome={outcome}")
        time.sleep(played)
        local_finished_at = time.time()

        playback_fact, termination_fact = self.make_playback_facts(
            session, lic, outcome, played, local_started_at, local_finished_at)
        session["local_started_at"] = local_started_at
        session["local_finished_at"] = local_finished_at
        session["local_outcome"] = outcome
        session["playback_fact_id"] = playback_fact["fact_id"]
        session["termination_fact_id"] = termination_fact["fact_id"]
        self.store_session(session)
        self.event("local_playback_finished", session_id=session["session_id"],
                   fact_id=playback_fact["fact_id"], termination_fact_id=termination_fact["fact_id"],
                   outcome=outcome, played_seconds=played)

        report_result = None
        if msg.get("report", False):
            report_result = self._report_fact(playback_fact)
        return {"played": True, "outcome": outcome, "session": session,
                "fact": playback_fact, "termination_fact": termination_fact,
                "report": report_result}

    def _report_fact(self, fact: dict[str, Any]) -> dict[str, Any]:
        sid = fact["session_id"]
        body = {
            "outcome": fact["outcome"],
            "fact_id": fact["fact_id"],
            "fact_sha256": fact["fact_sha256"],
            "fact": fact,
            "local_started_at": fact["local_started_at"],
            "local_finished_at": fact["local_finished_at"],
        }
        try:
            resp = self.api("POST", f"/v1/receiver/sessions/{sid}/report", body, timeout=5)
            audit = resp["audit"]
            with self.state_lock:
                self.state["audits"][audit["audit_no"]] = audit
                self.save_state()
            atomic_write_json(self.state_dir / "audits" / f"{audit['audit_no']}.json", audit)
            atomic_write_json(self.state_dir / "reports" / f"{fact['fact_id']}.json",
                              {"reported": True, "audit_no": audit["audit_no"], "at": time.time(),
                               "idempotent": resp.get("idempotent", False)})
            self.event("audit_received", audit_no=audit["audit_no"], session_id=sid,
                       outcome=audit["outcome"], idempotent=resp.get("idempotent", False))
            return {"reported": True, "audit": audit}
        except LinkUnavailable as exc:
            atomic_write_json(self.state_dir / "reports" / f"{fact['fact_id']}.json",
                              {"reported": False, "error": "LINK_UNAVAILABLE", "message": str(exc),
                               "at": time.time()}, mode=0o600)
            self._record_error("LINK_UNAVAILABLE", str(exc))
            self.event("report_failed", fact_id=fact["fact_id"], code="LINK_UNAVAILABLE", message=str(exc))
            return {"reported": False, "error": {"code": "LINK_UNAVAILABLE", "message": str(exc)}}
        except ServiceRejected as exc:
            atomic_write_json(self.state_dir / "reports" / f"{fact['fact_id']}.json",
                              {"reported": False, "error": exc.code, "message": exc.message,
                               "at": time.time()}, mode=0o600)
            self._record_error(exc.code, exc.message)
            self.event("report_rejected", fact_id=fact["fact_id"], code=exc.code, message=exc.message)
            return {"reported": False, "error": {"code": exc.code, "message": exc.message, **exc.details}}

    def cmd_report(self, msg: dict[str, Any]) -> dict[str, Any]:
        fact_id = msg.get("fact_id")
        path = self.state_dir / "facts" / f"{fact_id}.json"
        if not path.exists():
            raise FileNotFoundError(f"本地事实不存在: {fact_id}")
        fact = json.loads(path.read_text(encoding="utf-8"))
        return self._report_fact(fact)

    def cmd_fact_show(self, msg: dict[str, Any]) -> dict[str, Any]:
        fact_id = msg.get("fact_id")
        path = self.state_dir / "facts" / f"{fact_id}.json"
        if not path.exists():
            raise FileNotFoundError(f"事实不存在: {fact_id}")
        return {"fact": json.loads(path.read_text(encoding="utf-8")), "path": str(path)}

    def cmd_list_facts(self, _msg: dict[str, Any]) -> dict[str, Any]:
        facts = []
        for path in sorted((self.state_dir / "facts").glob("*.json")):
            data = json.loads(path.read_text(encoding="utf-8"))
            facts.append({"fact_id": data.get("fact_id"), "kind": data.get("kind"),
                          "termination_kind": data.get("termination_kind"), "outcome": data.get("outcome"),
                          "reason": data.get("reason"), "path": str(path)})
        return {"facts": facts}

    def cmd_shutdown(self, _msg: dict[str, Any]) -> dict[str, Any]:
        self.emit({"type": "event", "name": "receiver_shutting_down", "zone_id": self.zone_id})
        threading.Thread(target=lambda: time.sleep(0.1) or os._exit(0), daemon=True).start()
        return {"stopping": True}

    def handle(self, msg: dict[str, Any]) -> dict[str, Any]:
        cmd = msg.get("cmd")
        handlers = {
            "ping": lambda _: {"pong": True, "time": time.time()},
            "status": self.cmd_status,
            "sync": self.cmd_sync,
            "load-bundle": self.cmd_load_bundle,
            "scan-inbox": self.cmd_scan_inbox,
            "load-license": lambda m: (self.store_license(m["license"], m.get("source", "operator")),
                                       {"stored": m["license"]["license_id"]})[1],
            "try-license": self.cmd_try_license,
            "start": self.cmd_start,
            "play": self.cmd_play,
            "report": self.cmd_report,
            "fact-show": self.cmd_fact_show,
            "list-facts": self.cmd_list_facts,
            "probe-service": lambda _: self.probe_service(),
            "shutdown": self.cmd_shutdown,
        }
        if cmd not in handlers:
            raise ValueError(f"未知接收器命令: {cmd}")
        return handlers[cmd](msg)

    def run(self) -> int:
        self.emit({"type": "event", "name": "receiver_ready", "zone_id": self.zone_id,
                   "label": self.label, "pid": self.pid, "state_dir": str(self.state_dir),
                   "gate_url": self.gate_url})
        self.log("receiver process started")
        for raw in sys.stdin:
            raw = raw.strip()
            if not raw:
                continue
            cid = None
            try:
                msg = json.loads(raw)
                cid = msg.get("id")
                result = self.handle(msg)
                self.emit({"type": "response", "id": cid, "ok": True, "cmd": msg.get("cmd"), "result": result})
            except Exception as exc:  # noqa: BLE001 - report command failure to orchestrator
                self.log(f"command failed: {exc!r}")
                self.emit({"type": "response", "id": cid, "ok": False,
                           "cmd": locals().get("msg", {}).get("cmd") if isinstance(locals().get("msg"), dict) else None,
                           "error": {"code": "RECEIVER_COMMAND_ERROR", "message": str(exc)}})
        return 0


def secrets_token_hex() -> str:
    import secrets

    return secrets.token_hex(8)


def main() -> int:
    parser = argparse.ArgumentParser(description="Independent mall receiver process")
    parser.add_argument("--state-dir", required=True)
    parser.add_argument("--gate-url", required=True)
    parser.add_argument("--zone-id", required=True)
    parser.add_argument("--zone-label", default="")
    parser.add_argument("--zone-token", required=True)
    args = parser.parse_args()
    receiver = Receiver(Path(args.state_dir), args.gate_url, args.zone_id,
                         args.zone_label or args.zone_id, args.zone_token)
    return receiver.run()


if __name__ == "__main__":
    raise SystemExit(main())
