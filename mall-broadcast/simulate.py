#!/usr/bin/env python3
"""End-to-end ordered simulation and invariant checker.

Run:
    python3 -I simulate.py

The script starts one store service, one link gate per receiver and three
independent receiver processes.  It exercises the exact ordered sample from the
request plus unaffected-zone continuation, mid-playback revocation, business
close, a mis-sent old license and service/receiver restart.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path
from queue import Empty, Queue
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

from protocol import atomic_write_json, hash_object  # noqa: E402

ROOT = Path(__file__).resolve().parent
DEFAULT_RUN_DIR = ROOT / "run" / "demo"

ZONES = [
    {"id": "zone-a", "label": "甲", "dir": "a"},
    {"id": "zone-b", "label": "乙", "dir": "b"},
    {"id": "zone-c", "label": "丙", "dir": "c"},
]


class DemoFailure(RuntimeError):
    pass


class ServiceError(RuntimeError):
    def __init__(self, status: int, code: str | None, message: str, payload: Any = None):
        super().__init__(message)
        self.status = status
        self.code = code or f"HTTP_{status}"
        self.message = message
        self.payload = payload


class ServiceClient:
    def __init__(self, base_url: str, admin_token: str):
        self.base_url = base_url.rstrip("/")
        self.admin_token = admin_token

    def request(self, method: str, path: str, body: dict[str, Any] | None = None,
                token: str | None = None, timeout: float = 10.0) -> dict[str, Any]:
        data = None
        headers = {"Accept": "application/json"}
        if body is not None:
            data = json.dumps(body, ensure_ascii=False, allow_nan=False).encode("utf-8")
            headers["Content-Type"] = "application/json; charset=utf-8"
        headers["Authorization"] = f"Bearer {token if token is not None else self.admin_token}"
        req = urllib.request.Request(self.base_url + path, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read()
                return json.loads(raw.decode("utf-8")) if raw else {}
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", errors="replace")
            try:
                payload = json.loads(raw)
            except json.JSONDecodeError:
                payload = {"error": {"code": f"HTTP_{exc.code}", "message": raw[:300]}}
            err = payload.get("error", payload) if isinstance(payload, dict) else {}
            raise ServiceError(exc.code, err.get("code"), err.get("message", str(exc)), payload) from exc
        except (urllib.error.URLError, OSError, TimeoutError) as exc:
            raise ServiceError(0, "SERVICE_UNREACHABLE", str(exc)) from exc

    def get(self, path: str, **kwargs: Any) -> dict[str, Any]:
        return self.request("GET", path, **kwargs)

    def post(self, path: str, body: dict[str, Any] | None = None, **kwargs: Any) -> dict[str, Any]:
        return self.request("POST", path, body or {}, **kwargs)

    def wait_health(self, timeout: float = 15.0) -> dict[str, Any]:
        deadline = time.time() + timeout
        last: Exception | None = None
        while time.time() < deadline:
            try:
                health = self.get("/health", token="", timeout=1.0)
                if health.get("ok"):
                    return health
            except Exception as exc:  # noqa: BLE001
                last = exc
            time.sleep(0.15)
        raise DemoFailure(f"服务健康检查失败: {last!r}")


def free_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])
    finally:
        sock.close()


def port_connectable(port: int, timeout: float = 0.25) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=timeout):
            return True
    except OSError:
        return False


def verify_fact_file(path: Path) -> dict[str, Any]:
    data = json.loads(path.read_text(encoding="utf-8"))
    stored = data.pop("fact_sha256", None)
    actual = hash_object(data)
    data["fact_sha256"] = stored
    if stored != actual:
        raise DemoFailure(f"事实哈希校验失败: {path}")
    return data


class JsonProcess:
    def __init__(self, name: str, argv: list[str], env: dict[str, str] | None = None,
                 cwd: str | Path | None = None, stderr_path: Path | None = None):
        self.name = name
        self.argv = argv
        self.stderr_fh = open(stderr_path, "ab") if stderr_path else None
        self.proc = subprocess.Popen(
            argv,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=self.stderr_fh if self.stderr_fh else subprocess.DEVNULL,
            text=True,
            bufsize=1,
            env=env,
            cwd=str(cwd) if cwd else None,
        )
        self.event_q: Queue[dict[str, Any]] = Queue()
        self.response_queues: dict[str, Queue[dict[str, Any]]] = {}
        self.queue_lock = threading.Lock()
        self.reader_thread = threading.Thread(target=self._read_loop, name=f"{name}-reader", daemon=True)
        self.reader_thread.start()

    def _read_loop(self) -> None:
        assert self.proc.stdout is not None
        for line in self.proc.stdout:
            line = line.strip()
            if not line:
                continue
            try:
                msg = json.loads(line)
            except json.JSONDecodeError:
                continue
            mid = msg.get("id")
            mtype = str(msg.get("type", ""))
            if mid is not None and mtype.endswith("response"):
                with self.queue_lock:
                    q = self.response_queues.get(mid)
                if q is not None:
                    q.put(msg)
                    continue
            self.event_q.put(msg)
        self.event_q.put({"type": "process_exited", "rc": self.proc.returncode, "name": self.name})

    def send(self, command: dict[str, Any]) -> tuple[str, Queue[dict[str, Any]]]:
        cid = uuid.uuid4().hex
        q: Queue[dict[str, Any]] = Queue()
        with self.queue_lock:
            self.response_queues[cid] = q
        payload = {"id": cid, **command}
        assert self.proc.stdin is not None
        self.proc.stdin.write(json.dumps(payload, ensure_ascii=False, allow_nan=False) + "\n")
        self.proc.stdin.flush()
        return cid, q

    def wait_response(self, cid: str, q: Queue[dict[str, Any]], timeout: float = 10.0) -> dict[str, Any]:
        try:
            msg = q.get(timeout=timeout)
        except Empty as exc:
            raise DemoFailure(f"{self.name} 等待响应超时: {command_name(cid)}") from exc
        finally:
            with self.queue_lock:
                self.response_queues.pop(cid, None)
        if not msg.get("ok", False):
            err = msg.get("error", {})
            raise DemoFailure(f"{self.name} 命令失败: {err}")
        return msg

    def call(self, command: dict[str, Any], timeout: float = 10.0) -> dict[str, Any]:
        cid, q = self.send(command)
        msg = self.wait_response(cid, q, timeout=timeout)
        return msg.get("result", {})

    def drain_events(self) -> list[dict[str, Any]]:
        events: list[dict[str, Any]] = []
        while True:
            try:
                events.append(self.event_q.get_nowait())
            except Empty:
                return events

    def wait_event(self, predicate: Any, timeout: float = 10.0) -> dict[str, Any]:
        deadline = time.time() + timeout
        while True:
            remaining = deadline - time.time()
            if remaining <= 0:
                raise DemoFailure(f"{self.name} 等待事件超时")
            try:
                msg = self.event_q.get(timeout=min(remaining, 0.25))
            except Empty:
                if self.proc.poll() is not None:
                    raise DemoFailure(f"{self.name} 已退出，无法等待事件")
                continue
            if predicate(msg):
                return msg

    def terminate(self) -> None:
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=4)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=3)
        if self.stderr_fh:
            try:
                self.stderr_fh.close()
            except OSError:
                pass


def command_name(cid: str) -> str:
    return cid[:8]


class ServiceProcess:
    def __init__(self, run_dir: Path, port: int, admin_token: str, zone_tokens: dict[str, str]):
        self.run_dir = run_dir
        self.state_dir = run_dir / "service"
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.port = port
        self.admin_token = admin_token
        self.zone_tokens = zone_tokens
        self.log_path = run_dir / "service.stdout.log"
        self.log_fh: Any = None
        self.proc: subprocess.Popen | None = None
        self.argv = [
            sys.executable, "-I", str(ROOT / "service.py"),
            "--state-dir", str(self.state_dir),
            "--host", "127.0.0.1", "--port", str(port),
            "--admin-token", admin_token,
        ]
        for zid, token in zone_tokens.items():
            self.argv.extend(["--zone-token", f"{zid}={token}"])

    def start(self) -> ServiceClient:
        self.log_fh = open(self.log_path, "ab")
        self.proc = subprocess.Popen(
            self.argv,
            stdout=self.log_fh,
            stderr=subprocess.STDOUT,
            env={**os.environ, "PYTHONUNBUFFERED": "1"},
        )
        client = ServiceClient(f"http://127.0.0.1:{self.port}", self.admin_token)
        client.wait_health(timeout=15)
        info_path = self.state_dir / "service.json"
        for _ in range(50):
            if info_path.exists():
                break
            time.sleep(0.05)
        return client

    def stop(self) -> None:
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=3)
        if self.log_fh:
            self.log_fh.close()
            self.log_fh = None

    def restart(self) -> ServiceClient:
        self.stop()
        time.sleep(0.25)
        return self.start()


class Link:
    def __init__(self, zone: dict[str, str], state_dir: Path, gate: JsonProcess,
                 receiver: JsonProcess, gate_port: int):
        self.zone = zone
        self.state_dir = state_dir
        self.gate = gate
        self.receiver = receiver
        self.gate_port = gate_port


class Reporter:
    def __init__(self, run_dir: Path):
        self.run_dir = run_dir
        self.checks: list[dict[str, Any]] = []
        self.key_evidence: dict[str, Any] = {}

    def step(self, title: str) -> None:
        print(f"\n\033[1;36m=== {title} ===\033[0m", flush=True)

    def info(self, message: str) -> None:
        print(f"  · {message}", flush=True)

    def check(self, name: str, condition: bool, detail: Any = "") -> bool:
        record = {"name": name, "ok": bool(condition), "detail": detail if isinstance(detail, (str, int, float, bool, type(None))) else json.dumps(detail, ensure_ascii=False)}
        self.checks.append(record)
        mark = "\033[1;32mPASS\033[0m" if condition else "\033[1;31mFAIL\033[0m"
        print(f"  [{mark}] {name}" + (f" — {detail}" if detail else ""), flush=True)
        if not condition:
            raise DemoFailure(f"断言失败: {name} ({detail})")
        return True

    def write_result(self, extra: dict[str, Any] | None = None) -> None:
        result = {
            "run_dir": str(self.run_dir),
            "finished_at": time.time(),
            "total_checks": len(self.checks),
            "passed": sum(1 for c in self.checks if c["ok"]),
            "failed": sum(1 for c in self.checks if not c["ok"]),
            "checks": self.checks,
            "evidence": self.key_evidence,
        }
        if extra:
            result.update(extra)
        atomic_write_json(self.run_dir / "demo-result.json", result, mode=0o644)


def clean_run_dir(run_dir: Path) -> None:
    if run_dir.exists():
        shutil.rmtree(run_dir)
    run_dir.mkdir(parents=True)


def receiver_environment(state_dir: Path) -> dict[str, str]:
    return {
        "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
        "HOME": str(state_dir),
        "LANG": os.environ.get("LANG", "C.UTF-8"),
        "TZ": os.environ.get("TZ", "UTC"),
        "PYTHONUNBUFFERED": "1",
        "MALL_RECEIVER_PROCESS": "1",
    }


def launch_gate(zone: dict[str, str], run_dir: Path, service_port: int) -> tuple[JsonProcess, int]:
    gate_port = free_port()
    log_dir = run_dir / "links"
    log_dir.mkdir(parents=True, exist_ok=True)
    gate = JsonProcess(
        f"gate-{zone['id']}",
        [sys.executable, "-I", str(ROOT / "link_gate.py"),
         "--listen-host", "127.0.0.1", "--listen-port", str(gate_port),
         "--target-host", "127.0.0.1", "--target-port", str(service_port)],
        env={**os.environ, "PYTHONUNBUFFERED": "1"},
        stderr_path=log_dir / f"{zone['dir']}.gate.stderr.log",
    )
    ready = gate.wait_event(lambda m: m.get("type") == "gate_ready", timeout=6)
    actual_port = int(ready["port"])
    return gate, actual_port


def launch_receiver(zone: dict[str, str], run_dir: Path, gate_port: int, token: str) -> tuple[Path, JsonProcess]:
    state_dir = run_dir / "receivers" / zone["dir"]
    (state_dir / "logs").mkdir(parents=True, exist_ok=True)
    receiver = JsonProcess(
        f"receiver-{zone['id']}",
        [sys.executable, "-I", str(ROOT / "receiver.py"),
         "--state-dir", str(state_dir),
         "--gate-url", f"http://127.0.0.1:{gate_port}",
         "--zone-id", zone["id"],
         "--zone-label", zone["label"],
         "--zone-token", token],
        env=receiver_environment(state_dir),
        cwd=state_dir,
        stderr_path=state_dir / "logs" / "process.stderr.log",
    )
    receiver.wait_event(lambda m: m.get("name") == "receiver_ready" and m.get("zone_id") == zone["id"], timeout=6)
    return state_dir, receiver


def issue_notice(client: ServiceClient, text: str, zones: list[str], title: str) -> dict[str, Any]:
    return client.post("/admin/notices", {"title": title, "text": text, "zones": zones})["notice"]


def issue_permit(client: ServiceClient, notice_id: str, zone_id: str, play_seconds: float = 1.0,
                 ttl_seconds: float = 3600) -> dict[str, Any]:
    resp = client.post(f"/admin/notices/{notice_id}/permits",
                       {"zones": [zone_id], "play_seconds": play_seconds,
                        "license_ttl_seconds": ttl_seconds})
    return resp["permits"][0]["license"]


def wait_for_port(port: int, expected: bool, timeout: float = 5.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if port_connectable(port) is expected:
            return True
        time.sleep(0.05)
    return False


def run_demo(args: argparse.Namespace) -> int:
    run_dir = Path(args.run_dir) if args.run_dir else DEFAULT_RUN_DIR
    clean_run_dir(run_dir)
    reporter = Reporter(run_dir)
    reporter.step("门店小服务端到端模拟：许可 → 现场播放事实 → 稳定审计 → 可撤销/重启/隔离")

    admin_token = "admin-" + uuid.uuid4().hex
    zone_tokens = {z["id"]: "zone-token-" + z["id"] + "-" + uuid.uuid4().hex for z in ZONES}
    service_port = free_port()
    service = ServiceProcess(run_dir, service_port, admin_token, zone_tokens)
    links: dict[str, Link] = {}
    client: ServiceClient | None = None

    try:
        reporter.step("1. 启动一个服务进程、三个接收器进程和三条独立链路闸门")
        client = service.start()
        health = client.wait_health()
        reporter.check("服务健康且营业中", health.get("business_open") is True, health)

        topology = {"admin_token": admin_token, "service_port": service_port,
                    "zones": [{"id": z["id"], "label": z["label"],
                               "token": zone_tokens[z["id"]],
                               "state_dir": str(run_dir / "receivers" / z["dir"])} for z in ZONES]}
        atomic_write_json(run_dir / "topology.json", topology, mode=0o600)

        for zone in ZONES:
            gate, gate_port = launch_gate(zone, run_dir, service_port)
            state_dir, receiver = launch_receiver(zone, run_dir, gate_port, zone_tokens[zone["id"]])
            links[zone["id"]] = Link(zone, state_dir, gate, receiver, gate_port)
            reporter.check(f"{zone['label']}区接收器作为独立进程启动", receiver.proc.pid is not None,
                           f"pid={receiver.proc.pid}, state={state_dir}")

        pids = [links[z["id"]].receiver.proc.pid for z in ZONES]
        reporter.check("三个接收器 PID 互不相同", len(set(pids)) == 3, pids)

        a = links["zone-a"].receiver
        b = links["zone-b"].receiver
        c = links["zone-c"].receiver
        a_state = links["zone-a"].state_dir
        b_state = links["zone-b"].state_dir
        c_state = links["zone-c"].state_dir

        reporter.step("2. 预置一条旧许可；随后模拟错发与重启后重放")
        old_notice = issue_notice(client, "这是上一营业周期的旧通知文字，只用于旧许可重放。",
                                  ["zone-a"], "旧通知")
        old_license = issue_permit(client, old_notice["id"], "zone-a", play_seconds=0.4)
        a.call({"cmd": "sync"}, timeout=8)
        reporter.info(f"旧许可 {old_license['license_id']} / grant {old_license['grant_id']} 已留存，稍后错发")
        reporter.key_evidence["old_license"] = old_license

        reporter.step("3. 未涉及撤销的丙区广播计划持续运行：提前借用有限能力并取得审计")
        cap_c = client.post("/admin/capacity-loans", {
            "zone_id": "zone-c", "seconds": 2.0, "ttl_seconds": 120.0,
            "note": "提前给丙区借用 2 秒有限播放能力"})["loan"]
        base_notice = issue_notice(client, "丙区继续营业通知：欢迎光临，今日服务正常。", ["zone-c"], "丙区常规通知")
        base_license = issue_permit(client, base_notice["id"], "zone-c", play_seconds=1.0)
        base_play = c.call({"cmd": "play", "license": base_license,
                             "capacity_token": cap_c["capacity_token"], "report": True}, timeout=12)
        base_audit = base_play["report"]["audit"]
        reporter.check("丙区完成播放并收到稳定审计号码",
                       base_audit["outcome"] == "completed" and str(base_audit["audit_no"]).startswith("AUD-"),
                       base_audit["audit_no"])
        reporter.check("提前借用能力被本次播放使用",
                       base_play["session"].get("capacity_loan_id") == cap_c["capacity_loan_id"],
                       cap_c["capacity_loan_id"])
        reporter.key_evidence["continue_audit_c"] = base_audit

        reporter.step("4. 顺序样例：甲已播但断开回报；乙预载同文但永不允许开始")
        main_text = "【门店临时短通知】请甲区、乙区顾客注意：本条通知先经试播许可，现场播完并回报后生成审计号码。"
        main_notice = issue_notice(client, main_text, ["zone-a", "zone-b"], "顺序样例通知")
        main_nid = main_notice["id"]
        lic_a = issue_permit(client, main_nid, "zone-a", play_seconds=1.0)
        # 乙的同文试播许可是有限有效期：样例中永不开始，到期后由接收器独立落终止事实。
        lic_b = issue_permit(client, main_nid, "zone-b", play_seconds=1.0, ttl_seconds=5.0)
        a.call({"cmd": "sync"}, timeout=8)

        # 甲：通过链路取得 start 授权，实际播放并在本地落事实；此时尚未回报。
        a_play = a.call({"cmd": "play", "license_id": lic_a["license_id"], "report": False}, timeout=12)
        a_fact = a_play["fact"]
        a_term = a_play["termination_fact"]
        verify_fact_file(a_state / "facts" / f"{a_fact['fact_id']}.json")
        verify_fact_file(a_state / "facts" / f"{a_term['fact_id']}.json")
        reporter.check("甲已实际播完并写出独立播放事实",
                       a_fact["outcome"] == "completed" and a_fact["played_seconds"] >= 0.9,
                       f"{a_fact['fact_id']} / {a_fact['played_seconds']:.2f}s")
        reporter.check("甲的许可能力以“播放完成”独立终止",
                       a_term["reason"] == "playback_completed" and a_term["linked_playback_fact_id"] == a_fact["fact_id"],
                       a_term["fact_id"])

        # 断开甲的链路闸门；接收器进程仍在，但已无法访问服务。
        links["zone-a"].gate.call({"cmd": "down"}, timeout=5)
        a_gate_down = wait_for_port(links["zone-a"].gate_port, False, timeout=3)
        reporter.check("甲的链路闸门已关闭，配置端点不再接受连接", a_gate_down,
                       f"127.0.0.1:{links['zone-a'].gate_port}")
        probe_a = a.call({"cmd": "probe-service"}, timeout=6)
        reporter.check("断联后的甲进程无法访问服务", probe_a.get("reachable") is False
                       and probe_a.get("error", {}).get("code") == "LINK_UNAVAILABLE", probe_a)

        log_before = client.get("/admin/request-log", timeout=5)["requests"]
        a_seq_before = max((r["seq"] for r in log_before if r["zone_id"] == "zone-a"), default=0)

        a_report_failed = a.call({"cmd": "report", "fact_id": a_fact["fact_id"]}, timeout=8)
        reporter.check("甲的完成回报因断联失败并保留在本地",
                       a_report_failed.get("reported") is False
                       and a_report_failed.get("error", {}).get("code") == "LINK_UNAVAILABLE",
                       a_report_failed.get("error"))
        log_after = client.get("/admin/request-log", timeout=5)["requests"]
        a_seq_after = max((r["seq"] for r in log_after if r["zone_id"] == "zone-a"), default=0)
        reporter.check("断联期间服务端没有收到甲的新请求", a_seq_after == a_seq_before,
                       f"last_a_http_seq={a_seq_after}")

        # 同时让未涉及的丙区继续执行另一条广播计划。
        continue_box: dict[str, Any] = {}

        def run_c_continue() -> None:
            try:
                n = issue_notice(client, "撤销处理期间，丙区不受影响，继续播报分区通知。",
                                 ["zone-c"], "撤销期间继续计划")
                lic = issue_permit(client, n["id"], "zone-c", play_seconds=0.8)
                played = c.call({"cmd": "play", "license": lic, "report": True}, timeout=12)
                continue_box["play"] = played
                continue_box["notice_id"] = n["id"]
            except Exception as exc:  # noqa: BLE001
                continue_box["error"] = repr(exc)

        c_thread = threading.Thread(target=run_c_continue, name="c-continue-plan", daemon=True)
        c_thread.start()

        # 乙：先断链，再把同文通知、乙的许可和一个短期限借用能力投入其私有 inbox。
        links["zone-b"].gate.call({"cmd": "down"}, timeout=5)
        b_gate_down = wait_for_port(links["zone-b"].gate_port, False, timeout=3)
        reporter.check("乙的链路闸门已关闭", b_gate_down, f"gate={links['zone-b'].gate_port}")

        cap_b = client.post("/admin/capacity-loans", {
            "zone_id": "zone-b", "seconds": 1.0, "ttl_seconds": 1.0,
            "note": "提前借给乙区有限时长播放能力；样例中永不开始，先于许可窗口到期"})["loan"]
        bundle = client.post(f"/admin/notices/{main_nid}/preload", {
            "zone_id": "zone-b", "include_license": True,
            "grant_id": lic_b["grant_id"], "capacity_loan_id": cap_b["capacity_loan_id"]})["bundle"]
        bundle_path = b_state / "inbox" / f"{bundle['bundle_id']}.json"
        atomic_write_json(bundle_path, bundle, mode=0o600)
        b.load_event = b.wait_event(
            lambda m: m.get("name") == "bundle_loaded" and m.get("bundle_id") == bundle["bundle_id"], timeout=6)
        b_cap_term_event = b.wait_event(
            lambda m: m.get("name") == "local_capability_terminated"
            and m.get("capability_id") == cap_b["capacity_loan_id"], timeout=9)
        b_cap_term_id = b_cap_term_event["fact_id"]
        verify_fact_file(b_state / "facts" / f"{b_cap_term_id}.json")
        b_license_term_event = b.wait_event(
            lambda m: m.get("name") == "local_capability_terminated"
            and m.get("capability_id") == lic_b["license_id"]
            and m.get("reason") == "finite_license_expired", timeout=9)
        b_term_id = b_license_term_event["fact_id"]
        verify_fact_file(b_state / "facts" / f"{b_term_id}.json")
        reporter.check("乙在断链状态下从私有 inbox 预载同文通知",
                       b.load_event.get("has_license") is True and b.load_event.get("has_capacity_loan") is True,
                       bundle["bundle_id"])
        reporter.check("乙的提前借用能力在从未开始时独立到期终止",
                       b_cap_term_event.get("reason") == "finite_duration_expired", b_cap_term_id)
        reporter.check("乙的同文试播许可也在从未开始时因有限有效期独立终止",
                       b_license_term_event.get("termination_kind") == "trial_play_permit"
                       and b_license_term_event.get("reason") == "finite_license_expired", b_term_id)

        c_thread.join(timeout=15)
        reporter.check("丙区在主通知撤销处理期间继续完成独立广播",
                       not c_thread.is_alive() and "error" not in continue_box
                       and continue_box["play"]["report"]["audit"]["outcome"] == "completed",
                       continue_box.get("error") or continue_box["play"]["report"]["audit"]["audit_no"])
        reporter.key_evidence["continue_during_revocation_c"] = continue_box["play"]["report"]["audit"]

        # 关键检查点：中心撤销尚未提交。
        overview_before = client.get("/admin/overview", timeout=5)
        main_before = next(n for n in overview_before["notices"] if n["id"] == main_nid)
        a_term_show = a.call({"cmd": "fact-show", "fact_id": a_term["fact_id"]}, timeout=5)["fact"]
        b_term_show = b.call({"cmd": "fact-show", "fact_id": b_term_id}, timeout=5)["fact"]
        b_cap_term_show = b.call({"cmd": "fact-show", "fact_id": b_cap_term_id}, timeout=5)["fact"]
        a_sessions_before_revoke = [s for s in overview_before["sessions"]
                                    if s["notice_id"] == main_nid and s["zone_id"] == "zone-a"]
        b_sessions_before_revoke = [s for s in overview_before["sessions"]
                                    if s["notice_id"] == main_nid and s["zone_id"] == "zone-b"]
        checkpoint = {
            "phase": "before_center_revocation_commit",
            "checked_at": time.time(),
            "main_notice_status": main_before["status"],
            "a": {
                "zone": "甲", "played": True, "report_delivered": False,
                "playback_fact": a_fact, "termination_fact": a_term_show,
                "fact_path": str(a_state / "facts" / f"{a_term['fact_id']}.json"),
                "service_sessions": a_sessions_before_revoke,
                "service_audit": None,
            },
            "b": {
                "zone": "乙", "preloaded_same_text": True, "start_allowed": False,
                "termination_fact": b_term_show,
                "advance_capacity_termination_fact": b_cap_term_show,
                "fact_path": str(b_state / "facts" / f"{b_term_id}.json"),
                "capacity_fact_path": str(b_state / "facts" / f"{b_cap_term_id}.json"),
                "service_sessions": b_sessions_before_revoke,
            },
            "unaffected_c_audit": continue_box["play"]["report"]["audit"],
        }
        atomic_write_json(run_dir / "checkpoint-termination.json", checkpoint, mode=0o644)
        reporter.check("检查点时主通知在服务端仍未撤销", main_before["status"] == "active", main_before["status"])
        reporter.check("检查点可核实甲的独立终止事实（已播、未回报）",
                       a_term_show["reason"] == "playback_completed"
                       and (a_state / "facts" / f"{a_term['fact_id']}.json").exists())
        reporter.check("检查点可核实乙的独立终止事实（预载、未开始、许可有效期到期）",
                       b_term_show["reason"] == "finite_license_expired"
                       and len(b_sessions_before_revoke) == 0
                       and (b_state / "facts" / f"{b_term_id}.json").exists()
                       and (b_state / "facts" / f"{b_cap_term_id}.json").exists())
        reporter.check("检查点时甲尚无稳定审计号码、乙无播放会话",
                       len(a_sessions_before_revoke) == 1 and not a_sessions_before_revoke[0]["audit_no"]
                       and len(b_sessions_before_revoke) == 0)
        reporter.key_evidence["checkpoint"] = checkpoint
        reporter.info(f"检查点证据已写入 {run_dir / 'checkpoint-termination.json'}")

        reporter.step("5. 提交中心撤销：成功后任何目标接收器都不能再凭旧许可开始")
        revocation = client.post(f"/admin/notices/{main_nid}/revoke",
                                 {"reason": "顺序样例：中心撤销成功"})
        rev = revocation["revocation"]
        reporter.check("中心撤销原子提交成功", rev["status"] == "committed" and bool(rev["id"]), rev["id"])
        reporter.check("撤销拦截了尚未开始的乙许可",
                       any(x["zone_id"] == "zone-b" and x["mode"] == "block_before_start"
                           for x in revocation["revoked_grants"]), revocation["revoked_grants"])
        reporter.check("撤销保护了甲已开始的播放会话与审计路径",
                       any(x["zone_id"] == "zone-a" and x["session_id"] == a_play["session"]["session_id"]
                           for x in revocation["protected_sessions"]), revocation["protected_sessions"])

        links["zone-a"].gate.call({"cmd": "up"}, timeout=5)
        links["zone-b"].gate.call({"cmd": "up"}, timeout=5)
        reporter.check("甲链路恢复", wait_for_port(links["zone-a"].gate_port, True, timeout=5))
        reporter.check("乙链路恢复", wait_for_port(links["zone-b"].gate_port, True, timeout=5))

        a_old_try = a.call({"cmd": "try-license", "license": lic_a}, timeout=7)
        b_old_try = b.call({"cmd": "try-license", "license": lic_b}, timeout=7)
        reporter.check("甲重放已获许可被服务端以旧许可/撤销拒绝",
                       a_old_try.get("accepted") is False
                       and a_old_try.get("error", {}).get("code") == "STALE_LICENSE", a_old_try)
        reporter.check("乙重放预载时拿到的同一许可被服务端拒绝，不能开始",
                       b_old_try.get("accepted") is False
                       and b_old_try.get("error", {}).get("code") == "STALE_LICENSE", b_old_try)

        overview_post = client.get("/admin/overview", timeout=5)
        b_main_sessions = [s for s in overview_post["sessions"]
                           if s["notice_id"] == main_nid and s["zone_id"] == "zone-b"]
        a_main_sessions = [s for s in overview_post["sessions"]
                           if s["notice_id"] == main_nid and s["zone_id"] == "zone-a"]
        reporter.check("撤销后乙始终没有任何播放会话", len(b_main_sessions) == 0, len(b_main_sessions))
        reporter.check("甲仍只有撤销前创建的那一个会话", len(a_main_sessions) == 1,
                       [s["session_id"] for s in a_main_sessions])

        reporter.step("6. 甲恢复回报：撤销不改变已开始播放，最终消息换取稳定审计号码")
        a_report = a.call({"cmd": "report", "fact_id": a_fact["fact_id"]}, timeout=8)
        reporter.check("甲迟到的完成回报被接受", a_report.get("reported") is True, a_report)
        a_audit = a_report["audit"]
        reporter.check("甲获得稳定审计号码且结果为完成",
                       a_audit["outcome"] == "completed" and a_audit["audit_no"].startswith("AUD-")
                       and a_audit["revocation_after_start"] is True, a_audit["audit_no"])
        a_report_again = a.call({"cmd": "report", "fact_id": a_fact["fact_id"]}, timeout=8)
        reporter.check("重复最终回报幂等返回同一审计号码",
                       a_report_again["audit"]["audit_no"] == a_audit["audit_no"],
                       a_report_again["audit"]["audit_no"])
        b_sync = b.call({"cmd": "sync"}, timeout=8)
        b_status = b.call({"cmd": "status"}, timeout=5)
        b_license_now = next(x for x in b_status["licenses"] if x["license_id"] == lic_b["license_id"])
        reporter.check("乙重连同步后看到许可状态为 revoked", b_license_now["status"] == "revoked",
                       b_sync.get("license_ids"))
        reporter.key_evidence["a_final_audit"] = a_audit

        reporter.step("7. 播放期间撤销丙区通知：已开始审计不受影响，最终确认完成")
        live_notice = issue_notice(client, "丙区播放中撤销测试：撤销不得改写已开始播放的审计。",
                                   ["zone-c"], "播放中撤销")
        live_license = issue_permit(client, live_notice["id"], "zone-c", play_seconds=2.0)
        c.drain_events()
        live_cid, live_q = c.send({"cmd": "play", "license": live_license, "report": True})
        c.wait_event(lambda m: m.get("name") == "playback_started"
                     and m.get("session_id") is not None, timeout=5)
        time.sleep(0.35)
        live_rev = client.post(f"/admin/notices/{live_notice['id']}/revoke",
                               {"reason": "播放期间撤销"})
        reporter.check("播放期间撤销提交成功且保护丙会话",
                       live_rev["revocation"]["status"] == "committed"
                       and any(x["zone_id"] == "zone-c" for x in live_rev["protected_sessions"]),
                       live_rev["protected_sessions"])
        live_msg = c.wait_response(live_cid, live_q, timeout=12)
        live_result = live_msg["result"]
        live_audit = live_result["report"]["audit"]
        reporter.check("丙区播完后的最终消息仍生成完成审计",
                       live_audit["outcome"] == "completed"
                       and live_audit["revocation_after_start"] is True, live_audit)
        reporter.key_evidence["mid_play_revocation_audit_c"] = live_audit

        reporter.step("8. 模拟营业关闭：拒绝新许可，但已开始播放仍可最终确认")
        close_notice = issue_notice(client, "营业关闭前最后一条分区通知，丙区正在播放。",
                                    ["zone-c"], "营业关闭通知")
        close_license = issue_permit(client, close_notice["id"], "zone-c", play_seconds=1.2)
        c.drain_events()
        close_cid, close_q = c.send({"cmd": "play", "license": close_license, "report": True})
        c.wait_event(lambda m: m.get("name") == "playback_started", timeout=5)
        time.sleep(0.25)
        close_resp = client.post("/admin/business/close", {"reason": "商场当日营业结束"})
        reporter.check("营业关闭状态已持久化", close_resp["business_open"] is False, close_resp["revocation"]["id"])
        reporter.check("关闭时旧的未使用许可被一并撤销（含错发旧许可来源）",
                       any(x["grant_id"] == old_license["grant_id"] for x in close_resp["revoked_grants"]),
                       [x["grant_id"] for x in close_resp["revoked_grants"]])
        close_msg = c.wait_response(close_cid, close_q, timeout=10)
        close_audit = close_msg["result"]["report"]["audit"]
        reporter.check("营业关闭不影响已开始播放的完成审计",
                       close_audit["outcome"] == "completed" and bool(close_audit["audit_no"])
                       and close_audit["revocation_after_start"] is True, close_audit)
        try:
            client.post("/admin/notices", {"title": "关闭后不应创建", "text": "x", "zones": ["zone-c"]})
            reporter.check("营业关闭后禁止创建新通知", False, "服务未拒绝")
        except ServiceError as exc:
            reporter.check("营业关闭后禁止创建新通知/许可", exc.code == "BUSINESS_CLOSED", exc.code)
        reporter.key_evidence["business_close_audit_c"] = close_audit

        reporter.step("9. 重启服务与甲接收器，然后错发旧许可")
        client = service.restart()
        health = client.wait_health(timeout=15)
        reporter.check("服务进程重启后健康且仍为关闭状态", health.get("business_open") is False, health)
        overview_restart = client.get("/admin/overview", timeout=5)
        ids = {n["id"] for n in overview_restart["notices"]}
        audit_nos = {a["audit_no"] for a in overview_restart["audits"]}
        old_grant = next(g for g in overview_restart["grants"] if g["grant_id"] == old_license["grant_id"])
        reporter.check("重启后通知、撤销和审计持久化",
                       main_nid in ids and a_audit["audit_no"] in audit_nos
                       and close_audit["audit_no"] in audit_nos,
                       {"notices": len(ids), "audits": len(audit_nos)})
        reporter.check("重启后旧许可仍为撤销终态", old_grant["status"] == "revoked", old_grant["status"])

        # Restart only receiver A from its private durable state directory.
        links["zone-a"].receiver.terminate()
        new_a_state, new_a = launch_receiver(ZONES[0], run_dir, links["zone-a"].gate_port,
                                             zone_tokens["zone-a"])
        links["zone-a"].receiver = new_a
        a = new_a
        a_status = a.call({"cmd": "status"}, timeout=6)
        reporter.check("甲接收器重启后从私有目录恢复事实与审计",
                       any(f["fact_id"] == a_fact["fact_id"] for f in a_status["facts"])
                       and any(audit.get("audit_no") == a_audit["audit_no"]
                               for audit in a_status["audits"]),
                       {"facts": len(a_status["facts"]), "audits": len(a_status["audits"])})

        stale_try = a.call({"cmd": "try-license", "license": old_license,
                            "source": "operator-mis-sent-old-license-after-restart"}, timeout=7)
        reporter.check("重启后错发的旧许可被识别为 STALE_LICENSE，且未开始播放",
                       stale_try.get("accepted") is False
                       and stale_try.get("error", {}).get("code") == "STALE_LICENSE", stale_try)
        overview_stale = client.get("/admin/overview", timeout=5)
        old_sessions = [s for s in overview_stale["sessions"] if s["grant_id"] == old_license["grant_id"]]
        reporter.check("旧许可重放没有创建任何会话", len(old_sessions) == 0, len(old_sessions))
        reporter.key_evidence["restart_stale_rejection"] = stale_try

        reporter.step("10. 进程独立性、断联可达性与文件边界核查")
        for z in ZONES:
            link = links[z["id"]]
            pid = link.receiver.proc.pid
            cmdline = Path(f"/proc/{pid}/cmdline").read_bytes().replace(b"\0", b" ").decode(errors="replace")
            environ = Path(f"/proc/{pid}/environ").read_bytes().replace(b"\0", b"\n").decode(errors="replace")
            reporter.check(f"{z['label']}区进程只配置自己的闸门端口",
                           f"--gate-url http://127.0.0.1:{link.gate_port}" in cmdline
                           and f"127.0.0.1:{service_port}" not in cmdline,
                           f"pid={pid}, gate={link.gate_port}")
            peer_dirs = [str(links[other["id"]].state_dir) for other in ZONES if other["id"] != z["id"]]
            leaked = [p for p in peer_dirs if p in cmdline + environ]
            reporter.check(f"{z['label']}区进程环境/命令行不含其他接收器私有目录", not leaked, leaked)
            fact_files = list(link.state_dir.glob("facts/*.json"))
            reporter.check(f"{z['label']}区拥有独立私有事实文件", len(fact_files) >= 1,
                           f"{len(fact_files)} facts under {link.state_dir/'facts'}")

        receiver_source = (ROOT / "receiver.py").read_text(encoding="utf-8")
        reporter.check("接收器源码不硬编码其他分区目录或服务直连端口",
                       "zone-b" not in receiver_source and "zone-c" not in receiver_source
                       and str(service_port) not in receiver_source)
        reporter.check("运行目录包含关键证据文件",
                       (run_dir / "checkpoint-termination.json").exists()
                       and (run_dir / "service" / "service.sqlite3").exists())

        reporter.step("11. 汇总服务端最终状态")
        final_overview = client.get("/admin/overview", timeout=5)
        expected_audits = {
            base_audit["audit_no"],
            continue_box["play"]["report"]["audit"]["audit_no"],
            a_audit["audit_no"],
            live_audit["audit_no"],
            close_audit["audit_no"],
        }
        actual_audits = {a["audit_no"] for a in final_overview["audits"]}
        reporter.check("五条应产生的完成审计全部稳定落库", expected_audits.issubset(actual_audits),
                       sorted(expected_audits))
        reporter.check("乙区全程没有审计（从未允许开始）",
                       all(a["zone_id"] != "zone-b" for a in final_overview["audits"]))
        reporter.key_evidence["final_audit_numbers"] = sorted(expected_audits)
        reporter.key_evidence["revocation_ids"] = [r["id"] for r in final_overview["revocations"]]

        reporter.write_result({"exit_code": 0})
        print("\n\033[1;32m全部顺序与不变量断言通过。\033[0m")
        print(f"证据目录: {run_dir}")
        print("关键审计号码:")
        for no in sorted(expected_audits):
            print(f"  - {no}")
        return 0

    except DemoFailure as exc:
        reporter.write_result({"exit_code": 1, "fatal_error": str(exc)})
        print(f"\n\033[1;31m模拟失败: {exc}\033[0m", file=sys.stderr)
        return 1
    except Exception as exc:  # noqa: BLE001
        reporter.write_result({"exit_code": 2, "fatal_error": repr(exc)})
        import traceback
        traceback.print_exc()
        return 2
    finally:
        for link in links.values():
            try:
                link.receiver.terminate()
            except Exception:  # noqa: BLE001
                pass
            try:
                link.gate.terminate()
            except Exception:  # noqa: BLE001
                pass
        service.stop()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Mall broadcast ordered simulation")
    parser.add_argument("--run-dir", default=None, help="Override run directory")
    return parser.parse_args()


if __name__ == "__main__":
    raise SystemExit(run_demo(parse_args()))
