#!/usr/bin/env python3
"""Per-receiver TCP link gate used by the simulation.

The receiver only knows this gate's address.  ``down`` closes the listening
socket and active links, so a disconnected receiver cannot reach the service
through its configured endpoint.  ``up`` rebinds the same loopback port.
"""

from __future__ import annotations

import argparse
import json
import socket
import threading
import time
from typing import Any


def emit(message: dict[str, Any]) -> None:
    print(json.dumps(message, ensure_ascii=False), flush=True)


class LinkGate:
    def __init__(self, listen_host: str, listen_port: int, target_host: str, target_port: int):
        self.listen_host = listen_host
        self.listen_port = listen_port
        self.target_host = target_host
        self.target_port = target_port
        self.enabled = True
        self.lock = threading.RLock()
        self.server: socket.socket | None = None
        self.accept_thread: threading.Thread | None = None
        self.client_sockets: set[socket.socket] = set()
        self._start_listener()

    def _make_listener(self) -> socket.socket:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((self.listen_host, self.listen_port))
        sock.listen(16)
        sock.settimeout(0.25)
        return sock

    def _start_listener(self) -> None:
        with self.lock:
            self.server = self._make_listener()
            self.listen_port = self.server.getsockname()[1]
            self.enabled = True
            self.accept_thread = threading.Thread(target=self._accept_loop, name="gate-accept", daemon=True)
            self.accept_thread.start()

    def _accept_loop(self) -> None:
        while True:
            with self.lock:
                server = self.server
                enabled = self.enabled
            if server is None:
                return
            try:
                client, _addr = server.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            if not enabled:
                try:
                    client.close()
                except OSError:
                    pass
                continue
            client.settimeout(None)
            with self.lock:
                self.client_sockets.add(client)
            threading.Thread(target=self._pipe_connection, args=(client,), daemon=True).start()

    def _pipe_connection(self, client: socket.socket) -> None:
        upstream: socket.socket | None = None
        try:
            upstream = socket.create_connection((self.target_host, self.target_port), timeout=2.0)
            upstream.settimeout(None)
            t1 = threading.Thread(target=self._pipe, args=(client, upstream), daemon=True)
            t2 = threading.Thread(target=self._pipe, args=(upstream, client), daemon=True)
            t1.start()
            t2.start()
            t1.join()
            t2.join()
        except OSError:
            pass
        finally:
            for sock in (client, upstream):
                if sock is not None:
                    try:
                        sock.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
                    try:
                        sock.close()
                    except OSError:
                        pass
            with self.lock:
                self.client_sockets.discard(client)

    @staticmethod
    def _pipe(src: socket.socket, dst: socket.socket) -> None:
        try:
            while True:
                data = src.recv(65536)
                if not data:
                    break
                dst.sendall(data)
        except OSError:
            pass
        finally:
            try:
                dst.shutdown(socket.SHUT_WR)
            except OSError:
                pass

    def down(self) -> dict[str, Any]:
        with self.lock:
            self.enabled = False
            server = self.server
            self.server = None
            if server is not None:
                try:
                    server.close()
                except OSError:
                    pass
            for client in list(self.client_sockets):
                try:
                    client.close()
                except OSError:
                    pass
        # Give accept/pipe threads a moment to observe closure.
        time.sleep(0.08)
        return {"ok": True, "state": "down", "listen_port": self.listen_port}

    def up(self) -> dict[str, Any]:
        with self.lock:
            if self.server is None:
                self._start_listener()
        time.sleep(0.08)
        return {"ok": True, "state": "up", "listen_port": self.listen_port}

    def status(self) -> dict[str, Any]:
        with self.lock:
            return {"ok": True, "state": "up" if self.enabled and self.server else "down",
                    "listen_host": self.listen_host, "listen_port": self.listen_port,
                    "target": f"{self.target_host}:{self.target_port}",
                    "active_clients": len(self.client_sockets)}

    def serve_controls(self) -> None:
        emit({"type": "gate_ready", "state": "up", "port": self.listen_port,
              "target": f"{self.target_host}:{self.target_port}"})
        for line in sys_stdin_lines():
            line = line.strip()
            if not line:
                continue
            try:
                msg = json.loads(line)
                cid = msg.get("id")
                cmd = msg.get("cmd")
                if cmd == "down":
                    result = self.down()
                elif cmd == "up":
                    result = self.up()
                elif cmd == "status":
                    result = self.status()
                elif cmd == "shutdown":
                    emit({"type": "gate_response", "id": cid, "ok": True, "result": {"state": "stopping"}})
                    self.down()
                    return
                else:
                    result = {"ok": False, "error": {"code": "UNKNOWN_GATE_CMD", "message": cmd}}
                emit({"type": "gate_response", "id": cid, **result})
            except Exception as exc:  # noqa: BLE001
                emit({"type": "gate_response", "id": locals().get("cid"), "ok": False,
                      "error": {"code": "GATE_ERROR", "message": str(exc)}})


def sys_stdin_lines():
    import sys

    for line in sys.stdin:
        yield line


def main() -> int:
    parser = argparse.ArgumentParser(description="Simulation link gate")
    parser.add_argument("--listen-host", default="127.0.0.1")
    parser.add_argument("--listen-port", type=int, required=True)
    parser.add_argument("--target-host", default="127.0.0.1")
    parser.add_argument("--target-port", type=int, required=True)
    args = parser.parse_args()
    gate = LinkGate(args.listen_host, args.listen_port, args.target_host, args.target_port)
    try:
        gate.serve_controls()
    except KeyboardInterrupt:
        gate.down()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
