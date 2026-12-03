#!/usr/bin/env python3
"""HTTP example for advertising-contract billing.

Run:
    python3 -I billing_demo.py

The script starts the existing store service (the same SQLite/HTTP process
that keeps notices, trial permits, audits and slot bookings) and drives the
new contract-billing endpoints over real loopback HTTP.

The headline scenario is the disconnected-receiver case from the brief:

1. A receiver whose link is down starts a contracted play first, but its
   completion report only arrives *after* finance has issued the first bill.
2. The first bill therefore pays another booking for the single paid slot of
   the contract (cap = 1).
3. When the late report is finally accepted, recomputation moves the paid
   slot to the earlier play's booking: the next bill lists the reversal of
   the old line and the new charge explicitly.
4. A false-report exclusion then reshuffles the slot again, and an audit swap
   on the same (booking, zone, minute) produces a bill whose total nets to
   zero while still listing both lines.

It also covers contract validation, permit-to-booking binding and the
half-open server-minute check, unbound/interrupted plays never being billed,
finance idempotency (same request id returns the first result; different
parameters are rejected), concurrent report/exclusion/bill requests, audit
evidence lookup and service-restart persistence.
"""

from __future__ import annotations

import json
import sys
import threading
import time
import uuid
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

from protocol import atomic_write_json, hash_object  # noqa: E402
from simulate import ServiceError, ServiceProcess, free_port  # noqa: E402

ROOT = Path(__file__).resolve().parent
RUN_DIR = ROOT / "run" / "billing-demo"

SHOP1 = "holder-shop-1"
SHOP2 = "holder-shop-2"
SHOP3 = "holder-shop-3"
PAYER = "advertiser-acme"


class CheckFailure(RuntimeError):
    pass


class Checker:
    def __init__(self) -> None:
        self.checks: list[dict[str, Any]] = []
        self.evidence: dict[str, Any] = {}

    def step(self, title: str) -> None:
        print(f"\n\033[1;36m=== {title} ===\033[0m", flush=True)

    def info(self, message: str) -> None:
        print(f"  · {message}", flush=True)

    def check(self, name: str, condition: bool, detail: Any = "") -> None:
        record = {"name": name, "ok": bool(condition),
                  "detail": detail if isinstance(detail, (str, int, float, bool, type(None)))
                  else json.dumps(detail, ensure_ascii=False)}
        self.checks.append(record)
        mark = "\033[1;32mPASS\033[0m" if condition else "\033[1;31mFAIL\033[0m"
        print(f"  [{mark}] {name}" + (f" — {detail}" if detail else ""), flush=True)
        if not condition:
            raise CheckFailure(f"断言失败: {name} ({detail})")

    def save(self, key: str, value: Any) -> None:
        self.evidence[key] = value


def expect_error(fn, code: str) -> ServiceError:
    try:
        fn()
    except ServiceError as exc:
        assert exc.code == code, f"期望错误 {code}，实际 {exc.code}: {exc.message}"
        return exc
    raise CheckFailure(f"期望错误 {code} 但请求成功")


def op_id(tag: str) -> str:
    return f"OP-{tag}-{uuid.uuid4().hex[:8]}"


def run() -> int:
    import shutil
    if RUN_DIR.exists():
        shutil.rmtree(RUN_DIR)
    RUN_DIR.mkdir(parents=True)

    checker = Checker()
    port = free_port()
    admin_token = "billing-demo-admin-" + uuid.uuid4().hex
    zone_tokens = {z: f"token-{z}" for z in ("zone-a", "zone-b", "zone-c")}
    service = ServiceProcess(RUN_DIR, port, admin_token, zone_tokens)
    client = service.start()
    m0 = int(time.time() // 60)
    # Every real start in this demo lands inside this generous window.
    win = [m0 - 2, m0 + 120]
    try:
        # -------------------------------------------------------- phase 1
        checker.step("1. 登记通知、互不重叠的初始时段与已确认订位")
        notice = client.post("/admin/notices", {
            "title": "夏季促销口播", "text": "夏季促销全场五折，欢迎到店咨询",
            "zones": ["zone-a", "zone-b", "zone-c"],
        })["notice"]
        other_notice = client.post("/admin/notices", {
            "title": "另一条通知", "text": "完全无关的通知文本",
            "zones": ["zone-a"],
        })["notice"]

        def root(holder: str, zone: str, start: int, end: int) -> str:
            return client.post("/admin/slots/initial", {
                "operation_id": op_id("INIT"),
                "holder": holder, "holder_name": holder,
                "segments": [{"zone_id": zone, "start": start, "end": end}],
            })["grant"]["grant_id"]

        def booking(holder: str, zone: str, start: int, end: int) -> dict:
            bk = client.post("/admin/slots/bookings", {
                "operation_id": op_id("BK"), "holder": holder,
                "segments": [{"zone_id": zone, "start": start, "end": end}],
            })["booking"]
            confirmed = client.post(f"/admin/slots/bookings/{bk['booking_id']}/confirm",
                                    {"operation_id": op_id("CF")})["booking"]
            return confirmed

        root(SHOP1, "zone-a", *win)
        root(SHOP2, "zone-b", *win)
        root(SHOP3, "zone-c", *win)
        b1 = booking(SHOP1, "zone-a", *win)          # 单价 100 分
        b2 = booking(SHOP2, "zone-b", *win)          # 单价 200 分
        b4 = booking(SHOP3, "zone-c", *win)          # 已确认但不进合同
        # A booking whose window is entirely in the past, for the minute check.
        root(SHOP3, "zone-c", m0 - 200, m0 - 190)
        b3 = booking(SHOP3, "zone-c", m0 - 200, m0 - 190)
        # A still-held booking may not enter a contract.  Give it its own
        # disjoint allotment so nothing else occupies those minutes.
        root(SHOP3, "zone-c", m0 + 200, m0 + 210)
        held = client.post("/admin/slots/bookings", {
            "operation_id": op_id("HELD"), "holder": SHOP3,
            "segments": [{"zone_id": "zone-c", "start": m0 + 200, "end": m0 + 201}],
        })["booking"]
        statuses = [b1["status"], b2["status"], b4["status"], held["status"]]
        checker.check("三笔确认订位与一笔 held 订位就绪",
                      statuses == ["confirmed", "confirmed", "confirmed", "held"],
                      {"statuses": statuses})
        checker.save("bookings", {"b1": b1["booking_id"], "b2": b2["booking_id"],
                                  "b3": b3["booking_id"], "b4": b4["booking_id"]})

        # -------------------------------------------------------- phase 2
        checker.step("2. 运营登记投放合同：付款方/通知/订位单价/合同总限额，条款固定")
        bad_held = expect_error(lambda: client.post("/admin/contracts", {
            "operation_id": op_id("CBAD"), "notice_id": notice["id"], "payer": PAYER,
            "max_paid_count": 1,
            "bookings": [{"booking_id": held["booking_id"], "unit_price_cents": 100}],
        }), "BOOKING_NOT_CONFIRMED")
        checker.check("未确认订位不能登记进合同", bad_held.code == "BOOKING_NOT_CONFIRMED")

        bad_price = expect_error(lambda: client.post("/admin/contracts", {
            "operation_id": op_id("CBAD2"), "notice_id": notice["id"], "payer": PAYER,
            "max_paid_count": 1,
            "bookings": [{"booking_id": b1["booking_id"], "unit_price_cents": 0}],
        }), "INVALID_AMOUNT")
        checker.check("单价必须是正整数分", bad_price.code == "INVALID_AMOUNT")

        contract_body = {
            "operation_id": "OP-CONTRACT-1",
            "notice_id": notice["id"], "payer": PAYER,
            "max_paid_count": 1,
            "bookings": [
                {"booking_id": b2["booking_id"], "unit_price_cents": 200},
                {"booking_id": b1["booking_id"], "unit_price_cents": 100},
            ],
            "note": "夏促合同，全合同最多付费 1 次",
        }
        contract = client.post("/admin/contracts", contract_body)["contract"]
        checker.check("合同建立，限额 1 次，含两笔订位且收款方为订位持有人",
                      contract["max_paid_count"] == 1
                      and {b["booking_id"] for b in contract["bookings"]}
                      == {b1["booking_id"], b2["booking_id"]}
                      and {b["payee"] for b in contract["bookings"]} == {SHOP1, SHOP2})

        # Redelivery with the booking list in another order is the same request.
        again = client.post("/admin/contracts", {
            **contract_body,
            "bookings": list(reversed(contract_body["bookings"])),
        })
        checker.check("合同登记同编号同内容（顺序无关）重送返回原合同",
                      again.get("idempotent") and again["contract"]["contract_id"]
                      == contract["contract_id"])
        conflict = expect_error(lambda: client.post("/admin/contracts", {
            **contract_body, "max_paid_count": 2,
        }), "OPERATION_ID_CONFLICT")
        checker.check("异参复用同一业务请求号被拒绝", conflict.code == "OPERATION_ID_CONFLICT")

        dup = expect_error(lambda: client.post("/admin/contracts", {
            "operation_id": op_id("CDUP"), "notice_id": notice["id"], "payer": PAYER,
            "max_paid_count": 1,
            "bookings": [{"booking_id": b1["booking_id"], "unit_price_cents": 100}],
        }), "BOOKING_ALREADY_CONTRACTED")
        checker.check("订位只能归一份合同", dup.code == "BOOKING_ALREADY_CONTRACTED")

        # A separate contract for the past-window booking, used to prove the
        # server-side half-open minute check at start acceptance.
        contract_past = client.post("/admin/contracts", {
            "operation_id": op_id("CPAST"), "notice_id": notice["id"], "payer": PAYER,
            "max_paid_count": 1,
            "bookings": [{"booking_id": b3["booking_id"], "unit_price_cents": 90}],
        })["contract"]
        checker.check("过期窗口订位可单独登记进合同",
                      contract_past["bookings"][0]["booking_id"] == b3["booking_id"])
        checker.save("contract_id", contract["contract_id"])

        # -------------------------------------------------------- phase 3
        checker.step("3. 播放许可在签发时绑定订位；未绑定试播与非法绑定校验")
        wrong_zone = expect_error(lambda: client.post(
            f"/admin/notices/{notice['id']}/permits",
            {"zones": ["zone-b"], "play_seconds": 0.1, "booking_id": b1["booking_id"]}
        ), "BOOKING_ZONE_NOT_COVERED")
        checker.check("订位不覆盖的分区不能绑定许可",
                      wrong_zone.code == "BOOKING_ZONE_NOT_COVERED")
        not_contracted = expect_error(lambda: client.post(
            f"/admin/notices/{notice['id']}/permits",
            {"zones": ["zone-c"], "play_seconds": 0.1, "booking_id": b4["booking_id"]}
        ), "BOOKING_NOT_CONTRACTED")
        checker.check("未进合同的确认订位不能绑定计费许可",
                      not_contracted.code == "BOOKING_NOT_CONTRACTED")
        notice_mismatch = expect_error(lambda: client.post(
            f"/admin/notices/{other_notice['id']}/permits",
            {"zones": ["zone-a"], "play_seconds": 0.1, "booking_id": b1["booking_id"]}
        ), "BOOKING_CONTRACT_NOTICE_MISMATCH")
        checker.check("订位所属合同不是为该通知登记时拒绝绑定",
                      notice_mismatch.code == "BOOKING_CONTRACT_NOTICE_MISMATCH")

        def bound_permit(booking_id: str, zone: str) -> dict:
            return client.post(f"/admin/notices/{notice['id']}/permits", {
                "zones": [zone], "play_seconds": 0.1, "booking_id": booking_id,
            })["permits"][0]["license"]

        p_early = bound_permit(b2["booking_id"], "zone-b")
        p_one = bound_permit(b1["booking_id"], "zone-a")
        p_interrupt = bound_permit(b1["booking_id"], "zone-a")
        p_swap_a = bound_permit(b1["booking_id"], "zone-a")
        p_swap_b = bound_permit(b1["booking_id"], "zone-a")
        checker.check("绑定许可回传 booking_id",
                      p_early["booking_id"] == b2["booking_id"]
                      and p_one["booking_id"] == b1["booking_id"])

        unbound = client.post(f"/admin/notices/{notice['id']}/permits", {
            "zones": ["zone-a"], "play_seconds": 0.1,
        })["permits"][0]["license"]
        checker.check("未绑定订位的试播许可照常签发", unbound["booking_id"] is None)

        past_permit = bound_permit(b3["booking_id"], "zone-c")
        outside = expect_error(lambda: client.post(
            "/v1/receiver/start",
            {"license_token": past_permit["license_token"]},
            token=zone_tokens["zone-c"],
        ), "OUTSIDE_BOOKED_SLOT")
        checker.check("服务端受理分钟不在订位半开区间内时开播被拒",
                      outside.code == "OUTSIDE_BOOKED_SLOT"
                      and not (m0 - 200 <= outside.payload["error"]["server_minute"] < m0 - 190))

        # -------------------------------------------------------- phase 4
        checker.step("4. 现场播放：先开播的乙区播放断联未回报，甲区播放先取得审计")

        def start(license_obj: dict, zone: str) -> dict:
            return client.post("/v1/receiver/start",
                               {"license_token": license_obj["license_token"]},
                               token=zone_tokens[zone])["session"]

        def report(session: dict, zone: str, outcome: str = "completed") -> dict:
            fact = {
                "schema": "mall-receiver-playback-fact/v1",
                "fact_id": "FACT-DEMO-" + uuid.uuid4().hex,
                "kind": "playback", "zone_id": zone,
                "session_id": session["session_id"], "notice_id": notice["id"],
                "text_sha256": notice["text_sha256"], "outcome": outcome,
                "played_seconds": 0.1,
            }
            fact["fact_sha256"] = hash_object(fact)
            return client.post(
                f"/v1/receiver/sessions/{session['session_id']}/report",
                {"outcome": outcome, "fact_id": fact["fact_id"],
                 "fact_sha256": fact["fact_sha256"], "fact": fact},
                token=zone_tokens[zone])["audit"]

        # The play that will report late is started FIRST, so its server start
        # time is earlier once its audit finally arrives.
        s_early = start(p_early, "zone-b")
        checker.info(f"乙区断联播放已开播（会话 {s_early['session_id']}），暂不回报")
        time.sleep(0.05)
        s_one = start(p_one, "zone-a")
        a1 = report(s_one, "zone-a")
        checker.save("audit_a1", a1["audit_no"])
        checker.check("甲区播放完成并取得稳定审计号", a1["audit_no"].startswith("AUD-"))

        s_interrupt = start(p_interrupt, "zone-a")
        a_interrupted = report(s_interrupt, "zone-a", outcome="interrupted")
        s_unbound = start(unbound, "zone-a")
        a_unbound = report(s_unbound, "zone-a")
        checker.check("中断播放与未绑定试播都取得了原始审计（但不得计入结算）",
                      a_interrupted["outcome"] == "interrupted"
                      and a_unbound["audit_no"].startswith("AUD-"))

        ws = client.get("/admin/settlement/workspace")
        due_now = [(d["booking_id"], d["audit_no"]) for d in ws["current_due"]]
        checker.check("当前应结只有甲区一笔；中断/未绑定/未回报均不计费",
                      due_now == [(b1["booking_id"], a1["audit_no"])], due_now)

        # -------------------------------------------------------- phase 5
        checker.step("5. 财务确认第一单：只结甲区订位 100 分")
        bill1 = client.post("/admin/settlement/bills",
                            {"operation_id": "OP-BILL-1", "note": "首次出账"})["bill"]
        checker.check("账单 1 含一条 +100 分补记，付款方/收款方/订位/分区/分钟/审计齐全",
                      bill1["total_amount_cents"] == 100 and len(bill1["lines"]) == 1
                      and bill1["lines"][0]["kind"] == "charge"
                      and bill1["lines"][0]["amount_cents"] == 100
                      and bill1["lines"][0]["payer"] == PAYER
                      and bill1["lines"][0]["payee"] == SHOP1
                      and bill1["lines"][0]["booking_id"] == b1["booking_id"]
                      and bill1["lines"][0]["zone_id"] == "zone-a"
                      and bill1["lines"][0]["audit_no"] == a1["audit_no"],
                      json.dumps(bill1["lines"], ensure_ascii=False))
        bill1_snapshot = json.dumps(bill1, ensure_ascii=False, sort_keys=True)

        empty = client.post("/admin/settlement/bills",
                            {"operation_id": op_id("EMPTY"), "note": "无差额试探"})
        checker.check("没有差额时不生成新账单",
                      empty["created"] is False and empty["bill"] is None
                      and len(client.get("/admin/settlement/bills")["bills"]) == 1)

        # -------------------------------------------------------- phase 6
        checker.step("6. 迟到回报到达：付费名额移交给乙区订位，下一单冲回+补记")
        a_late = report(s_early, "zone-b")
        checker.save("audit_late", a_late["audit_no"])
        ws = client.get("/admin/settlement/workspace")
        due_ids = [d["audit_no"] for d in ws["current_due"]]
        checker.check("重算后应结只剩更早开播的乙区播放（合同限额 1）",
                      due_ids == [a_late["audit_no"]]
                      and ws["current_due"][0]["booking_id"] == b2["booking_id"],
                      {"due": due_ids})
        kinds = [(l["kind"], l["amount_cents"], l["booking_id"])
                 for l in ws["pending_delta"]]
        checker.check("待补差额为冲回甲区 -100、补记乙区 +200",
                      kinds == [("reversal", -100, b1["booking_id"]),
                                ("charge", 200, b2["booking_id"])], kinds)

        bill2 = client.post("/admin/settlement/bills",
                            {"operation_id": "OP-BILL-2", "note": "迟到回报补差"})["bill"]
        checker.check("账单 2 明确列出冲回与补记两行，合计 +100 分",
                      bill2["total_amount_cents"] == 100 and len(bill2["lines"]) == 2
                      and [l["kind"] for l in bill2["lines"]] == ["reversal", "charge"],
                      json.dumps(bill2["lines"], ensure_ascii=False))

        # Bill 1 is an immutable snapshot even though its line was reversed.
        bill1_refetched = client.get(
            f"/admin/settlement/bills/{bill1['bill_id']}")["bill"]
        checker.check("已出账单按编号重查内容保持原样",
                      json.dumps(bill1_refetched, ensure_ascii=False, sort_keys=True)
                      == bill1_snapshot)

        evidence = client.get(f"/admin/audits/{a1['audit_no']}")
        checker.check("每笔款可查现场凭证：审计号反查审计、会话、订位/合同与账单行",
                      evidence["audit"]["audit_no"] == a1["audit_no"]
                      and evidence["bound_booking_id"] == b1["booking_id"]
                      and evidence["contract"]["contract_id"] == contract["contract_id"]
                      and {r["bill_id"] for r in evidence["bill_lines"]}
                      == {bill1["bill_id"], bill2["bill_id"]})

        # -------------------------------------------------------- phase 7
        checker.step("7. 误报排除：原始审计保留，付费名额再次移回甲区")
        bad_exclude = expect_error(lambda: client.post(
            f"/admin/audits/{a_late['audit_no']}/exclude",
            {"operation_id": op_id("NOPE"), "reason": ""},
        ), "INVALID_FIELD")
        checker.check("排除必须给出原因", bad_exclude.code == "INVALID_FIELD")
        exc1 = client.post(f"/admin/audits/{a_late['audit_no']}/exclude",
                           {"operation_id": "OP-EX-1", "reason": "现场核查为误报"})
        checker.check("误报排除受理且明确原始审计仍可查",
                      exc1["exclusion"]["audit_no"] == a_late["audit_no"]
                      and exc1["audit_still_available"] is True)
        again_ex = client.post(f"/admin/audits/{a_late['audit_no']}/exclude",
                               {"operation_id": "OP-EX-1", "reason": "现场核查为误报"})
        checker.check("排除操作同编号同内容重送返回首次结果",
                      again_ex.get("idempotent")
                      and again_ex["exclusion"]["operation_id"] == "OP-EX-1")
        expect_error(lambda: client.post(
            f"/admin/audits/{a_late['audit_no']}/exclude",
            {"operation_id": "OP-EX-1", "reason": "换个原因"},
        ), "OPERATION_ID_CONFLICT")
        expect_error(lambda: client.post(
            f"/admin/audits/{a_late['audit_no']}/exclude",
            {"operation_id": op_id("EX2"), "reason": "再排一次"},
        ), "AUDIT_ALREADY_EXCLUDED")
        checker.info("异参复用拒绝；同一审计重复排除拒绝")

        ev_excluded = client.get(f"/admin/audits/{a_late['audit_no']}")
        checker.check("被排除的原始播放审计仍可查询并带排除标记",
                      ev_excluded["excluded"] is True
                      and ev_excluded["audit"]["outcome"] == "completed"
                      and ev_excluded["exclusion"]["reason"] == "现场核查为误报")

        ws = client.get("/admin/settlement/workspace")
        checker.check("乙区播放被排除后，甲区播放重新成为唯一应结",
                      [d["audit_no"] for d in ws["current_due"]] == [a1["audit_no"]])
        bill3 = client.post("/admin/settlement/bills",
                            {"operation_id": "OP-BILL-3", "note": "误报排除补差"})["bill"]
        # Lines are ordered by (zone, minute, booking, kind); verify content,
        # not the line positions.
        bill3_entries = sorted((l["kind"], l["amount_cents"]) for l in bill3["lines"])
        checker.check("账单 3 冲回乙区 -200、补回甲区 +100，合计 -100",
                      bill3_entries == [("charge", 100), ("reversal", -200)]
                      and bill3["total_amount_cents"] == -100,
                      json.dumps(bill3["lines"], ensure_ascii=False))

        # -------------------------------------------------------- phase 8
        checker.step("8. 同一订位/分区/分钟换审计：净额为 0 也照样列出两行")
        s_swap_a = start(p_swap_a, "zone-a")
        time.sleep(0.05)
        s_swap_b = start(p_swap_b, "zone-a")
        a_swap_a = report(s_swap_a, "zone-a")
        a_swap_b = report(s_swap_b, "zone-a")
        same_slot = (s_swap_a["booking_id"] == s_swap_b["booking_id"]
                     and s_swap_a["zone_id"] == s_swap_b["zone_id"]
                     and s_swap_a["slot_minute"] == s_swap_b["slot_minute"])
        checker.check("两场播放落在同一订位/分区/分钟，最早一场胜出",
                      same_slot and a_swap_a["audit_no"] != a_swap_b["audit_no"])
        ws = client.get("/admin/settlement/workspace")
        checker.check("限额仍被更早的甲区审计 A1 占用，新播放暂不付费",
                      [d["audit_no"] for d in ws["current_due"]] == [a1["audit_no"]])

        client.post(f"/admin/audits/{a1['audit_no']}/exclude",
                    {"operation_id": "OP-EX-2", "reason": "复核发现首笔亦为误报"})
        ws = client.get("/admin/settlement/workspace")
        winner = next(d for d in ws["current_due"]
                      if d["booking_id"] == b1["booking_id"]
                      and d["minute"] == s_swap_a["slot_minute"])
        checker.check("A1 被排除后，同槽位最早的新审计 A-swap-a 入选",
                      winner["audit_no"] == a_swap_a["audit_no"])
        bill4 = client.post("/admin/settlement/bills",
                            {"operation_id": "OP-BILL-4", "note": "排除后换审计"})["bill"]
        checker.check("账单 4 冲回 A1 与补记 A-swap-a 金额相抵，总额 0 仍列两行",
                      bill4["total_amount_cents"] == 0
                      and [(l["kind"], l["audit_no"], l["amount_cents"]) for l in bill4["lines"]]
                      == [("reversal", a1["audit_no"], -100),
                          ("charge", a_swap_a["audit_no"], 100)],
                      json.dumps(bill4["lines"], ensure_ascii=False))

        client.post(f"/admin/audits/{a_swap_a['audit_no']}/exclude",
                    {"operation_id": "OP-EX-3", "reason": "同槽位最早一场复核误报"})
        bill5 = client.post("/admin/settlement/bills",
                            {"operation_id": "OP-BILL-5", "note": "同槽位换下一场"})["bill"]
        checker.check("账单 5 在同一槽位换成 A-swap-b，依旧两行、总额 0",
                      bill5["total_amount_cents"] == 0
                      and [l["audit_no"] for l in bill5["lines"]]
                      == [a_swap_a["audit_no"], a_swap_b["audit_no"]]
                      and {l["kind"] for l in bill5["lines"]} == {"reversal", "charge"})

        # -------------------------------------------------------- phase 9
        checker.step("9. 并发：迟到回报、误报排除与出账按一次受理先后关系解释")
        # One more offline play to report during the concurrent window.
        p_late2 = bound_permit(b2["booking_id"], "zone-b")
        s_late2 = start(p_late2, "zone-b")
        barrier = threading.Barrier(4)
        errors: list[str] = []

        def concurrent_report() -> None:
            try:
                barrier.wait()
                report(s_late2, "zone-b")
            except ServiceError as exc:
                errors.append(("report", exc.code))

        def concurrent_exclude() -> None:
            try:
                barrier.wait()
                client.post(f"/admin/audits/{a_swap_b['audit_no']}/exclude",
                            {"operation_id": "OP-EX-PAR", "reason": "并发窗口排除"})
            except ServiceError as exc:
                errors.append(("exclude", exc.code))

        def concurrent_bill(tag: str) -> None:
            try:
                barrier.wait()
                client.post("/admin/settlement/bills",
                            {"operation_id": f"OP-BILL-PAR-{tag}", "note": "并发出账"})
            except ServiceError as exc:
                errors.append((f"bill-{tag}", exc.code))

        threads = [
            threading.Thread(target=concurrent_report),
            threading.Thread(target=concurrent_exclude),
            threading.Thread(target=concurrent_bill, args=("A",)),
            threading.Thread(target=concurrent_bill, args=("B",)),
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        checker.check("并发写无服务级错误（全部可按某个串行顺序解释）",
                      all(code not in {"INTERNAL", "HTTP_500"} for _, code in errors),
                      {"errors": errors})

        # Settle whatever delta remains and check the posted net state equals
        # the freshly recomputed due set exactly.
        final_bill = client.post("/admin/settlement/bills",
                                 {"operation_id": "OP-BILL-FINAL", "note": "并发后结清"})
        ws = client.get("/admin/settlement/workspace")
        due_keys = {(d["booking_id"], d["zone_id"], d["minute"], d["audit_no"])
                    for d in ws["current_due"]}
        posted_keys = {(p["booking_id"], p["zone_id"], p["minute"], p["audit_no"])
                       for p in ws["posted"]}
        checker.check("全部入账后已入账明细与当前应结完全一致，无待补差额",
                      due_keys == posted_keys and ws["pending_delta"] == []
                      and ws["totals"]["delta_cents"] == 0,
                      {"due": sorted(due_keys), "posted": sorted(posted_keys),
                       "final_bill_created": final_bill["created"]})

        # -------------------------------------------------------- phase 10
        checker.step("10. 服务重启后仍可查询、重放请求号并继续补差")
        client = service.restart()
        client.wait_health()
        bills_after = client.get("/admin/settlement/bills")["bills"]
        checker.check("重启后全部账单快照仍在且编号连续",
                      [b["seq"] for b in bills_after] == list(range(1, len(bills_after) + 1))
                      and bills_after[0]["lines"] == bill1_refetched["lines"])
        contract_after = client.get(
            f"/admin/contracts/{contract['contract_id']}")["contract"]
        checker.check("重启后合同条款固定不变",
                      contract_after["max_paid_count"] == 1
                      and len(contract_after["bookings"]) == 2)
        replay = client.post("/admin/settlement/bills",
                             {"operation_id": "OP-BILL-1", "note": "首次出账"})
        checker.check("重启后重送旧业务请求号返回首次办理结果",
                      replay.get("idempotent")
                      and replay["bill"]["bill_id"] == bill1["bill_id"])
        ws = client.get("/admin/settlement/workspace")
        checker.check("重启后待补差额仍为零，差额计算可继续运行",
                      ws["pending_delta"] == [])

        # -------------------------------------------------------- phase 11
        checker.step("11. 总览与请求审计保留完整入口")
        overview = client.get("/admin/overview")
        checker.check("总览包含合同、排除记录与账单",
                      overview["ad_contracts"] and overview["audit_exclusions"]
                      and overview["bills"]
                      and any(g.get("booking_id") for g in overview["grants"]))
        request_log = client.get("/admin/request-log")
        paths = {r["path"] for r in request_log["requests"]}
        checker.check("HTTP 请求审计记录了合同/结算接口调用",
                      "/admin/contracts" in paths
                      and "/admin/settlement/workspace" in paths
                      and "/admin/settlement/bills" in paths)
        checker.save("bill_count", len(bills_after))

        passed = sum(1 for c in checker.checks if c["ok"])
        result = {
            "run_dir": str(RUN_DIR),
            "finished_at": time.time(),
            "total_checks": len(checker.checks),
            "passed": passed,
            "failed": len(checker.checks) - passed,
            "checks": checker.checks,
            "evidence": checker.evidence,
        }
        atomic_write_json(RUN_DIR / "billing-demo-result.json", result, mode=0o644)
        print(f"\nRESULT {result['failed']} {result['total_checks']} {passed} {result['failed']}")
        if result["failed"] == 0:
            print("全部广告合同结账断言通过。")
        return 0 if result["failed"] == 0 else 1
    finally:
        service.stop()


if __name__ == "__main__":
    raise SystemExit(run())
