#!/usr/bin/env python3
"""HTTP example for batch slot rescheduling of confirmed bookings.

Run:
    python3 -I reschedule_demo.py

The script starts the existing store service (the same SQLite/HTTP process
that keeps notices, permits, audits, slot bookings and contract billing) and
drives the new reschedule endpoints over real loopback HTTP.  It covers:

* two confirmed bookings exchanging their slots in ONE atomic batch while
  booking ids, holders and contract terms are preserved;
* every whole-batch rejection rule (past minutes, minute mismatch, held-booking
  conflicts, missing entitlement, duplicate booking, non-confirmed booking,
  idempotency reuse);
* original vs current schedule and the append-only reschedule history;
* inventory and holder queries following the *current* occupancy, including a
  brand-new booking placed onto minutes freed by a reschedule;
* the headline playback-license rule demonstrated with REAL receiver start
  calls and the server-side acceptance minute:
    - a permit issued before the moves keeps working on minutes that remained
      continuously part of the booking;
    - minutes moved away and later scheduled back do NOT revive the old permit
      (OUTSIDE_BOOKED_SLOT) and require a newly issued permit;
    - previously accepted plays still report and enter the original
      settlement flow against the original booking and contract;
    - unbound trial playback keeps working as before;
* concurrent batches linearising into one legal serial order, service restart
  persistence and idempotent operation-id replay.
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
import intervals as iv  # noqa: E402

ROOT = Path(__file__).resolve().parent
RUN_DIR = ROOT / "run" / "reschedule-demo"

SHOP1 = "holder-shop-1"
SHOP2 = "holder-shop-2"
PAYER = "advertiser-acme"
ZONE = "zone-a"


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
    admin_token = "reschedule-demo-admin-" + uuid.uuid4().hex
    zone_tokens = {z: f"token-{z}" for z in ("zone-a", "zone-b", "zone-c")}
    service = ServiceProcess(RUN_DIR, port, admin_token, zone_tokens)
    client = service.start()
    m0 = int(time.time() // 60)
    try:
        # -------------------------------------------------------- phase 1
        checker.step("1. 登记通知、初始时段、确认订位与投放合同")
        notice = client.post("/admin/notices", {
            "title": "临时换档促销口播", "text": "限时活动口播文案，以门店排期为准",
            "zones": ["zone-a"],
        })["notice"]

        # SHOP1 owns a wide future window in zone-a (all demo slots live here).
        client.post("/admin/slots/initial", {
            "operation_id": op_id("ROOT1"), "holder": SHOP1,
            "holder_name": "商户一",
            "segments": [{"zone_id": ZONE, "start": m0, "end": m0 + 90}],
        })
        # SHOP2's own disjoint window, used for the entitlement rejection.
        client.post("/admin/slots/initial", {
            "operation_id": op_id("ROOT2"), "holder": SHOP2,
            "holder_name": "商户二",
            "segments": [{"zone_id": ZONE, "start": m0 + 200, "end": m0 + 240}],
        })

        def confirmed_booking(holder: str, start: int, end: int) -> dict:
            bk = client.post("/admin/slots/bookings", {
                "operation_id": op_id("BK"), "holder": holder,
                "segments": [{"zone_id": ZONE, "start": start, "end": end}],
            })["booking"]
            client.post(f"/admin/slots/bookings/{bk['booking_id']}/confirm",
                        {"operation_id": op_id("CF")})
            return client.get(f"/admin/slots/bookings/{bk['booking_id']}")["booking"]

        # Two bookings that will swap slots, well clear of the live-minute band.
        b1 = confirmed_booking(SHOP1, m0 + 40, m0 + 50)
        b2 = confirmed_booking(SHOP1, m0 + 50, m0 + 60)
        # A held booking used to prove occupancy conflicts.
        held = client.post("/admin/slots/bookings", {
            "operation_id": op_id("HELD"), "holder": SHOP1,
            "segments": [{"zone_id": ZONE, "start": m0 + 60, "end": m0 + 62}],
        })["booking"]
        # SHOP2 booking inside its own allotment.
        b_other = confirmed_booking(SHOP2, m0 + 200, m0 + 210)
        # The booking used for the real playback move-away/move-back scenario.
        b3 = confirmed_booking(SHOP1, m0, m0 + 15)

        contract_swap = client.post("/admin/contracts", {
            "operation_id": op_id("CT1"), "notice_id": notice["id"], "payer": PAYER,
            "max_paid_count": 10,
            "bookings": [
                {"booking_id": b1["booking_id"], "unit_price_cents": 100},
                {"booking_id": b2["booking_id"], "unit_price_cents": 200},
            ],
        })["contract"]
        contract_play = client.post("/admin/contracts", {
            "operation_id": op_id("CT2"), "notice_id": notice["id"], "payer": PAYER,
            "max_paid_count": 10,
            "bookings": [{"booking_id": b3["booking_id"], "unit_price_cents": 150}],
        })["contract"]
        checker.check("两笔互换订位与开播订位各自登记进合同，条款固定",
                      contract_swap["contract_id"] != contract_play["contract_id"]
                      and {b["booking_id"] for b in contract_swap["bookings"]}
                      == {b1["booking_id"], b2["booking_id"]})
        checker.save("bookings", {k: v["booking_id"] for k, v in
                                  dict(b1=b1, b2=b2, b3=b3, held=held, b_other=b_other).items()})

        # -------------------------------------------------------- phase 2
        checker.step("2. 换档前：原排期、当前排期与库存查询一致")
        view1 = client.get(f"/admin/slots/bookings/{b1['booking_id']}/reschedules")
        checker.check("尚未换档时原排期等于当前排期且无换档记录",
                      view1["booking"]["original_segments"] == view1["booking"]["segments"]
                      and view1["reschedules"] == [])
        inv = client.get(f"/admin/slots/inventory?zone_id={ZONE}&start={m0 + 40}&end={m0 + 62}")
        occupying = {b["booking_id"]: b["window_segments"] for b in inv["occupying_bookings"]}
        checker.check("库存按当前占位列出三笔活动订位",
                      {b1["booking_id"], b2["booking_id"], held["booking_id"]} <= set(occupying),
                      sorted(occupying))

        # -------------------------------------------------------- phase 3
        checker.step("3. 整批拒绝规则：任一项不符整批不生效")
        expect_error(lambda: client.post("/admin/slots/reschedules", {
            "operation_id": op_id("PAST"),
            "items": [{
                # b3 covers [m0, m0+15) which includes the server's current
                # minute, so this remove is inside its schedule but not future.
                "booking_id": b3["booking_id"],
                "remove_segments": [{"zone_id": ZONE, "start": m0, "end": m0 + 5}],
                "insert_segments": [{"zone_id": ZONE, "start": m0 + 70, "end": m0 + 75}],
            }],
        }), "RESCHEDULE_PAST_SLOT")
        checker.info("触及服务端当前分钟及之前档期被拒")

        expect_error(lambda: client.post("/admin/slots/reschedules", {
            "operation_id": op_id("PAST2"),
            "items": [{
                "booking_id": b3["booking_id"],
                "remove_segments": [{"zone_id": ZONE, "start": m0 + 10, "end": m0 + 11}],
                # Insertion into a past/current minute is rejected as well.
                "insert_segments": [{"zone_id": ZONE, "start": m0, "end": m0 + 1}],
            }],
        }), "RESCHEDULE_PAST_SLOT")
        checker.info("补入侧触及当前分钟同样被拒")

        expect_error(lambda: client.post("/admin/slots/reschedules", {
            "operation_id": op_id("MIN"),
            "items": [{
                "booking_id": b1["booking_id"],
                "remove_segments": [{"zone_id": ZONE, "start": m0 + 40, "end": m0 + 50}],
                "insert_segments": [{"zone_id": ZONE, "start": m0 + 70, "end": m0 + 79}],
            }],
        }), "RESCHEDULE_MINUTES_MISMATCH")
        checker.info("移出与补入总分钟数不等被拒")

        conflict_err = expect_error(lambda: client.post("/admin/slots/reschedules", {
            "operation_id": op_id("CONF"),
            "items": [{
                "booking_id": b1["booking_id"],
                "remove_segments": [{"zone_id": ZONE, "start": m0 + 40, "end": m0 + 50}],
                # Held booking still occupies [m0+60, m0+62).
                "insert_segments": [{"zone_id": ZONE, "start": m0 + 60, "end": m0 + 70}],
            }],
        }), "RESCHEDULE_CONFLICT")
        checker.check("覆盖仍占用的 held 订位被整批拒绝并指出冲突方",
                      conflict_err.payload["error"]["conflicts"][0]["conflicts_with"]
                      == held["booking_id"])

        entitled_err = expect_error(lambda: client.post("/admin/slots/reschedules", {
            "operation_id": op_id("ENT"),
            "items": [{
                "booking_id": b_other["booking_id"],
                "remove_segments": [{"zone_id": ZONE, "start": m0 + 200, "end": m0 + 210}],
                # SHOP2 has no entitlement over SHOP1's allotment.
                "insert_segments": [{"zone_id": ZONE, "start": m0 + 70, "end": m0 + 80}],
            }],
        }), "RESCHEDULE_NOT_ENTITLED")
        checker.check("替换位置不在持有人权属内被拒",
                      entitled_err.payload["error"]["missing"] != [])

        expect_error(lambda: client.post("/admin/slots/reschedules", {
            "operation_id": op_id("DUP"),
            "items": [
                {"booking_id": b1["booking_id"],
                 "remove_segments": [{"zone_id": ZONE, "start": m0 + 40, "end": m0 + 45}],
                 "insert_segments": [{"zone_id": ZONE, "start": m0 + 70, "end": m0 + 75}]},
                {"booking_id": b1["booking_id"],
                 "remove_segments": [{"zone_id": ZONE, "start": m0 + 45, "end": m0 + 50}],
                 "insert_segments": [{"zone_id": ZONE, "start": m0 + 75, "end": m0 + 80}]},
            ],
        }), "RESCHEDULE_DUPLICATE_BOOKING")
        expect_error(lambda: client.post("/admin/slots/reschedules", {
            "operation_id": op_id("NOTCF"),
            "items": [{
                "booking_id": held["booking_id"],
                "remove_segments": [{"zone_id": ZONE, "start": m0 + 60, "end": m0 + 62}],
                "insert_segments": [{"zone_id": ZONE, "start": m0 + 70, "end": m0 + 72}],
            }],
        }), "BOOKING_NOT_RESCHEDULABLE")
        checker.info("同一批重复列同一订位、对 held 订位换档均被拒")

        # Rejections must not have changed any schedule or history.
        unchanged = client.get(f"/admin/slots/bookings/{b1['booking_id']}")["booking"]
        checker.check("被拒批次不留任何痕迹：当前排期与换档记录不变",
                      unchanged["segments"] == [{"zone_id": ZONE, "start": m0 + 40, "end": m0 + 50}]
                      and client.get("/admin/slots/reschedules")["reschedules"] == [])

        # -------------------------------------------------------- phase 4
        checker.step("4. 一批完成两笔订位互换时段（编号/持有人/合同条款保留）")
        swap_body = {
            "operation_id": "OP-RS-SWAP",
            "note": "临时调整：两笔合同订位互换",
            "items": [
                {"booking_id": b1["booking_id"],
                 "remove_segments": [{"zone_id": ZONE, "start": m0 + 40, "end": m0 + 50}],
                 "insert_segments": [{"zone_id": ZONE, "start": m0 + 50, "end": m0 + 60}]},
                {"booking_id": b2["booking_id"],
                 "remove_segments": [{"zone_id": ZONE, "start": m0 + 50, "end": m0 + 60}],
                 "insert_segments": [{"zone_id": ZONE, "start": m0 + 40, "end": m0 + 50}]},
            ],
        }
        swap = client.post("/admin/slots/reschedules", swap_body)["reschedule"]
        checker.check("互换批次受理，两笔各 10 分钟、整批移动 20 分钟",
                      swap["item_count"] == 2 and swap["moved_minutes"] == 20
                      and swap["reschedule_id"].startswith("RS-"))
        b1_after = client.get(f"/admin/slots/bookings/{b1['booking_id']}")["booking"]
        b2_after = client.get(f"/admin/slots/bookings/{b2['booking_id']}")["booking"]
        checker.check("当前排期互换、原排期固定不变、编号与持有人保留",
                      b1_after["segments"] == [{"zone_id": ZONE, "start": m0 + 50, "end": m0 + 60}]
                      and b1_after["original_segments"]
                      == [{"zone_id": ZONE, "start": m0 + 40, "end": m0 + 50}]
                      and b1_after["holder"] == SHOP1
                      and b2_after["segments"] == [{"zone_id": ZONE, "start": m0 + 40, "end": m0 + 50}])
        # Contract terms still point at the same bookings with unchanged prices.
        contract_after = client.get(
            f"/admin/contracts/{contract_swap['contract_id']}")["contract"]
        prices = {b["booking_id"]: b["unit_price_cents"] for b in contract_after["bookings"]}
        checker.check("合同条款沿用原订位且单价不变",
                      prices == {b1["booking_id"]: 100, b2["booking_id"]: 200})

        # Idempotency: same id + same content (any item/segment order) -> first
        # result; same id with different parameters -> conflict.
        replay = client.post("/admin/slots/reschedules", {
            "operation_id": "OP-RS-SWAP",
            "note": "临时调整：两笔合同订位互换",
            "items": list(reversed(swap_body["items"])),
        })
        checker.check("同业务请求号同内容重送返回初次结果",
                      replay.get("idempotent") is True
                      and replay["reschedule"]["reschedule_id"] == swap["reschedule_id"]
                      and len(client.get("/admin/slots/reschedules")["reschedules"]) == 1)
        expect_error(lambda: client.post("/admin/slots/reschedules", {
            "operation_id": "OP-RS-SWAP",
            "items": [{
                "booking_id": b1["booking_id"],
                "remove_segments": [{"zone_id": ZONE, "start": m0 + 50, "end": m0 + 55}],
                "insert_segments": [{"zone_id": ZONE, "start": m0 + 70, "end": m0 + 75}],
            }],
        }), "OPERATION_ID_CONFLICT")
        checker.info("异参复用同一业务请求号被拒绝")

        history = client.get(
            f"/admin/slots/bookings/{b1['booking_id']}/reschedules")["reschedules"]
        checker.check("可查该订位已办理换档：移出/补入/办理前/办理后排期齐全",
                      len(history) == 1 and history[0]["remove_segments"]
                      == [{"zone_id": ZONE, "start": m0 + 40, "end": m0 + 50}]
                      and history[0]["after_segments"]
                      == [{"zone_id": ZONE, "start": m0 + 50, "end": m0 + 60}])
        one = client.get(f"/admin/slots/reschedules/{swap['reschedule_id']}")
        checker.check("可按换档批次编号重查整批明细",
                      len(one["reschedule"]["items"]) == 2)

        # -------------------------------------------------------- phase 5
        checker.step("5. 移走又排回场景：旧许可连续保留、再排回须重新签发（真实开播）")

        def bound_permit() -> dict:
            return client.post(f"/admin/notices/{notice['id']}/permits", {
                "zones": [ZONE], "play_seconds": 0.1, "booking_id": b3["booking_id"],
            })["permits"][0]["license"]

        def start(license_obj: dict) -> dict:
            return client.post("/v1/receiver/start",
                               {"license_token": license_obj["license_token"]},
                               token=zone_tokens[ZONE])["session"]

        def report(session: dict, outcome: str = "completed") -> dict:
            fact = {
                "schema": "mall-receiver-playback-fact/v1",
                "fact_id": "FACT-RS-" + uuid.uuid4().hex,
                "kind": "playback", "zone_id": ZONE,
                "session_id": session["session_id"], "notice_id": notice["id"],
                "text_sha256": notice["text_sha256"], "outcome": outcome,
                "played_seconds": 0.1,
            }
            fact["fact_sha256"] = hash_object(fact)
            return client.post(
                f"/v1/receiver/sessions/{session['session_id']}/report",
                {"outcome": outcome, "fact_id": fact["fact_id"],
                 "fact_sha256": fact["fact_sha256"], "fact": fact},
                token=zone_tokens[ZONE])["audit"]

        # Three permits issued BEFORE any move: one consumed before the move,
        # one consumed on a retained minute after the move, one kept unused.
        p_before_1 = bound_permit()
        p_before_2 = bound_permit()
        p_before_3 = bound_permit()
        checker.check("绑定许可回传签发时排期快照",
                      p_before_1["issued_booking_segments"]
                      == [{"zone_id": ZONE, "start": m0, "end": m0 + 15}]
                      and p_before_1["valid_booking_segments"]
                      == p_before_1["issued_booking_segments"])

        s1 = start(p_before_1)
        a1 = report(s1)
        checker.check("换档前旧许可正常开播并取得审计",
                      a1["audit_no"].startswith("AUD-") and s1["booking_id"] == b3["booking_id"])

        # The next whole minute is the earliest minute a reschedule may touch
        # (both sides must be strictly after the server's current minute).
        m1 = int(client.get("/health", token="")["time"] // 60)
        target_minute = m1 + 1
        away_body = {
            "operation_id": "OP-RS-AWAY",
            "note": "活动临时调整：先移走目标分钟",
            "items": [{
                "booking_id": b3["booking_id"],
                "remove_segments": [{"zone_id": ZONE, "start": target_minute,
                                     "end": target_minute + 1}],
                "insert_segments": [{"zone_id": ZONE, "start": m0 + 25, "end": m0 + 26}],
            }],
        }
        away = client.post("/admin/slots/reschedules", away_body)["reschedule"]
        checker.check("移走批次受理（移出 1 分钟、补入 1 分钟）",
                      away["moved_minutes"] == 1)
        b3_mid = client.get(f"/admin/slots/bookings/{b3['booking_id']}")["booking"]
        checker.check("当前排期已移除目标分钟，原排期仍保留完整区间",
                      not iv.overlap(b3_mid["segments"],
                                     [{"zone_id": ZONE, "start": target_minute,
                                       "end": target_minute + 1}])
                      and b3_mid["original_segments"]
                      == [{"zone_id": ZONE, "start": m0, "end": m0 + 15}])

        # Freed minutes return to the holder and follow current occupancy.
        holder_view = client.get(f"/admin/slots/holders?holder={SHOP1}")
        checker.check("腾出的时段回到当时有权使用的人手中（可订时段包含该分钟）",
                      iv.contains(holder_view["available_segments"],
                                  [{"zone_id": ZONE, "start": target_minute,
                                    "end": target_minute + 1}]))
        rebook = client.post("/admin/slots/bookings", {
            "operation_id": op_id("REBOOK"), "holder": SHOP1,
            "segments": [{"zone_id": ZONE, "start": target_minute,
                          "end": target_minute + 1}],
        })["booking"]
        inv_freed = client.get(
            f"/admin/slots/inventory?zone_id={ZONE}&start={target_minute}&end={target_minute + 1}")
        checker.check("后续订位按当前占位办理：腾出分钟可立即再订并出现在库存",
                      any(b["booking_id"] == rebook["booking_id"]
                          for b in inv_freed["occupying_bookings"]))
        client.post(f"/admin/slots/bookings/{rebook['booking_id']}/withdraw",
                    {"operation_id": op_id("REBOOK-WD"), "holder": SHOP1})
        checker.info("撤单后为排回腾出空间")

        # An unaffected minute keeps the old permit valid.
        s2 = start(p_before_2)
        a2 = report(s2)
        checker.check("未受影响的位置可继续使用换档前签发的许可",
                      a2["audit_no"].startswith("AUD-")
                      and s2["slot_minute"] != target_minute)

        # Schedule the moved minute back again.
        back = client.post("/admin/slots/reschedules", {
            "operation_id": "OP-RS-BACK",
            "note": "活动恢复：分钟重新排回",
            "items": [{
                "booking_id": b3["booking_id"],
                "remove_segments": [{"zone_id": ZONE, "start": m0 + 25, "end": m0 + 26}],
                "insert_segments": [{"zone_id": ZONE, "start": target_minute,
                                     "end": target_minute + 1}],
            }],
        })["reschedule"]
        b3_back = client.get(f"/admin/slots/bookings/{b3['booking_id']}")["booking"]
        checker.check("分钟重新排回后当前排期恢复，但旧许可有效范围不恢复",
                      iv.contains(b3_back["segments"],
                                  [{"zone_id": ZONE, "start": target_minute,
                                    "end": target_minute + 1}])
                      and back["reschedule_id"].startswith("RS-"))
        licenses = client.get("/v1/receiver/licenses", token=zone_tokens[ZONE])["licenses"]
        old_unused = next(l for l in licenses
                          if l["license_id"] == p_before_3["license_id"])
        checker.check("旧许可有效快照永久排除被移走过的分钟，即使已排回",
                      not iv.overlap(old_unused["valid_booking_segments"],
                                     [{"zone_id": ZONE, "start": target_minute,
                                       "end": target_minute + 1}])
                      and old_unused["issued_booking_segments"]
                      == [{"zone_id": ZONE, "start": m0, "end": m0 + 15}])

        p_new = bound_permit()
        checker.check("重新签发的许可按当前排期获得完整有效范围",
                      iv.contains(p_new["valid_booking_segments"],
                                  [{"zone_id": ZONE, "start": target_minute,
                                    "end": target_minute + 1}]))

        # Wait until the server minute reaches the moved-away-and-back minute.
        checker.info(f"等待服务端分钟到达 {target_minute} 以验证开播受理…")
        deadline = time.time() + 90
        while int(client.get("/health", token="")["time"] // 60) < target_minute:
            if time.time() > deadline:
                raise CheckFailure("等待目标分钟超时")
            time.sleep(0.2)

        stale_err = expect_error(lambda: start(p_before_3), "OUTSIDE_BOOKED_SLOT")
        checker.check("旧许可在再排回的分钟开播被拒，须重新签发许可",
                      stale_err.payload["error"]["server_minute"] == target_minute)
        s3 = start(p_new)
        a3 = report(s3)
        checker.check("新许可在排回后的实际分区/受理分钟合法开播，沿用原订位",
                      s3["booking_id"] == b3["booking_id"]
                      and s3["slot_minute"] == target_minute
                      and a3["audit_no"].startswith("AUD-"))
        checker.save("audits", [a1["audit_no"], a2["audit_no"], a3["audit_no"]])

        # Unbound trial playback is untouched by the whole feature.
        unbound = client.post(f"/admin/notices/{notice['id']}/permits", {
            "zones": [ZONE], "play_seconds": 0.1,
        })["permits"][0]["license"]
        su = start(unbound)
        au = report(su)
        checker.check("未绑定订位的试播照常开播并取得审计",
                      su["booking_id"] is None and au["audit_no"].startswith("AUD-"))

        # -------------------------------------------------------- phase 6
        checker.step("6. 换档后的开播按原订位与合同进入原结算流程")
        ws = client.get("/admin/settlement/workspace")
        due_b3 = [d for d in ws["current_due"] if d["booking_id"] == b3["booking_id"]]
        audit_set = {d["audit_no"] for d in due_b3}
        checker.check("换档前后已受理的开播均按原订位进入应结（按槽位去重后）",
                      {a1["audit_no"], a2["audit_no"], a3["audit_no"]} >= audit_set
                      and audit_set  # at least one eligible play
                      and all(d["payee"] == SHOP1 and d["amount_cents"] == 150 for d in due_b3),
                      [d["audit_no"] for d in due_b3])
        checker.check("未绑定试播不计费",
                      all(d["audit_no"] != au["audit_no"] for d in ws["current_due"]))
        bill = client.post("/admin/settlement/bills",
                           {"operation_id": "OP-RS-BILL", "note": "换档后首批结算"})["bill"]
        checker.check("出账沿用原合同单价与订位，账单快照固定",
                      bill and all(l["booking_id"] == b3["booking_id"]
                                   and l["payer"] == PAYER for l in bill["lines"]))
        evidence = client.get(f"/admin/audits/{a1['audit_no']}")
        checker.check("现场凭证仍可反查原会话、订位、合同与账单行",
                      evidence["bound_booking_id"] == b3["booking_id"]
                      and evidence["contract"]["contract_id"] == contract_play["contract_id"]
                      and evidence["bill_lines"])

        # -------------------------------------------------------- phase 7
        checker.step("7. 并发换档按一个合法先后顺序生效（无服务级错误）")
        # b1 currently occupies [m0+50, m0+60) after the swap.  Two parallel
        # batches attempt the identical move; exactly one can win.
        body_factory = lambda tag: {  # noqa: E731
            "operation_id": op_id(f"PAR-RS-{tag}"),
            "items": [{
                "booking_id": b1["booking_id"],
                "remove_segments": [{"zone_id": ZONE, "start": m0 + 50, "end": m0 + 60}],
                "insert_segments": [{"zone_id": ZONE, "start": m0 + 70, "end": m0 + 80}],
            }],
        }
        barrier = threading.Barrier(4)
        errors: list[str] = []
        winners: list[str] = []

        def parallel_move(i: int) -> None:
            try:
                barrier.wait()
                res = client.post("/admin/slots/reschedules", body_factory(i))
                winners.append(res["reschedule"]["reschedule_id"])
            except ServiceError as exc:
                errors.append(exc.code)

        threads = [threading.Thread(target=parallel_move, args=(i,)) for i in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        checker.check("并发换档恰好一批成功，其余按线性化拒绝且无 500",
                      len(winners) == 1 and len(errors) == 3
                      and set(errors) <= {"RESCHEDULE_REMOVE_OUTSIDE_CURRENT",
                                          "RESCHEDULE_CONFLICT", "RESCHEDULE_NOT_ENTITLED"},
                      {"errors": errors, "winners": winners})

        # -------------------------------------------------------- phase 8
        checker.step("8. 服务重启后排期、换档历史与幂等表仍可查询和重放")
        client = service.restart()
        client.wait_health()
        b1_restart = client.get(f"/admin/slots/bookings/{b1['booking_id']}")["booking"]
        checker.check("重启后当前排期为并发胜出批次的结果，原排期不变",
                      b1_restart["segments"] == [{"zone_id": ZONE, "start": m0 + 70, "end": m0 + 80}]
                      and b1_restart["original_segments"]
                      == [{"zone_id": ZONE, "start": m0 + 40, "end": m0 + 50}])
        histories = client.get(
            f"/admin/slots/bookings/{b3['booking_id']}/reschedules")["reschedules"]
        checker.check("重启后 b3 的两笔换档记录（移走、排回）完整保留",
          [h["reschedule_id"] for h in histories]
          == [away["reschedule_id"], back["reschedule_id"]])
        replay_away = client.post("/admin/slots/reschedules", away_body)
        checker.check("重启后重送旧业务请求号返回初次结果",
                      replay_away.get("idempotent") is True
                      and replay_away["reschedule"]["reschedule_id"] == away["reschedule_id"])
        overview = client.get("/admin/overview")
        checker.check("总览包含换档批次且原通知/合同/账单入口保留",
                      len(overview["slot_reschedules"]) >= 3
                      and overview["ad_contracts"] and overview["bills"])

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
        atomic_write_json(RUN_DIR / "reschedule-demo-result.json", result, mode=0o644)
        print(f"\nRESULT {result['failed']} {result['total_checks']} {passed} {result['failed']}")
        if result["failed"] == 0:
            print("全部批量换档断言通过。")
        return 0 if result["failed"] == 0 else 1
    finally:
        service.stop()


if __name__ == "__main__":
    raise SystemExit(run())
