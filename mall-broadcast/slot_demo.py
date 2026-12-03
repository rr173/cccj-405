#!/usr/bin/env python3
"""HTTP example for future broadcast-slot allocation, delegation and booking.

Run:
    python3 -I slot_demo.py

The script starts the existing store service (same SQLite/HTTP process that
keeps the original notice trial-playback and audit entrypoints) and drives the
new slot endpoints over real loopback HTTP.  It covers, among other things:

* operations staff registering non-overlapping initial slots and holders, then
  acting on behalf of any holder with the same admin authority;
* multi-layer delegation (mall -> investment team -> agent -> merchant) with
  sparse integer-minute half-open intervals across multiple zones;
* a single booking that spans adjacent slots arriving from *different*
  delegations, including whole-order rejection when part is unavailable;
* partial reclaim *after* such a cross-delegation booking, where a formally
  confirmed booking keeps occupying its original segments;
* reclaim that cancels an unconfirmed (held) booking wholesale, with the final
  booking status and cancellation reason still queryable;
* idempotent operation ids (same id+content returns the original result;
  same id with different parameters is rejected) and concurrent operations
  that are explainable as one legal serial order;
* service restart persistence and a very long sparse slot range whose storage
  stays proportional to boundary count instead of minute count.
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

from protocol import atomic_write_json  # noqa: E402
from simulate import ServiceError, ServiceProcess, free_port  # noqa: E402
import intervals as iv  # noqa: E402

ROOT = Path(__file__).resolve().parent
RUN_DIR = ROOT / "run" / "slot-demo"

TEAM = "holder-investment-team"
AGENT_A = "holder-agent-a"
AGENT_B = "holder-agent-b"
SHOP1 = "holder-shop-1"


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
    admin_token = "slot-demo-admin-" + uuid.uuid4().hex
    zone_tokens = {z: f"token-{z}" for z in ("zone-a", "zone-b", "zone-c")}
    service = ServiceProcess(RUN_DIR, port, admin_token, zone_tokens)
    client = service.start()
    try:
        # ------------------------------------------------------------ phase 1
        checker.step("1. 运营登记互不重叠的初始时段及持有人（管理权限代办）")
        r = client.post("/admin/slots/initial", {
            "operation_id": "OP-INIT-1",
            "holder": TEAM, "holder_name": "招商团队",
            "segments": [
                {"zone_id": "zone-a", "start": 100, "end": 200},
                {"zone_id": "zone-b", "start": 0, "end": 60},
            ],
        })
        root1 = r["grant"]["grant_id"]
        checker.check("初始分配 SG 建立且范围与请求一致",
                      r["grant"]["kind"] == "root" and r["grant"]["holder"] == TEAM
                      and len(r["grant"]["original_segments"]) == 2)

        r2 = client.post("/admin/slots/initial", {
            "operation_id": "OP-INIT-2",
            "holder": TEAM,
            "segments": [{"zone_id": "zone-a", "start": 300, "end": 400}],
        })
        root2 = r2["grant"]["grant_id"]

        # Idempotent redelivery: same operation id and same content.
        again = client.post("/admin/slots/initial", {
            "operation_id": "OP-INIT-1",
            "holder": TEAM, "holder_name": "招商团队",
            "segments": [
                {"zone_id": "zone-b", "start": 0, "end": 60},
                {"zone_id": "zone-a", "start": 100, "end": 200},
            ],
        })
        checker.check("同编号同内容重送返回原结果（幂等）",
                      again.get("idempotent") is True
                      and again["grant"]["grant_id"] == root1)

        # Same operation id with different parameters is rejected.
        conflict = expect_error(lambda: client.post("/admin/slots/initial", {
            "operation_id": "OP-INIT-1",
            "holder": TEAM,
            "segments": [{"zone_id": "zone-c", "start": 0, "end": 10}],
        }), "OPERATION_ID_CONFLICT")
        checker.check("异参复用同一 operation_id 被拒绝", conflict.code == "OPERATION_ID_CONFLICT")

        overlap = expect_error(lambda: client.post("/admin/slots/initial", {
            "operation_id": op_id("INIT"),
            "holder": TEAM,
            "segments": [{"zone_id": "zone-a", "start": 150, "end": 160}],
        }), "INITIAL_SLOT_OVERLAP")
        checker.check("相互重叠的初始时段整单拒绝", overlap.code == "INITIAL_SLOT_OVERLAP")

        bad = expect_error(lambda: client.post("/admin/slots/initial", {
            "operation_id": op_id("BAD"),
            "holder": TEAM,
            "segments": [{"zone_id": "zone-a", "start": 20, "end": 10}],
        }), "INVALID_SEGMENTS")
        checker.check("非半开/非整数区间被拒绝", bad.code == "INVALID_SEGMENTS")
        checker.save("root_grants", [root1, root2])

        # ------------------------------------------------------------ phase 2
        checker.step("2. 多层转授：招商团队 -> 代理商 -> 商户")
        d1 = client.post("/admin/slots/delegate", {
            "operation_id": "OP-DEL-1",
            "source_grant_id": root1, "from_holder": TEAM,
            "to_holder": AGENT_A, "to_holder_name": "代理商甲",
            "segments": [
                {"zone_id": "zone-a", "start": 100, "end": 160},
                {"zone_id": "zone-b", "start": 0, "end": 40},
            ],
        })["grant"]
        checker.check("团队把部分时段转授给代理商甲", d1["kind"] == "delegation"
                      and d1["holder"] == AGENT_A and d1["grantor"] == TEAM)

        expect_error(lambda: client.post("/admin/slots/delegate", {
            "operation_id": "OP-DEL-1",
            "source_grant_id": root1, "from_holder": TEAM,
            "to_holder": AGENT_B,
            "segments": [{"zone_id": "zone-a", "start": 100, "end": 110}],
        }), "OPERATION_ID_CONFLICT")
        checker.info("转授异参复用同一编号同样被拒绝")

        d2 = client.post("/admin/slots/delegate", {
            "operation_id": op_id("DEL2"),
            "source_grant_id": d1["grant_id"], "from_holder": AGENT_A,
            "to_holder": SHOP1, "to_holder_name": "商户一",
            "segments": [
                {"zone_id": "zone-a", "start": 100, "end": 140},
                {"zone_id": "zone-b", "start": 0, "end": 20},
            ],
        })["grant"]

        d3 = client.post("/admin/slots/delegate", {
            "operation_id": op_id("DEL3"),
            "source_grant_id": root1, "from_holder": TEAM,
            "to_holder": AGENT_B, "to_holder_name": "代理商乙",
            "segments": [{"zone_id": "zone-a", "start": 160, "end": 190}],
        })["grant"]
        d4 = client.post("/admin/slots/delegate", {
            "operation_id": op_id("DEL4"),
            "source_grant_id": d3["grant_id"], "from_holder": AGENT_B,
            "to_holder": SHOP1,
            "segments": [{"zone_id": "zone-a", "start": 160, "end": 180}],
        })["grant"]
        checker.save("delegations", {"d1": d1["grant_id"], "d2": d2["grant_id"],
                                     "d3": d3["grant_id"], "d4": d4["grant_id"]})

        not_holder = expect_error(lambda: client.post("/admin/slots/delegate", {
            "operation_id": op_id("NH"),
            "source_grant_id": root1, "from_holder": AGENT_A,
            "to_holder": SHOP1,
            "segments": [{"zone_id": "zone-a", "start": 190, "end": 195}],
        }), "NOT_GRANT_HOLDER")
        checker.check("非持有人不能转授来源时段", not_holder.code == "NOT_GRANT_HOLDER")

        unavailable = expect_error(lambda: client.post("/admin/slots/delegate", {
            "operation_id": op_id("UN"),
            "source_grant_id": root1, "from_holder": TEAM,
            "to_holder": AGENT_B,
            "segments": [{"zone_id": "zone-a", "start": 150, "end": 170}],
        }), "RANGE_NOT_AVAILABLE")
        checker.check("已转授/已订出范围不能重复转授（整单拒绝）",
                      unavailable.code == "RANGE_NOT_AVAILABLE")

        shop = client.get(f"/admin/slots/holders?holder={SHOP1}")
        in_hand = {(s["zone_id"], s["start"], s["end"]) for s in shop["in_hand_segments"]}
        checker.check("商户一经两笔转授持有相邻但不同来源的时段",
                      in_hand == {("zone-a", 100, 140), ("zone-a", 160, 180), ("zone-b", 0, 20)},
                      sorted(in_hand))

        # ------------------------------------------------------------ phase 3
        checker.step("3. 跨转授订位：整单覆盖多分区/多时段，否则整单拒绝")
        bk1 = client.post("/admin/slots/bookings", {
            "operation_id": "OP-BK-1",
            "holder": SHOP1, "note": "跨 d2/d4 两笔转授的相邻时段整单",
            "segments": [
                {"zone_id": "zone-a", "start": 105, "end": 135},   # 来自 d2
                {"zone_id": "zone-a", "start": 165, "end": 175},   # 来自 d4，与上段相邻
                {"zone_id": "zone-b", "start": 5, "end": 15},      # 来自 d2 另一分区
            ],
        })["booking"]
        checker.check("跨转授、跨分区订位整单受理，状态 held",
                      bk1["status"] == "held" and len(bk1["segments"]) == 3)

        miss = expect_error(lambda: client.post("/admin/slots/bookings", {
            "operation_id": op_id("BKM"),
            "holder": SHOP1,
            "segments": [
                {"zone_id": "zone-a", "start": 135, "end": 145},  # 140-145 不在商户手上
            ],
        }), "BOOKING_NOT_COVERED")
        checker.check("部分范围不在手上时整单拒绝并返回缺口",
                      miss.code == "BOOKING_NOT_COVERED" and miss.payload["error"]["missing"])

        again_bk = client.post("/admin/slots/bookings", {
            "operation_id": "OP-BK-1",
            "holder": SHOP1, "note": "跨 d2/d4 两笔转授的相邻时段整单",
            "segments": [
                {"zone_id": "zone-b", "start": 5, "end": 15},
                {"zone_id": "zone-a", "start": 165, "end": 175},
                {"zone_id": "zone-a", "start": 105, "end": 135},
            ],
        })
        checker.check("订位同编号同内容（顺序无关）重送返回原订位",
                      again_bk.get("idempotent") and again_bk["booking"]["booking_id"] == bk1["booking_id"])

        wd = client.post(f"/admin/slots/bookings/{bk1['booking_id']}/withdraw",
                         {"operation_id": op_id("WD"), "holder": SHOP1})
        checker.check("未确认订位可主动撤单", wd["booking"]["status"] == "cancelled"
                      and wd["booking"]["cancel_reason"] == "withdrawn_by_holder")
        shop_after_wd = client.get(f"/admin/slots/holders?holder={SHOP1}")
        checker.check("撤单后时段仍归当时有权使用的商户",
                      iv.contains(shop_after_wd["available_segments"],
                                  [{"zone_id": "zone-b", "start": 5, "end": 15}]))

        bk2 = client.post("/admin/slots/bookings", {
            "operation_id": op_id("BK2"),
            "holder": SHOP1,
            "segments": [
                {"zone_id": "zone-a", "start": 105, "end": 135},
                {"zone_id": "zone-a", "start": 165, "end": 175},
                {"zone_id": "zone-b", "start": 5, "end": 15},
            ],
        })["booking"]
        cf = client.post(f"/admin/slots/bookings/{bk2['booking_id']}/confirm",
                         {"operation_id": "OP-CF-1"})
        checker.check("正式确认后订位状态为 confirmed", cf["booking"]["status"] == "confirmed")
        cf_again = client.post(f"/admin/slots/bookings/{bk2['booking_id']}/confirm",
                               {"operation_id": "OP-CF-1"})
        checker.check("确认操作幂等重放", cf_again.get("idempotent") is True
                      and cf_again["booking"]["status"] == "confirmed")
        expect_error(lambda: client.post(f"/admin/slots/bookings/{bk2['booking_id']}/withdraw",
                                         {"operation_id": op_id("WDC"), "holder": SHOP1}),
                     "BOOKING_CONFIRMED")
        checker.info("已确认订位不允许撤单")
        checker.save("confirmed_booking", bk2["booking_id"])

        # ------------------------------------------------------------ phase 4
        checker.step("4. 场景一：跨转授订位之后发生部分收回（已确认订位继续占用）")
        rc1 = client.post("/admin/slots/reclaim", {
            "operation_id": "OP-RC-1",
            "grant_id": d2["grant_id"], "grantor": AGENT_A,
            "reason": "活动调整，收回 d2 部分时段",
            "segments": [
                {"zone_id": "zone-a", "start": 120, "end": 140},
                {"zone_id": "zone-b", "start": 10, "end": 20},
            ],
        })
        checker.check("部分收回提交成功，确认订位被列为继续占用（pinned）",
                      rc1["reclaim_id"].startswith("RC-")
                      and rc1["pinned_confirmed_bookings"][0]["booking_id"] == bk2["booking_id"]
                      and rc1["cancelled_bookings"] == [])

        bk2_view = client.get(f"/admin/slots/bookings/{bk2['booking_id']}")["booking"]
        checker.check("已确认订位范围固定，仍是完整原始占用",
                      bk2_view["status"] == "confirmed"
                      and len(bk2_view["segments"]) == 3)

        inv = client.get("/admin/slots/inventory?zone_id=zone-a&start=100&end=200")
        occupying = {b["booking_id"] for b in inv["occupying_bookings"]}
        checker.check("库存查询能看到仍占着时段的原订位", bk2["booking_id"] in occupying)
        # The reclaimed minutes must be unbookable for the shop whose
        # delegation was taken back (other holders, e.g. the grantor who
        # regained the range, may legitimately hold it).
        reclaimed_a = [{"zone_id": "zone-a", "start": 120, "end": 140}]
        shop_bookable = next(
            (h["segments"] for h in inv["bookable_per_holder"] if h["holder"] == SHOP1), [])
        checker.check("收回部分不能由被收回方重复订位",
                      not iv.overlap(reclaimed_a, shop_bookable),
                      sorted((s["start"], s["end"]) for s in shop_bookable))
        # The reclaim returns the range to its grantor along the delegation path.
        agent_bookable = next(
            (h["segments"] for h in inv["bookable_per_holder"] if h["holder"] == AGENT_A), [])
        checker.check("收回范围沿来路回到转授人手上",
                      iv.contains(agent_bookable, reclaimed_a),
                      sorted((s["start"], s["end"]) for s in agent_bookable))
        # Confirmed booking segments stay occupied even where the grant was reclaimed.
        confirmed_part = next(
            b for b in inv["occupying_bookings"] if b["booking_id"] == bk2["booking_id"])
        checker.check("已确认订位在收回范围内的占用仍然保留",
                      iv.contains(confirmed_part["window_segments"],
                                  [{"zone_id": "zone-a", "start": 120, "end": 135}]))

        reclaim_rebook = expect_error(lambda: client.post("/admin/slots/bookings", {
            "operation_id": op_id("RRB"),
            "holder": SHOP1,
            "segments": [{"zone_id": "zone-a", "start": 125, "end": 130}],
        }), "BOOKING_NOT_COVERED")
        checker.check("收回范围内无法再下订位", reclaim_rebook.code == "BOOKING_NOT_COVERED")

        rc1_again = client.post("/admin/slots/reclaim", {
            "operation_id": "OP-RC-1",
            "grant_id": d2["grant_id"], "grantor": AGENT_A,
            "reason": "活动调整，收回 d2 部分时段",
            "segments": [
                {"zone_id": "zone-a", "start": 120, "end": 140},
                {"zone_id": "zone-b", "start": 10, "end": 20},
            ],
        })
        checker.check("收回重放返回原结果且不产生第二笔收回",
                      rc1_again.get("idempotent") and rc1_again["reclaim_id"] == rc1["reclaim_id"])

        # ------------------------------------------------------------ phase 5
        checker.step("5. 场景二：收回范围内存在未确认（held）订位 -> 整笔取消")
        bk3 = client.post("/admin/slots/bookings", {
            "operation_id": op_id("BK3"),
            "holder": SHOP1,
            "segments": [{"zone_id": "zone-a", "start": 175, "end": 180}],
        })["booking"]
        rc2 = client.post("/admin/slots/reclaim", {
            "operation_id": op_id("RC2"),
            "grant_id": d4["grant_id"], "grantor": AGENT_B,
            "reason": "代理商乙收回 d4 尾部",
            "segments": [{"zone_id": "zone-a", "start": 175, "end": 180}],
        })
        checker.check("held 订位落入收回范围被整笔取消",
                      [b["booking_id"] for b in rc2["cancelled_bookings"]] == [bk3["booking_id"]])
        bk3_view = client.get(f"/admin/slots/bookings/{bk3['booking_id']}")["booking"]
        checker.check("可查到原订位最终状态与取消原因",
                      bk3_view["status"] == "cancelled"
                      and bk3_view["cancel_reason"] == "reclaimed"
                      and bk3_view["cancel_reclaim_id"] == rc2["reclaim_id"])
        expect_error(lambda: client.post(f"/admin/slots/bookings/{bk3['booking_id']}/confirm",
                                         {"operation_id": op_id("CFX")}),
                     "BOOKING_ALREADY_CANCELLED")
        expect_error(lambda: client.post(f"/admin/slots/bookings/{bk3['booking_id']}/withdraw",
                                         {"operation_id": op_id("WDX"), "holder": SHOP1}),
                     "BOOKING_ALREADY_CANCELLED")
        checker.info("已取消订位不能再确认，也不能靠下游撤单重新取得时段")

        double_reclaim = expect_error(lambda: client.post("/admin/slots/reclaim", {
            "operation_id": op_id("DRC"),
            "grant_id": d4["grant_id"], "grantor": AGENT_B,
            "segments": [{"zone_id": "zone-a", "start": 176, "end": 178}],
        }), "RECLAIM_OUT_OF_SCOPE")
        checker.check("上游已收回范围不能重复收回", double_reclaim.code == "RECLAIM_OUT_OF_SCOPE")

        wrong_path = expect_error(lambda: client.post("/admin/slots/reclaim", {
            "operation_id": op_id("WPR"),
            "grant_id": d4["grant_id"], "grantor": AGENT_B,
            "segments": [{"zone_id": "zone-a", "start": 100, "end": 105}],
        }), "RECLAIM_OUT_OF_SCOPE")
        checker.check("收回只沿指定转授来路生效：其他转授时段整次拒绝",
                      wrong_path.code == "RECLAIM_OUT_OF_SCOPE")

        expect_error(lambda: client.post("/admin/slots/reclaim", {
            "operation_id": op_id("ROOTRC"),
            "grant_id": root1, "grantor": TEAM,
            "segments": [{"zone_id": "zone-a", "start": 100, "end": 105}],
        }), "ROOT_NOT_RECLAIMABLE")
        checker.info("初始分配没有上游转授人，不能作为转授收回")

        # ------------------------------------------------------------ phase 6
        checker.step("6. 收回后的权属释放、来源隔离与撤单释放给当前权属人")
        shop_now = client.get(f"/admin/slots/holders?holder={SHOP1}")
        in_hand_now = {(s["zone_id"], s["start"], s["end"]) for s in shop_now["in_hand_segments"]}
        # d4 剩余有效范围 [160,175)；[165,175) 被确认订位占用，可订的是 [160,165)
        checker.check("从其他转授获得的时段不受 d2 收回影响（来源隔离）",
                      ("zone-a", 160, 175) in in_hand_now, sorted(in_hand_now))
        bk4 = client.post("/admin/slots/bookings", {
            "operation_id": op_id("BK4"),
            "holder": SHOP1,
            "segments": [{"zone_id": "zone-a", "start": 160, "end": 165}],
        })["booking"]
        client.post(f"/admin/slots/bookings/{bk4['booking_id']}/withdraw",
                    {"operation_id": op_id("WD4"), "holder": SHOP1})
        shop_final = client.get(f"/admin/slots/holders?holder={SHOP1}")
        checker.check("撤单空出的时段仍归当时有权使用的商户",
                      iv.contains(shop_final["available_segments"],
                                  [{"zone_id": "zone-a", "start": 160, "end": 165}]))

        grants_view = client.get("/admin/slots/grants")
        d2_row = next(g for g in grants_view["grants"] if g["grant_id"] == d2["grant_id"])
        checker.check("转授保留原始范围且按收回范围计算 effective/available",
                      d2_row["original_segments"] and d2_row["reclaimed_segments"]
                      and d2_row["effective_segments"] != d2_row["original_segments"])

        # ------------------------------------------------------------ phase 7
        checker.step("7. 并发：收回/转授/订位按一个合法顺序解释（无 500、无重叠占用）")
        errors: list[str] = []
        barrier = threading.Barrier(8)

        def parallel_book(i: int) -> None:
            try:
                barrier.wait()
                client.post("/admin/slots/bookings", {
                    "operation_id": op_id(f"PAR-B{i}"),
                    "holder": TEAM,
                    "segments": [{"zone_id": "zone-a", "start": 320, "end": 330}],
                })
            except ServiceError as exc:
                errors.append(exc.code)

        threads = [threading.Thread(target=parallel_book, args=(i,)) for i in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        checker.check("同一时段并发订位恰好一笔成功，其余整单拒绝且无服务错误",
                      sorted(set(errors)) == ["BOOKING_NOT_COVERED"] and len(errors) == 7,
                      {"errors": errors})

        errors2: list[str] = []
        barrier2 = threading.Barrier(4)

        def parallel_delegate(i: int) -> None:
            try:
                barrier2.wait()
                client.post("/admin/slots/delegate", {
                    "operation_id": op_id(f"PAR-D{i}"),
                    "source_grant_id": root2, "from_holder": TEAM,
                    "to_holder": AGENT_A,
                    "segments": [{"zone_id": "zone-a", "start": 340, "end": 360}],
                })
            except ServiceError as exc:
                errors2.append(exc.code)

        threads = [threading.Thread(target=parallel_delegate, args=(i,)) for i in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        checker.check("并发转授同一范围恰好一笔成功",
                      sorted(set(errors2)) == ["RANGE_NOT_AVAILABLE"] and len(errors2) == 3,
                      {"errors": errors2})

        # Mixed concurrent reclaim vs held booking on d3's remaining range.
        errors3: list[str] = []
        barrier3 = threading.Barrier(2)

        def race_reclaim() -> None:
            try:
                barrier3.wait()
                client.post("/admin/slots/reclaim", {
                    "operation_id": op_id("PAR-RC"),
                    "grant_id": d3["grant_id"], "grantor": TEAM,
                    "segments": [{"zone_id": "zone-a", "start": 180, "end": 190}],
                })
            except ServiceError as exc:
                errors3.append(("reclaim", exc.code))

        def race_book() -> None:
            try:
                barrier3.wait()
                client.post("/admin/slots/bookings", {
                    "operation_id": op_id("PAR-BK"),
                    "holder": AGENT_B,
                    "segments": [{"zone_id": "zone-a", "start": 185, "end": 188}],
                })
            except ServiceError as exc:
                errors3.append(("book", exc.code))

        t1 = threading.Thread(target=race_reclaim)
        t2 = threading.Thread(target=race_book)
        t1.start(); t2.start(); t1.join(); t2.join()
        codes = {c for _, c in errors3}
        checker.check("并发收回/订位均可线性化解释（无 500）",
                      codes <= {"RECLAIM_OUT_OF_SCOPE", "BOOKING_NOT_COVERED"},
                      {"errors": errors3})
        final_inv = client.get("/admin/slots/inventory?zone_id=zone-a&start=180&end=190")
        agent_b_bookable = next(
            (h["segments"] for h in final_inv["bookable_per_holder"] if h["holder"] == AGENT_B), [])
        checker.check("最终库存自洽：被收回方不能再订该窗口，且无活动订位占用",
                      agent_b_bookable == []
                      and all(b["status"] == "cancelled" for b in final_inv["occupying_bookings"]),
                      {"agent_b_bookable": agent_b_bookable,
                       "occupying": [b["booking_id"] for b in final_inv["occupying_bookings"]]})

        # ------------------------------------------------------------ phase 8
        checker.step("8. 服务重启后仍能查询并继续办理（SQLite 持久化 + 幂等表保留）")
        client = service.restart()
        client.wait_health()
        bk2_after = client.get(f"/admin/slots/bookings/{bk2['booking_id']}")["booking"]
        bk3_after = client.get(f"/admin/slots/bookings/{bk3['booking_id']}")["booking"]
        checker.check("重启后确认订位仍为 confirmed 且占用固定",
                      bk2_after["status"] == "confirmed" and len(bk2_after["segments"]) == 3)
        checker.check("重启后取消原因与收回编号仍可查",
                      bk3_after["status"] == "cancelled"
                      and bk3_after["cancel_reason"] == "reclaimed"
                      and bk3_after["cancel_reclaim_id"] == rc2["reclaim_id"])
        replay = client.post("/admin/slots/reclaim", {
            "operation_id": "OP-RC-1",
            "grant_id": d2["grant_id"], "grantor": AGENT_A,
            "reason": "活动调整，收回 d2 部分时段",
            "segments": [
                {"zone_id": "zone-a", "start": 120, "end": 140},
                {"zone_id": "zone-b", "start": 10, "end": 20},
            ],
        })
        checker.check("重启后重送旧操作编号仍返回原结果",
                      replay.get("idempotent") and replay["reclaim_id"] == rc1["reclaim_id"])

        # ------------------------------------------------------------ phase 9
        checker.step("9. 超长稀疏时段：存储与处理只随边界数变化，不按分钟展开")
        long_seg = {"zone_id": "zone-c", "start": 0, "end": 10_000_000}
        t0 = time.perf_counter()
        long_root = client.post("/admin/slots/initial", {
            "operation_id": op_id("LONG"),
            "holder": TEAM,
            "segments": [long_seg],
        })["grant"]
        client.post("/admin/slots/delegate", {
            "operation_id": op_id("LONGD"),
            "source_grant_id": long_root["grant_id"], "from_holder": TEAM,
            "to_holder": AGENT_A,
            "segments": [{"zone_id": "zone-c", "start": 42, "end": 43}],
        })
        elapsed = time.perf_counter() - t0
        long_view = client.get(f"/admin/slots/holders?holder={TEAM}")
        root_view = next(g for g in long_view["grants"] if g["grant_id"] == long_root["grant_id"])
        checker.check("一千万分钟的时段只存成一个区间行，毫秒级完成转授",
                      root_view["original_segments"] == [long_seg] and elapsed < 1.0,
                      {"elapsed_seconds": round(elapsed, 4), "segments": 1, "minutes": 10_000_000})

        # ------------------------------------------------------------ phase 10
        checker.step("10. 原有通知试播与审计入口保留可用")
        notice = client.post("/admin/notices", {
            "title": "时段系统并行通知", "text": "口播时段分配上线提示",
            "zones": ["zone-a"],
        })["notice"]
        permit = client.post(f"/admin/notices/{notice['id']}/permits",
                             {"zones": ["zone-a"], "play_seconds": 0.1})["permits"][0]
        checker.check("原通知与试播许可接口照常工作",
                      notice["id"].startswith("N-") and permit["license"]["license_id"].startswith("LIC-"))
        overview = client.get("/admin/overview")
        checker.check("总览同时包含原通知数据与新时段/订位数据",
                      overview["notices"] and overview["slot_grants"]
                      and overview["slot_bookings"] and "slot_reclaims" in overview)
        request_log = client.get("/admin/request-log")
        checker.check("HTTP 审计入口保留且记录了时段接口调用",
                      any("/admin/slots/" in r["path"] for r in request_log["requests"]))
        checker.save("notice_id", notice["id"])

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
        atomic_write_json(RUN_DIR / "slot-demo-result.json", result, mode=0o644)
        print(f"\nRESULT {result['failed']} {result['total_checks']} {passed} {result['failed']}")
        if result["failed"] == 0:
            print("全部时段分配/转授/订位/收回断言通过。")
        return 0 if result["failed"] == 0 else 1
    finally:
        service.stop()


if __name__ == "__main__":
    raise SystemExit(run())
