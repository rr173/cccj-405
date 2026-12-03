# 门店多分区短通知试播、撤销与审计模拟服务

纯 Python 标准库实现的门店本地小服务，并用至少两个（本项目启动三个）独立本地进程模拟分区接收器。覆盖：

- 一条通知先签发**可撤销试播许可**；
- 接收器实际执行有限时长播放后，写入带哈希的现场事实；
- 最终完成/中断消息被服务接受后，才生成**稳定审计号码**，重复回报幂等；
- 中心撤销原子提交后，任何目标接收器都不能再凭旧许可开始新播放；
- 已开始播放的会话和审计不受撤销影响；
- 通知可预载到断联接收器的私有 inbox；
- 可提前给分区借用有限时长播放能力；
- 撤销一个通知不阻塞其他分区的独立广播计划；
- 模拟营业关闭、错发旧许可、服务重启和接收器重启；
- 每个接收器是独立 OS 进程，拥有独立状态目录、分区令牌和独立链路闸门。

## 一键运行

要求 Python 3.11+，不需要第三方依赖：

```bash
cd /workspace/mall-broadcast
./run_tests.sh             # 全部单元/集成测试：服务协议 4 个、时段域 12 个、合同结账域 7 个、批量换档域 9 个
./run_demo.sh              # 完整顺序样例 + 60 项自动断言
./run_slot_demo.sh         # 时段域 12 个单元测试 + 时段分配/转授/订位/收回 HTTP 样例 42 项断言
./run_billing_demo.sh      # 合同结账域 7 个单元测试 + 合同结账 HTTP 样例 43 项断言
./run_reschedule_demo.sh   # 批量换档域 9 个单元测试 + 互换/移走又排回/真实开播 HTTP 样例 34 项断言
```

最近一次完整运行结果：

```text
RESULT 0 60 60 0
全部顺序与不变量断言通过。
```

时段 HTTP 样例（`./run_slot_demo.sh`）最近一次结果：

```text
Ran 12 tests ... OK
RESULT 0 42 42 0
全部时段分配/转授/订位/收回断言通过。
```

运行产物位于 `run/demo/`：

- `demo-result.json`：全部检查项与关键证据；
- `checkpoint-termination.json`：**中心撤销提交前**甲、乙两方能力独立终止事实的检查点；
- `service/service.sqlite3`：通知、许可、会话、审计、撤销和 HTTP 请求记录；
- `topology.json`：本次运行的临时令牌和端口（权限 `600`）；
- `receivers/a/facts/`、`receivers/b/facts/`、`receivers/c/facts/`：各接收器私有事实；
- `links/*.gate.stderr.log`、`receivers/*/logs/`：链路和接收器日志。

每次执行 `./run_demo.sh` 会清空并重建 `run/demo/`。

## 进程拓扑

```text
                         门店本地服务 service.py
                         127.0.0.1:<service-port>
                         SQLite + HTTP JSON API
              ┌──────────────┬──────────────┐
              │              │              │
        gate-a.py       gate-b.py       gate-c.py
        127.0.0.1:Ga    127.0.0.1:Gb    127.0.0.1:Gc
        每接收器独立链路闸门，可 down/up
              │              │              │
      receiver-a.py    receiver-b.py    receiver-c.py
      甲/zone-a        乙/zone-b        丙/zone-c
      run/demo/receivers/a   .../b   .../c
      独立 state-dir、zone token、facts、inbox、audits
```

接收器进程只接收自己的：

- `--state-dir`
- `--gate-url`（自己的闸门，不包含服务直连端口）
- `--zone-id`
- `--zone-token`

断联不是仅在业务标志上模拟：编排器调用对应闸门的 `down`，闸门关闭监听 socket 和活动连接；接收器随后请求自己的闸门会得到 `Connection refused`。演示中还会核对断联窗口内服务端 `http_requests` 没有该接收器的新请求。

文件边界通过以下方式落实和检查：

- 每个接收器使用独立目录；状态目录和 `facts/` 等子目录权限为 `700`，事实/状态文件权限为 `600`；
- 接收器代码只通过 `args.state_dir` 访问自己的文件，不硬编码其他分区；
- 演示结束前读取 `/proc/<pid>/cmdline` 和 `/proc/<pid>/environ`，确认不含其他接收器目录或服务直连端口；
- 每个分区使用独立 bearer token，服务端按 zone 鉴权，不能操作其他分区会话。

> 说明：当前沙箱中所有进程都以同一个非特权 UID 运行，且禁止 unprivileged namespace，因此这里的“隔离”是独立进程、独立凭据、独立私有目录和独立链路端点构成的**模拟/协议级隔离**；它不是容器或不同 UID 提供的内核安全边界。

## 核心协议与状态机

### 1. 通知与试播许可

管理端创建通知：

```http
POST /admin/notices
Authorization: Bearer <admin-token>
{"title":"...","text":"短通知全文","zones":["zone-a","zone-b"]}
```

然后为通知签发试播许可：

```http
POST /admin/notices/{notice_id}/permits
{"zones":["zone-a"],"play_seconds":1.0,"license_ttl_seconds":3600}
```

许可对象包含 `license_id`、`grant_id`、`notice_id`、`zone_id`、`epoch`、`license_token`、有效期、播放秒数和通知文本哈希。

### 2. 开始播放的线性化检查

接收器不能仅凭“已收到许可”自行开播；播放命令会调用：

```http
POST /v1/receiver/start
Authorization: Bearer <zone-token>
{"license_token":"...","capacity_token":"...optional"}
```

服务在同一个 SQLite 事务中检查：

1. 许可存在且属于当前分区；
2. 通知/许可没有已提交撤销标记；
3. 门店处于营业状态；
4. 许可仍为 `issued`，未重复使用；
5. 许可未过期；
6. 若使用提前借用能力，能力令牌有效且未消耗。

通过后创建不可变播放会话 `S-...`，许可进入 `started`。这正是撤销强语义的关键：**撤销提交后的任何 start 都在服务端被拒绝，旧许可无法创建新会话。**

### 3. 现场事实与稳定审计

接收器用真实短 `sleep` 模拟播放时长，播放结束后在自己的 `facts/` 中原子写入：

- `mall-receiver-playback-fact/v1`：播放事实，包含本地开始/结束时间、实际播放秒数、结果、通知文本哈希和 `fact_sha256`；
- `mall-capability-termination/v1`：能力终止事实，例如 `playback_completed` 或 `finite_duration_expired`。

随后发送最终现场消息：

```http
POST /v1/receiver/sessions/{session_id}/report
Authorization: Bearer <zone-token>
{
  "outcome": "completed | interrupted",
  "fact_id": "FACT-...",
  "fact_sha256": "...",
  "fact": { ... }
}
```

服务重新计算事实哈希和通知文本哈希；通过后生成 `AUD-...` 稳定审计号码并写入 `audits` 表。重复发送同一最终消息返回同一审计号码，保证重试幂等。

### 4. 撤销与已开始播放保护

撤销接口原子提交：

```http
POST /admin/notices/{notice_id}/revoke
{"reason":"..."}
```

提交内容包括 `R-...` 撤销记录、通知 `revoked` 状态，以及每个许可的处理：

- 仍为 `issued`：改为 `revoked`，之后 start 返回 `STALE_LICENSE`；
- 已 `started`/终态：保留原会话和审计路径，只记录 `revocation_id`；最终 report 仍可接受，审计中记录 `revocation_after_start`。

营业关闭接口 `POST /admin/business/close` 会持久化 `business_open=false`，撤销所有未使用许可，并标记在途会话；关闭后创建通知或新许可返回 `BUSINESS_CLOSED`，但已开始播放的最终回报仍有效。

### 5. 断联预载与有限时长借用

断联前或断联中，管理端可生成预载包：

```http
POST /admin/notices/{notice_id}/preload
{
  "zone_id": "zone-b",
  "include_license": true,
  "grant_id": "G-...",
  "capacity_loan_id": "CAP-..."
}
```

演示把该 bundle 写入乙接收器自己的 `inbox/`；接收器的 inbox watcher 只读取自己目录并加载。预载只保存文字、许可和能力，**不会自动开始播放**。

提前借用能力通过：

```http
POST /admin/capacity-loans
{"zone_id":"zone-b","seconds":1.0,"ttl_seconds":2.4,"note":"..."}
```

`seconds` 是可播放时长，`ttl_seconds` 是该借用能力的可用期限。样例中乙的提前借用能力在从未调用 start 的情况下到期，接收器本地写出 `reason=finite_duration_expired` 的终止事实；乙的同文试播许可也设置了有限有效期，并由接收器监视器写出 `reason=finite_license_expired` 的终止事实。丙区的借用能力则在一次真实播放 start 时被消费。

## 顺序样例如何被验证

`simulate.py` 的第 4–6 阶段严格按题目顺序执行：

1. 创建主通知，目标为甲、乙；分别签发许可。
2. 甲调用 start，模拟播放 1 秒，写出播放事实和能力终止事实；此时尚未向服务端回报。
3. 关闭甲的独立闸门；甲探测服务失败，重发完成回报也失败，服务端该时间窗口没有甲的新 HTTP 请求。
4. 关闭乙的闸门；把包含同一通知文字、乙许可和短时借用能力的预载包写入乙私有 inbox。
5. 乙加载预载，但没有任何 start；短时借用能力先到期，同文试播许可的有限有效期随后也到期，接收器分别写出 `finite_duration_expired` 和 `finite_license_expired` 两条独立终止事实。
6. 丙区另一条通知在同一时间窗内完整播放并取得审计，证明其他区域计划不停。
7. **在调用撤销接口之前**，脚本读取并校验甲、乙的本地终止事实，写入 `checkpoint-termination.json`；此时服务端主通知仍为 `active`，甲会话无审计号，乙会话数为 0。
8. 调用中心撤销并断言提交成功：乙许可被拦截，甲已开始会话被保护。
9. 恢复甲、乙链路，分别重放旧许可；两者均收到 `STALE_LICENSE`，乙始终没有会话。
10. 甲恢复后重发本地完成事实，获得 `AUD-...`；再次回报幂等返回同一号码。

之后还自动执行：

- 丙区播放 2 秒期间撤销，最终完成审计仍生成；
- 丙区播放期间营业关闭，关闭后新通知被拒，已开始播放仍取得审计；
- 重启服务进程，SQLite 中通知/撤销/审计仍在；
- 重启甲接收器进程，它从私有目录恢复事实和审计；
- 向重启后的甲错发营业关闭前的旧许可，服务端返回 `STALE_LICENSE`，且不创建会话；
- 检查三个接收器 PID、命令行、环境、私有事实文件和最终五条审计。

## 未来口播时段：分配、转授、订位与收回

在同一个门店服务（同一 SQLite、同一 HTTP 进程与管理令牌）内新增了时段域。库存沿用**现有分区**（`zone-a/b/c`）和**整数分钟半开区间** `[start, end)`，示例直接使用分钟坐标。所有区间以稀疏区间表（见 `intervals.py`）存储和运算，处理与存储只随实际涉及的**边界数**变化，不按分钟展开；样例包含一个一千万分钟的超长时段，只占一个区间行。

### 权属模型

```text
运营登记初始分配（root，互不重叠，登记持有人）
   └─ 转授 delegation（持有人把某来源下尚未订出/转授的时段交给接手人）
         └─ 转授 delegation …（代理商可继续分给商户，层数不限）
```

- 转授后该范围归接手方使用，原持有人不能再订或再转；
- 一笔订位可覆盖多个分区、多个时段，甚至跨越来自**不同转授**的相邻时段，但只有所选范围**全部**在自己手上且未被订走才整单受理，否则整单拒绝并返回缺口；
- 未正式确认（`held`）的订位可主动撤单，空出的时段仍归当时有权使用的人；
- 正式确认（`confirmed`）后占用范围固定；之后即使上游收回，该占用继续保留，仍可在库存查询中看到；
- 收回只沿指定转授的来路生效：所选范围必须全部仍属该笔转授的有效范围，否则整次拒绝；从其他转授获得的时段不受影响；
- 落在收回范围内的 `held` 订位只要有一部分相交就**整笔取消**（记录 `cancel_reason=reclaimed` 与对应收回编号），其余部分按未被本次收回的权属释放；已确认订位照常保留；
- 上游已收回的范围不能靠下游撤单或重复收回重新取得。

收回的实现不改写历史：每笔转授保留不可变的 `original_segments`，每次收回只追加一条 `slot_reclaims` 并并入该转授的 `reclaimed_segments`；一笔转授的**有效范围** = 原始范围减去它自身及所有祖先转授的收回范围，因此一次收回会连同各层下游权限一起失效，而已确认订位的占用是独立保留的。

### 写操作与幂等

所有写操作都要求 `operation_id`：同编号同内容重送返回原结果（响应带 `"idempotent": true`，时段数组顺序不同也视为同内容）；同编号异参复用返回 `409 OPERATION_ID_CONFLICT`。进程内写锁加每命令一个 SQLite 事务，使并发的收回/转授/订位总能按一个合法顺序解释；状态在响应前落盘，服务重启后仍可查询、继续办理并重放旧操作编号。

### HTTP 接口（均在管理令牌下，运营沿用管理权限代持有人办理）

| 方法与路径 | 作用 |
| --- | --- |
| `POST /admin/slots/initial` | 登记互不重叠的初始时段及持有人 |
| `POST /admin/slots/delegate` | 持有人把来源 `source_grant_id` 下部分可用时段转授给 `to_holder` |
| `POST /admin/slots/bookings` | 提交一笔可跨分区/跨转授的订位（整单受理） |
| `POST /admin/slots/bookings/{id}/withdraw` | 撤掉未确认订位 |
| `POST /admin/slots/bookings/{id}/confirm` | 正式确认订位，固定占用 |
| `POST /admin/slots/reclaim` | 转授人收回自己某笔转授的部分范围 |
| `GET  /admin/slots/grants` | 全部初始分配/转授（含 original/reclaimed/effective/available）与收回记录 |
| `GET  /admin/slots/bookings?status=` | 订位清单，可按 held/confirmed/cancelled 过滤 |
| `GET  /admin/slots/bookings/{id}` | 单笔订位最终状态与取消原因 |
| `GET  /admin/slots/holders?holder=` | 某持有人当前在手持有时段、可订时段、转授与订位 |
| `GET  /admin/slots/inventory?zone_id=&start=&end=` | 窗口内当前持有人、各持有人可订时段及仍占用的订位 |

登记与转授请求示例：

```http
POST /admin/slots/delegate
Authorization: Bearer <admin-token>
{
  "operation_id": "OP-DEL-1",
  "source_grant_id": "SG-...",
  "from_holder": "holder-investment-team",
  "to_holder": "holder-agent-a",
  "segments": [
    {"zone_id": "zone-a", "start": 100, "end": 160},
    {"zone_id": "zone-b", "start": 0, "end": 40}
  ]
}
```

`slot_demo.py` 是可直接运行的 HTTP 样例（自动起停服务，产物在 `run/slot-demo/`，断言记录在 `slot-demo-result.json`），其中专门覆盖：

1. **跨转授订位后发生部分收回**：商户一笔订位跨越两笔不同转授的相邻时段并正式确认，随后其中一笔转授被部分收回——确认订位完整保留并继续占用原时段，被收回方不能在该部分重复订位，范围沿来路回到转授人；
2. **被收回范围有正式确认订位**：确认订位出现在 `pinned_confirmed_bookings` 且库存查询仍能看到占用；同时另有一笔 `held` 订位被整笔取消，可查到最终状态 `cancelled`、`cancel_reason=reclaimed` 和收回编号；
3. 并发订位/转授/收回的线性化、服务重启持久化、异参复用拒绝，以及一千万分钟稀疏时段的边界级存储。

原通知试播与审计入口完全保留，`/admin/overview` 同时返回原通知数据与 `slot_grants`/`slot_reclaims`/`slot_bookings`，HTTP 请求审计仍写入 `http_requests`。

## 按广告投放合同结账（合同、绑定许可、迟到回报、补差账单）

在同一门店服务（同一 SQLite、同一 HTTP 进程、同一管理令牌与同一条进程级写锁）内新增合同结账域。商场向广告主（付款方）按**实际播完**的口播收费，再把款项结给提供时段的商户（订位持有人/收款方）。接收器断联时较早播放的现场回报可能晚到，因此结算不是一次性的：系统随时可从原始审计重算“当前应结”，每次出账只固定**本次差额**。

### 合同条款（登记后固定）

运营用管理令牌登记合同，指定：付款方 `payer`、一条**已有通知** `notice_id`、一组**已确认订位**、每笔订位的单次结算价 `unit_price_cents`（正整数分）以及整个合同最多付费次数 `max_paid_count`。订位只能归一份合同；登记后条款不可修改。

```http
POST /admin/contracts
Authorization: Bearer <admin-token>
{
  "operation_id": "OP-CONTRACT-1",
  "notice_id": "N-...",
  "payer": "advertiser-acme",
  "max_paid_count": 1,
  "bookings": [
    {"booking_id": "SLB-...", "unit_price_cents": 100},
    {"booking_id": "SLB-...", "unit_price_cents": 200}
  ]
}
```

### 计费许可与服务端半开分钟校验

要为合同内某笔订位计费，必须在**为该通知签发播放许可时**绑定这笔订位（`booking_id`）。绑定时校验：订位已确认、已登记进某份合同、该合同正是为当前通知登记、且订位覆盖许可的每个目标分区，否则整单拒绝。未绑定订位的试播许可与原有流程完全一致，永远不计费。

```http
POST /admin/notices/{notice_id}/permits
{"zones": ["zone-a"], "play_seconds": 0.1, "booking_id": "SLB-..."}
```

绑定许可只能在该订位覆盖的分区和分钟开播：服务端受理 `/v1/receiver/start` 时取 Unix 分钟 `floor(server_time/60)`，要求半开区间 `[start, end)` 包含该分钟（即 `start <= minute < end`），否则返回 `409 OUTSIDE_BOOKED_SLOT`。会话固化开播时绑定的订位、分区与该服务端分钟，后续结算只用这些服务端事实，不接受接收器自报时间。

### 入选规则（每次从原始审计确定性重算）

1. 只有走现有流程拿到 **`completed` 播完审计**的绑定播放才有资格；未绑定、尚未回报、`interrupted` 中断的播放均不计费。
2. 每笔订位的每个分区每分钟最多算一次：取仍符合条件的**最早一场**，先后按服务端开播时间、同一时刻按会话编号升序。
3. 再按同一全局顺序取合同限额 `max_paid_count` 之内的场次。
4. 财务可凭审计号和原因把误报排除出结算（`POST /admin/audits/{audit_no}/exclude`）；原始播放审计行**不删除不改写**，仍可凭审计号查询，并带排除标记。
5. 晚到的回报或误报排除会改变其他订位获得的付费次数——这正是重算而不是追加的原因。

### 账单：固定本次差额，冲回与补记并列

财务工作台 `GET /admin/settlement/workspace` 返回三块内容：

- `current_due`：当前应结明细（重算结果）；
- `posted`：已入账明细（重放全部历史账单得到的净状态）；
- `pending_delta`：待补差额，每行带正负号金额。

确认出账 `POST /admin/settlement/bills` 把本次差额固定成一张**不可变快照账单**，每行列出付款方、收款方、订位、分区、分钟、审计号和带正负号的金额：

- 原本已入账的场次被**挤出**限额：下一单列出冲回行（负金额）；
- 同一槽位（订位/分区/分钟）**换成其他审计**：先冲回旧明细再补记新明细；
- 误报**排除**：冲回对应行，名额按重算顺序交给其他场次；
- 即使冲回与补记总金额正好相抵（账单 `total_amount_cents = 0`），两行也照样列出；
- 没有差额时不生成新账单（返回 `created=false`，不计编号）。

已出账单可按编号 `GET /admin/settlement/bills/{bill_id}` 重查，内容永远保持出账当时的样子，不会被后续冲回改写。每笔款对应的现场凭证可用 `GET /admin/audits/{audit_no}` 反查：原始审计、会话与事实哈希、绑定订位/合同、排除记录以及引用该审计的全部账单行。

### 幂等、并发与持久化

所有财务写操作（登记合同、排除误报、确认出账）都要求 `operation_id`：同编号同内容重送返回首次办理结果（响应带 `"idempotent": true`，合同的订位数组顺序不同也算同内容）；同编号异参复用返回 `409 OPERATION_ID_CONFLICT`。回报、误报排除和出账共用服务的进程级写锁与单连接事务，因此总能按**一次完整的受理先后关系**解释。全部状态在响应前落盘 SQLite，重启后账单、排除记录、合同条款和幂等表都在，可继续查询和补差。

### HTTP 接口一览（管理令牌）

| 方法与路径 | 作用 |
| --- | --- |
| `POST /admin/contracts` | 登记投放合同（条款固定，订位唯一归属） |
| `GET  /admin/contracts` / `GET /admin/contracts/{id}` | 合同清单 / 单笔合同（含收款方与单价） |
| `POST /admin/notices/{id}/permits` | 原有签许可，新增可选 `booking_id` 绑定 |
| `POST /admin/audits/{audit_no}/exclude` | 凭审计号+原因排除误报，原始审计保留 |
| `GET  /admin/audits/{audit_no}` | 现场凭证：审计、会话、订位/合同、排除与账单引用 |
| `GET  /admin/audit-exclusions` | 全部误报排除记录 |
| `GET  /admin/settlement/workspace` | 当前应结、已入账、待补差额与合计 |
| `POST /admin/settlement/bills` | 确认出账（无差额则不建单） |
| `GET  /admin/settlement/bills` / `GET /admin/settlement/bills/{id}` | 账单清单 / 按编号重查不可变快照 |

`billing_demo.py` 是可直接运行的真实 HTTP 顺序样例（自动起停服务，产物在 `run/billing-demo/`，断言记录在 `billing-demo-result.json`），覆盖的主线就是题目要求的**迟到回报把一个付费名额移到另一笔订位**：

1. 乙区一场播放先开播但接收器断联，回报未到；甲区一场后开播先拿到 `completed` 审计。合同限额为 1，第一单结甲区订位 100 分。
2. 乙区迟到回报到达并被现有审计流程受理：重算发现乙区开播更早，唯一付费名额移交给乙区订位；下一单列出冲回甲区 −100 与补记乙区 +200 两行。
3. 乙区审计被财务以误报排除（原始审计仍可查），名额移回甲区；再制造同槽位换审计，得到一张总额为 0 但仍含冲回+补记两行的账单。
4. 并发回报/排除/出账、服务重启后重放业务请求号、审计号反查现场凭证、未绑定与中断播放不计费等均有断言。

```bash
./run_billing_demo.sh   # 合同域 7 个单元测试 + HTTP 顺序样例 43 项断言
```

最近一次完整运行结果：

```text
Ran 7 tests ... OK
RESULT 0 43 43 0
全部广告合同结账断言通过。
```

## 已确认订位的批量换档（保留编号、持有人与合同条款）

商场临时调整广告口播排期时，运营在**同一管理令牌、同一 SQLite/HTTP 进程与同一条进程级写锁**下，用一个批次把多笔**已确认订位**的未来档期一起挪走；两笔订位也可以在同一批里互换时段。换档只移动占位，订位编号、持有人和已登记的合同条款（付款方、单价、限额）完全保留，库存、开播和结账随后都按换档后的排期办理。

### 整批受理规则（任一项不符整批拒绝，不留部分生效）

每笔订位在一批的 `items` 中**只列一次**，分别给出 `remove_segments`（移出）与 `insert_segments`（补入），沿用现有分区与整数分钟半开区间 `[start, end)`：

1. 移出区间必须**全部**属于该订位的**当前排期**；
2. 每笔订位移出的总分钟数必须**等于**补入的总分钟数；
3. 移出与补入两边都只能涉及**服务端当前分钟之后**的档期（即区间 `start` 严格大于当前 Unix 分钟）；
4. 同一笔订位的移出与补入范围**不得重叠**（含与该订位继续保留部分的重叠）；
5. 补入位置必须属于该订位持有人**当时仍有权使用**的时段（在手持有效范围减去仍转授给他人的部分；被订位占用的分钟不算失权，冲突另行判断）；订位已登记进合同时，补入的每个分区都必须在**合同通知的目标分区**内；
6. 按**整批完成后**的占位判断冲突：同批其他订位腾出的档期允许使用，但扣除本批移出范围后任何继续占用的订位（**含未确认 held 订位**）都不能被覆盖，同批新增占位之间也不能重叠。

长档期按区间边界处理，不逐分钟展开；一千万分钟的区间仍只占一个区间行。

### 原排期、当前排期与换档历史

订位表新增不可变的 `original_segments`（订位建立时的排期，永不改写）；`segments` 始终是**当前排期**。每受理一批，追加一条 `slot_reschedules` 批次头和每笔订位的移出/补入/办理前/办理后明细，历史只追加不改写：

```http
POST /admin/slots/reschedules
Authorization: Bearer <admin-token>
{
  "operation_id": "OP-RS-SWAP",
  "note": "两笔合同订位互换时段",
  "items": [
    {"booking_id": "SLB-...",
     "remove_segments": [{"zone_id": "zone-a", "start": 2000, "end": 2010}],
     "insert_segments": [{"zone_id": "zone-a", "start": 2010, "end": 2020}]},
    {"booking_id": "SLB-...",
     "remove_segments": [{"zone_id": "zone-a", "start": 2010, "end": 2020}],
     "insert_segments": [{"zone_id": "zone-a", "start": 2000, "end": 2010}]}
  ]
}
```

库存查询 `GET /admin/slots/inventory`、持有人视图和后续订位/转授都按**当前占位**办理；腾出的时段回到当时有权使用的人手中，可立即再订或再转授。单笔订位查询 `GET /admin/slots/bookings/{id}/reschedules` 同时返回原排期、当前排期与该订位的全部换档记录；`GET /admin/slots/reschedules` 与 `.../reschedules/{id}` 列出全部/单笔批次。

### 旧播放许可的连续保留与重新签发

绑定订位的许可在**签发时**固化两份排期快照：`issued_booking_segments`（签发时排期，永不变化）与 `valid_booking_segments`（当前仍有效范围）。每次受理换档，系统把每份尚未使用（`issued`）的绑定许可的有效快照与订位**换档后排期取交集**：

- 许可签发时已排入、此后**连续保留**的分区和分钟，旧许可继续可用；
- 被移走的分钟从有效快照中消失；**即使后来又排回同一分钟，旧许可也不恢复**，必须重新签发许可，否则开播返回 `409 OUTSIDE_BOOKED_SLOT`；
- 未受影响的位置可继续用原许可开播；
- 换档后的合法开播按**实际分区与服务端受理分钟**进入原结算流程，仍沿用原订位与原合同（单价、付款方、收款方不变）；
- 此前已受理的开播仍可回报并进入结算，已出账单保持原样；未绑定订位的试播完全不受影响。

### 幂等、线性化与持久化

换档写操作要求 `operation_id`：同编号同内容重送返回初次结果（响应带 `"idempotent": true`，`items` 与区间数组顺序不同也视为同内容）；同编号异参复用返回 `409 OPERATION_ID_CONFLICT`。换档与开播、订位、转授、收回共用进程级写锁和单连接事务，总能按一个合法的受理先后顺序解释；全部状态在响应前落盘 SQLite，服务重启后仍可查询、继续办理并重放旧业务请求号。升级前的旧数据库会在启动时自动迁移：回填订位原排期，并把既有绑定许可的有效快照初始化为当时的订位排期。

### 换档相关 HTTP 接口（管理令牌）

| 方法与路径 | 作用 |
| --- | --- |
| `POST /admin/slots/reschedules` | 提交一批批量换档（整批受理或整批拒绝） |
| `GET  /admin/slots/reschedules` | 全部已办理换档批次 |
| `GET  /admin/slots/reschedules/{id}` | 按批次编号重查整批明细 |
| `GET  /admin/slots/bookings/{id}/reschedules` | 单笔订位的原排期、当前排期与该订位换档历史 |

`reschedule_demo.py` 是可直接运行的真实 HTTP 顺序样例（自动起停服务，产物在 `run/reschedule-demo/`，断言记录在 `reschedule-demo-result.json`），其中专门覆盖：

1. **两笔确认订位在一批内互换时段**：编号、持有人、原排期与合同单价保留，当前排期互换，历史可查；
2. 全部整批拒绝规则（过去分钟、分钟数不等、移出越界、移出/补入重叠、覆盖 held 订位、无权使用、重复列同一订位、非确认订位）以及拒绝后不留痕迹；
3. **一笔订位移走后又排回如何办理开播**（真实接收器调用与服务端分钟边界）：未受影响分钟用旧许可正常开播；移走再排回的分钟上旧许可被拒、重新签发的新许可合法开播并沿用原订位；此前已受理的开播照常回报并按原合同出账；未绑定试播照常；
4. 腾出分钟回到权属人并可立即再订、并发换档的线性化、服务重启持久化与幂等重放。

```bash
./run_reschedule_demo.sh   # 换档域 9 个单元测试 + HTTP 顺序样例 34 项断言
```

最近一次完整运行结果：

```text
Ran 9 tests ... OK
RESULT 0 34 34 0
全部批量换档断言通过。
```

## 代码文件

| 文件 | 作用 |
| --- | --- |
| `protocol.py` | ID、时间、JSON 规范化、SHA-256、原子写文件和 API 错误 |
| `intervals.py` | 整数分钟半开区间的稀疏集合运算（规范化/并/交/差/包含），只按边界展开 |
| `slots.py` | 时段域：初始分配、多层转授、整单订位、撤单/确认、带权属与订位语义的收回、幂等与查询 |
| `reschedules.py` | 批量换档域：整批校验与原子受理、原排期/当前排期/换档历史、绑定许可有效快照收缩、幂等 |
| `billing.py` | 合同结账域：合同登记、误报排除、应结重算（槽位去重+合同限额）、差额账单与不可变快照、幂等与凭证查询 |
| `service.py` | HTTP 服务、SQLite 持久化、许可/会话/审计/撤销/营业状态 API、时段 API、批量换档 API 与合同结账 API（含订位绑定与半开分钟校验） |
| `slot_demo.py` | 时段分配/转授/订位/收回的真实 HTTP 顺序样例与 42 项断言 |
| `reschedule_demo.py` | 批量换档的真实 HTTP 顺序样例与 34 项断言（互换档期、移走又排回的开播办理） |
| `billing_demo.py` | 广告合同结账的真实 HTTP 顺序样例与 43 项断言（含迟到回报移动付费名额） |
| `simulate.py` | 编排全部进程、时序、场景和 59 项断言 |
| `tests/test_service_flow.py` | 中断回报、撤销阻断、已开始会话保护、重启持久化与绑定许可/分钟校验测试 |
| `tests/test_slots.py` | 区间运算与时段域（收回层级、确认占用、held 整笔取消、来源隔离、幂等）单元测试 |
| `tests/test_reschedules.py` | 批量换档域（互换、整批拒绝、过去分钟、held 冲突、权属与合同分区、许可连续保留、幂等、长区间）单元测试 |
| `tests/test_billing.py` | 合同结账域（资格判定、槽位去重、限额、迟到回报/排除重排、差额账单、幂等）单元测试 |
| `link_gate.py` | 每个接收器一条的 TCP 转发闸门，支持 `down`/`up`/`status` |
| `receiver.py` | 独立接收器进程、stdin JSON 命令、本地事实、inbox、能力到期监视和回报 |
| `run_demo.sh` | 一键完整演示 |
| `run_slot_demo.sh` | 一键时段单元测试 + HTTP 样例 |
| `run_reschedule_demo.sh` | 一键批量换档单元测试 + HTTP 样例 |
| `run_billing_demo.sh` | 一键合同结账单元测试 + HTTP 样例 |
| `run_tests.sh` | 一键运行全部四个测试套件 |

## 手动启动组件

也可以分别启动进程观察：

```bash
# 1. 服务
python3 -I service.py \
  --state-dir run/manual/service \
  --host 127.0.0.1 --port 18080 \
  --admin-token dev-admin \
  --zone-token zone-a=dev-a-token \
  --zone-token zone-b=dev-b-token

# 2. 甲的链路闸门（另一个终端）
python3 -I link_gate.py --listen-host 127.0.0.1 --listen-port 18081 \
  --target-host 127.0.0.1 --target-port 18080

# 3. 甲接收器（另一个终端；通过 stdin 接收 JSON 命令）
python3 -I receiver.py \
  --state-dir run/manual/a \
  --gate-url http://127.0.0.1:18081 \
  --zone-id zone-a --zone-label 甲 \
  --zone-token dev-a-token
```

接收器支持的 stdin 命令包括 `sync`、`load-bundle`、`play`、`report`、`try-license`、`fact-show`、`list-facts`、`probe-service`、`status` 和 `shutdown`，命令格式可直接参考 `simulate.py` 中的调用。

## 生产化时还需要补齐的内容

本项目是可执行的协议与流程模拟，未包含真实音频输出、TLS、真实用户认证体系、签名许可、集中密钥管理、消息队列和跨机部署。若落地到门店设备，建议把 loopback HTTP 替换为带 mTLS 的设备通道，许可令牌改为服务端签名的短期能力，并把本地事实接入防篡改日志或硬件可信存储；但本模拟所验证的撤销线性化、已开始播放保护、离线预载和审计幂等语义可以直接作为实现基线。
