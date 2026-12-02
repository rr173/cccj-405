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
./run_tests.sh      # 3 个服务协议集成测试，包括中断回报和重启持久化
./run_demo.sh       # 完整顺序样例 + 60 项自动断言
```

最近一次完整运行结果：

```text
RESULT 0 60 60 0
全部顺序与不变量断言通过。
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

## 代码文件

| 文件 | 作用 |
| --- | --- |
| `protocol.py` | ID、时间、JSON 规范化、SHA-256、原子写文件和 API 错误 |
| `service.py` | HTTP 服务、SQLite 持久化、许可/会话/审计/撤销/营业状态 API |
| `link_gate.py` | 每个接收器一条的 TCP 转发闸门，支持 `down`/`up`/`status` |
| `receiver.py` | 独立接收器进程、stdin JSON 命令、本地事实、inbox、能力到期监视和回报 |
| `simulate.py` | 编排全部进程、时序、场景和 59 项断言 |
| `tests/test_service_flow.py` | 中断回报、撤销阻断、已开始会话保护和重启持久化测试 |
| `run_demo.sh` | 一键完整演示 |
| `run_tests.sh` | 一键运行集成测试 |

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
