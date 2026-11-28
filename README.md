# 多机训练会合服务（Rendezvous Service）

基于 FastAPI 的训练进程会合服务：进程报到领取租约，凑齐设定人数后发放**轮次号、固定成员名单和各自 rank**，供进程建立通信组（如 NCCL/gRPC）。支持租约过期检测、轮次失效、退出重组与请求 fencing，可通过 `docker compose` 一键启动。

## 核心语义

| 需求 | 实现 |
| --- | --- |
| 进程报到提交实例号和通信地址 | `POST /checkin`，签发唯一 `lease_id` 与 TTL |
| 在线时重复报到沿用原租约 | 租约有效期间重复 `/checkin` 原样返回，`lease_id`、到期时间均不变（报到不续租） |
| 凑齐设定人数才发轮次号、固定名单和 rank | 候补池达到 `WORLD_SIZE` 才开轮；rank 按 `instance_id` 字典序确定，名单在该轮内冻结 |
| 组员租约有效时，新进程只候补 | 有活跃轮次时新实例进入 `standby`，不改变现有组 |
| 等组请求可以挂起，报到/续租照常受理 | `POST /wait` 长轮询；所有状态由单把异步锁保护，互不阻塞 |
| 任一组员租约到期，旧轮立即失效 | 后台 reaper 周期扫描，组员过期即整轮失效 |
| 存活组员从续租答复得知要退出旧组 | `/renew` 返回 `must_exit=true`、`event=reset`；挂起的 `/wait` 也会收到 `reset` |
| 退出后重新申请，才与有效候补一起参与新一轮 | `POST /leave` 回到候补池，池满即按规则开新轮 |
| 旧轮迟到分组请求不计入新轮 | `/wait` 携带 `last_round_id` 做 fencing：引用已失效旧轮且新轮已活跃时返回 `409 stale_round` |
| 迟到续租不能恢复过期租约 | 过期即清除记录，续租返回 `410`，只能重新 `/checkin` |

### 实例状态机

```
                 checkin
   (不存在/已过期) ───────────► standby ────池满开轮────► member
                                  ▲                        │
                                  │ leave                  │ 任一成员租约过期
                                  │                        ▼
                                  └────────────────── pending_exit
                                                          （must_exit=true）
```

- `standby`：候补池中的有效实例，可挂起等组。
- `member`：活跃轮次的正式组员，名单与 rank 固定。
- `pending_exit`：旧轮已失效，被要求退出；必须 `/leave` 后才能重新申请。

## 快速开始

### docker compose

```bash
docker compose up --build
# 服务监听 http://localhost:8000，交互式文档 http://localhost:8000/docs
```

调整规模与租约参数改 `docker-compose.yml` 的环境变量即可。

### 本地开发

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
uvicorn app.main:app --reload
pytest -q
```

## 配置（环境变量）

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `RENDEZVOUS_WORLD_SIZE` | `2` | 每轮需要的成员数 |
| `RENDEZVOUS_LEASE_TTL` | `30` | 租约有效期（秒），建议续租周期为 TTL 的 1/3 |
| `RENDEZVOUS_REAP_INTERVAL` | `2` | 后台扫描过期租约的间隔（秒） |
| `RENDEZVOUS_DEFAULT_WAIT` | `30` | `/wait` 缺省长轮询超时（秒） |
| `RENDEZVOUS_MAX_WAIT` | `300` | `/wait` 允许的最大超时（秒） |

## HTTP 接口

所有请求/响应均为 JSON。错误响应统一为 `{"error": <code>, "message": <text>}`。

### `POST /checkin` 报到

```json
// 请求
{"instance_id": "worker-1", "address": "10.0.0.1:7000"}
// 响应（首次）
{
  "event": "registered",
  "instance_id": "worker-1", "address": "10.0.0.1:7000",
  "lease_id": "9f2c…", "lease_ttl": 30.0, "expires_in": 30.0,
  "state": "standby", "member_of": null, "last_round_id": null,
  "must_exit": false,
  "group": null   // 若本次报到恰好凑齐开轮且自己入选，则为完整组信息
}
```

租约有效时重复报到：`event=renewed_existing`，其余字段（含 `lease_id`、`expires_in`）保持原租约。

### `POST /renew` 续租

请求 `{"lease_id": "…"}`。成功后 `expires_in` 重置为 TTL。

- 正常：`event=renewed`；组员还会带回当前 `group`。
- 旧轮已失效：`event=reset`、`must_exit=true`、`state=pending_exit`。
- 租约过期/未知：`410 lease_expired` / `410 invalid_lease`，**不可恢复**。
- 组名单生成失败：`503 group_prepare_failed`，**本次续租不延长租约**，可直接重试。

> 组员续租的 `group` 预算优化：同一轮**只构造并编码一份**组名单并缓存，
> 该轮所有组员（含并发续租）共享同一份结果；名单准备期间不持有状态锁，
> 候补报到、其它续租与过期租约回收照常完成。答复始终按请求到达时的
> **当前状态**处理——准备期间若租约到期返回 `410`，轮次失效则不会把旧组
> 当作有效组返回（改回 `reset`），因此失效轮次不会被误认为有效。

### `POST /wait` 等组长轮询

```json
{"lease_id": "…", "last_round_id": 1, "timeout": 30}
```

- `last_round_id`：本进程最近所知轮次号；首次申请留 `null`，重连时如实填写。
- 响应事件：
  - `{"event":"joined","group":{…}}`：已入组，组信息见下。
  - `{"event":"reset","round_id":1,"reason":"member_lease_expired",…}`：挂起期间旧轮失效。
  - `408 wait_timeout`：超时未组成，重新发起即可。
  - `409 stale_round`：引用的旧轮已失效且新轮已活跃（迟到请求，不计入新轮）。
  - `409 invalid_state`：处于 `pending_exit`，需先 `/leave`；或已有一个挂起请求。
  - `410`：租约已失效，重新 `/checkin`。

`group` 结构（轮次内固定）：

```json
{
  "round_id": 1,
  "world_size": 2,
  "rank_by_instance": {"worker-1": 0, "worker-2": 1},
  "members": [
    {"instance_id": "worker-1", "address": "10.0.0.1:7000", "rank": 0},
    {"instance_id": "worker-2", "address": "10.0.0.2:7000", "rank": 1}
  ]
}
```

### `POST /leave` 退出旧组

请求 `{"lease_id": "…"}`。仅 `pending_exit` 状态可调用；退出后回到 `standby`，若候补池随之凑齐会立即开新轮并在响应的 `group` 中返回。

### 观测接口

- `GET /healthz`：容器健康检查，恒返回 `{"status":"ok"}`。
- `GET /status`：当前轮次、全部实例（含状态/剩余时间）、挂起请求列表。
- 自动生成的交互式文档：`GET /docs`。

## 典型故障时序

```
轮次1 = {A(rank0), B(rank1)}，C 候补（wait 挂起中）
  │
  ├─ A 停止续租，TTL 到期 → reaper 清除 A，轮次1立即失效
  ├─ B 续租 → must_exit=true（pending_exit）；C 的挂起请求不受影响，继续等
  ├─ B 调用 /leave → 回到候补池，与有效候补 C 凑齐
  └─ 开轮次2 = {B(rank0), C(rank1)}，C 的长轮询被唤醒
```

## 参考客户端

`examples/worker_client.py` 仅用 Python 标准库实现完整协议（后台续租、长轮询等组、reset 后 leave 重申请、410 后重新报到）：

```bash
python examples/worker_client.py --server http://127.0.0.1:8000 \
    --instance-id worker-1 --address 10.0.0.1:7000
```

另一个纯 curl 的全流程演示：`scripts/e2e_demo.sh`。

## 设计说明与边界

- 单进程内用 `asyncio.Lock` 保证状态一致性，适合单副本部署；状态保存在内存中，服务重启即清空（训练作业通常整体重跑会合）。多副本高可用需引入外部存储，不在当前范围内。
- 时间源使用 `time.monotonic`，不受系统时钟回拨影响。
- 轮次号进程内单调递增，仅用于 fencing 与日志，不保证跨重启连续。
- 同一 `lease_id` 只允许一个挂起的 `/wait`，避免重复消费组名额。
