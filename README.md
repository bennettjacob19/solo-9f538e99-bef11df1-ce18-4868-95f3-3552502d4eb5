# 服务关停演练 + 临时复测环境平台（Shutdown Drill & Retest）

检修前关停一组服务、并保证调用方把最后一笔数据写出去的本地演练平台；演练结束后，
值班员还可以在 **`/docs`** 选一个入口申请**临时复测环境**：控制面沿原调用图拉起入口与
缺失的样例进程，依赖经实际 HTTP 探活后才启动调用方，多笔申请共用同一进程，归还后按
可配置空闲时限自动回收。控制面用 **FastAPI**，每个样例服务都是控制面拉起的**真实子进程**
（独立 Python 进程 + 自己的 FastAPI/uvicorn）。

## 1. 语义约定（重要）

调用关系边的方向统一为：

```
Edge(caller=A, callee=B)  ==  A 调用 B（A 是调用方，B 是被依赖方）
```

由此得到关停规则，与题目逐条对应：

| 规则 | 实现 |
| --- | --- |
| 调用方正常收尾时向各依赖发 HTTP 写入，收到成功回执才退出 | 样例进程收到 SIGTERM 后执行 `finalize()`：向每个 callee 的 `POST /internal/last-write` 写入，重试直到收到 `200 + {"ok": true}`；全部成功才置 `server.should_exit` 以码 0 退出；最终失败以码 2 退出 |
| 一个服务要等所有调用它的进程**实际退出**后才能停 | 调度器维护 `exited` 集合；服务 X 只有在其全部 `callers[X]` 都进入 `exited`（`proc.wait()` 回收之后）才会被下发 SIGTERM |
| 依赖成环拒绝整轮 | 创建演练时做 DFS 三色环检测（含自环），环存在则 `POST /api/drills` 直接返回 `400` 与环路径，不创建任何进程 |
| 宽限从发出 SIGTERM 起算，到期仍运行发 SIGKILL | 记录 `sigterm_at` 与 `grace_deadline_at`；用 `asyncio.wait_for(proc.wait(), timeout=grace)`，超时即 `send_signal(SIGKILL)` 并记录 `sigkill_at`，再回收 |
| 确认进程退出才腾出关停名额 | `asyncio.Semaphore(parallel_limit)` 在 `_shutdown_one` 中持有整个「SIGTERM → 宽限等待 → SIGKILL → wait 回收 → 状态落盘」区间，`async with` 退出（释放名额）发生在回收之后 |
| 结果按服务列出发信号时刻、写入回执、退出原因 | `GET /api/drills/{id}` 的每个 service 含 `sigterm_at / sigkill_at / exit_at / exit_code / exit_reason / write_receipts / received_writes / events` |

退出原因枚举：

- `clean_exit_after_final_writes` — 宽限期内干净退出（无依赖的服务无回执也算正常）；
- `clean_exit_but_receipts_incomplete` — 码 0 但回执不全（异常情况）；
- `finalize_failed_write_not_acknowledged` — 写入重试耗尽，样例以码 2 退出；
- `sigkill_after_grace__sigterm_ignored` — 配置忽略 SIGTERM，宽限到期被强杀（码 -9）；
- `sigkill_after_grace__finalize_incomplete` — 收尾延时过长，宽限到期时仍在收尾被强杀（码 -9）；
- `sigkill_after_grace__still_running` — 宽限到期进程仍在运行被强杀；
- `cancelled_by_user_sigkill` — 用户调用 cancel，控制面直接 SIGKILL。

## 2. 架构与目录

```
.
├── app/
│   ├── main.py              # FastAPI 控制面：演练路由 + 复测路由、/docs、静态仪表盘、生命周期清理
│   ├── schemas.py           # Pydantic 配置模型（带中文 description，直接体现在 /docs）
│   ├── graph.py             # 调用图校验与环检测（演练 build_graph / 复测 build_retest_graph）
│   ├── orchestrator.py      # DrillManager：演练的端口分配、拉子进程、健康检查、关停调度、宽限/SIGKILL、回执
│   ├── retest.py            # RetestManager：复测目录/申请、进程复用、HTTP 探活启动、空闲回收（核心新模块）
│   └── sample_service.py    # 样例服务（真实子进程；drill 模式管 SIGTERM 收尾，retest 模式常驻+预热+回收由控制面 SIGKILL）
├── web/index.html           # 单文件仪表盘：演练面板 + 临时复测面板（目录/申请/进度 PID/归还/进程总览）
├── scripts/
│   ├── e2e_check.py         # 演练端到端实测脚本（3 场景 54 项硬断言）
│   ├── retest_e2e_check.py  # 复测端到端实测脚本（共享依赖、归还/领用交错、空闲回收，38 项硬断言）
│   └── run_local.sh         # 本地启动控制面的便捷脚本（含复测空闲时限环境变量）
├── tests/
│   ├── test_platform.py     # 演练图校验 + API（TestClient）
│   ├── test_real_drill.py   # 直接驱动演练编排器的真实双子进程链路测试
│   ├── test_retest_api.py   # 复测目录/拓扑/环检测/API 校验
│   └── test_retest_real.py  # 直接驱动 RetestManager 的真实多进程：共享/归还/回收/失败释放
├── Dockerfile               # python:3.11-slim，装 requirements，非 root 运行，带 healthcheck
├── docker-compose.yml       # 一键启动控制面（样例在同一容器内由控制面拉成子进程；含复测时限环境变量）
├── requirements.txt         # 锁定版本
└── runs/                    # 运行产物（gitignore）：<drill_id>/ 与 retest/（状态 JSON、logs、reports）
```

为什么样例服务要把 uvicorn 放到独立线程：Python 信号处理器只能在主线程注册/执行，
而 uvicorn 的 `capture_signals()` 仅在主线程安装自己的 SIGTERM 处理器
（非主线程直接 `yield`）。因此样例在主线程安装自定义 SIGTERM 处理器，
uvicorn 跑在专用线程的独立事件循环里；收到信号后用
`asyncio.run_coroutine_threadsafe(finalize(server), loop)` 把收尾协程投递进服务循环。
配置 `IGNORE_SIGTERM=1` 时处理器为空操作，进程只能被 SIGKILL。

## 3. 启动方式

### 方式 A：Docker Compose（题目要求的交付方式）

```bash
docker compose up --build
# 控制面：http://localhost:8000
# Swagger：http://localhost:8000/docs
# 仪表盘：http://localhost:8000/
```

容器内只有一个 `orchestrator` 服务；它会为配置中的每个服务在**同一容器内**
拉起一个真实 Python 子进程并分配 127.0.0.1 随机端口，样例之间、样例到控制面的
回调都走 loopback。每轮演练的 `drill.json`、复测的 `retest-state.json`、子进程日志和
回执报告通过命名卷 `drill-runs` 持久化到 `/app/runs/`，容器重建后仍可核对。
复测进程的空闲回收时限由 `RETEST_IDLE_TIMEOUT_SECONDS`（默认 30s）等环境变量控制，
可在 compose 的 `environment` 中调整。

> 本开发环境沙箱内没有任何容器运行时（无 docker/podman/containerd 与 docker.sock，
> 且非 root 无法安装），因此 Compose 未能在本机实际 `up`；已做的替代验证见第 7 节
> （YAML 解析通过、按 `requirements.txt` 在干净 virtualenv 中安装并运行同一套代码、
> 全部演练与复测场景以真实子进程实测通过）。在有 Docker 的机器上按上面命令即可复现。

### 方式 B：本地直接运行（已在本环境实测）

```bash
python3 -m pip install -r requirements.txt
./scripts/run_local.sh            # 默认 127.0.0.1:8000，可用 HOST/PORT/DRILL_RUNS_DIR 覆盖
# 或：python3 -m uvicorn app.main:app --host 127.0.0.1 --port 8000

# 想更快观测空闲回收，可缩短时限：
RETEST_IDLE_TIMEOUT_SECONDS=3 RETEST_RECLAIM_GRACE_SECONDS=1 ./scripts/run_local.sh
```

## 4. 在 /docs 里完成一次演练

1. 打开 `http://localhost:8000/docs`，找到 **POST /api/drills**，点 “Try it out”；
2. 填入配置（也可以先 `GET /api/examples` 复制现成 JSON，或直接用首页仪表盘的按钮）；
3. Execute 创建演练：
   - 配置/图非法（含成环）→ `400`，响应 `detail.message` 说明原因、`detail.cycle` 给出环路径；
   - 成功 → `201`，返回 `id`，状态 `created`；
4. 调用 **POST /api/drills/{drill_id}/start**：控制面拉起全部子进程、等 `/health`，然后开始调度；
5. 轮询 **GET /api/drills/{drill_id}**（首页仪表盘每秒自动刷新）查看结果；
6. 可用 **GET /api/drills/{id}/services/{name}/logs?tail=300** 看子进程原始日志，
   或 **POST /api/drills/{id}/cancel** 立即 SIGKILL 全部残留进程。

### 示例一：并行正常收尾（parallel_limit=2，5 个服务）

```json
{
  "name": "parallel-clean-drill",
  "parallel_limit": 2,
  "startup_timeout_seconds": 20,
  "services": [
    {"name": "web",    "grace_seconds": 15, "finalize_delay_seconds": 1.2},
    {"name": "worker", "grace_seconds": 15, "finalize_delay_seconds": 0.8},
    {"name": "ingest", "grace_seconds": 15, "finalize_delay_seconds": 0.4},
    {"name": "api",    "grace_seconds": 15, "finalize_delay_seconds": 0.6},
    {"name": "db",     "grace_seconds": 15, "finalize_delay_seconds": 0.0}
  ],
  "edges": [
    {"caller": "web", "callee": "api"},
    {"caller": "worker", "callee": "api"},
    {"caller": "ingest", "callee": "api"},
    {"caller": "api", "callee": "db"}
  ]
}
```

### 示例二：超时强停 + 忽略 SIGTERM

```json
{
  "name": "grace-timeout-kill-drill",
  "parallel_limit": 3,
  "services": [
    {"name": "slow",      "grace_seconds": 1.2, "finalize_delay_seconds": 6.0},
    {"name": "stubborn",  "grace_seconds": 1.0, "ignore_sigterm": true},
    {"name": "down",      "grace_seconds": 10, "finalize_delay_seconds": 0.3},
    {"name": "store",     "grace_seconds": 10, "finalize_delay_seconds": 0.0}
  ],
  "edges": [
    {"caller": "slow", "callee": "down"},
    {"caller": "down", "callee": "store"}
  ]
}
```

`slow` 收尾延时 6s > 宽限 1.2s，会在收尾 sleep 中被 SIGKILL；`stubborn` 直接忽略
SIGTERM，1.0s 后被 SIGKILL；二者被回收后，下游 `down → store` 仍按顺序正常收尾，
证明“被强停的进程也算实际退出，照样解锁下游”。

### 示例三：成环（应被 400 拒绝整轮）

```json
{
  "name": "cycle",
  "parallel_limit": 2,
  "services": [{"name": "a", "grace_seconds": 5}, {"name": "b", "grace_seconds": 5}],
  "edges": [{"caller": "a", "callee": "b"}, {"caller": "b", "callee": "a"}]
}
```

## 5. 临时复测环境（演练后的临时复测申请）

关停演练完成后，值班员在 `/docs` 选一个入口申请临时复测环境。语义与需求逐条对应：

| 需求 | 实现 |
| --- | --- |
| 选一个入口申请，提交后先拿到申请号 | `POST /api/retest/applications` 同步返回 12 位 `application_id`（状态 `provisioning`），领用在后台任务进行 |
| 沿原调用图拉起入口和缺少的样例进程 | 对入口做调用图传递闭包（入口 + 全部层级 callee），按拓扑序（callee 优先）只拉起当前缺失的服务 |
| 依赖通过实际 HTTP 探活后才启动调用方 | 每个进程拉起后轮询 `GET /health`，必须收到 `200 + {"ok": true}` 才置 `running`，随后才启动它的调用方；样例支持 `startup_delay_seconds` 制造真实未就绪窗口 |
| 同轮多笔申请共用同一服务进程 | 进程按服务名全局唯一（`RetestManager.instances`），`running/starting` 的实例被后续申请直接复用，`holders` 记录全部持有申请 |
| 凭申请号查领用进度、各服务运行状态和 PID | `GET /api/retest/applications/{id}` 返回每个服务的 `status/pid/port/就绪时刻/持有者`，并给出 `entry_health_url` |
| 依赖链全部就绪后可向入口实发 /health | 申请到 `ready` 后对 `entry_health_url` 发真实 HTTP GET（e2e 实测 `mode=retest`） |
| 启动失败指出出错服务并释放该笔占用 | 任一服务探活超时或进程提前退出，申请置 `failed`，带 `failed_service/error`，自动从全部服务 `holders` 移除该申请 |
| 启动中也可归还，归还后始终显示已归还 | `POST .../return` 幂等；`returned` 为永久终态，重复调用保持 `returned` 与 `returned_at` |
| 后续启动只依据仍有效的申请，其他申请的进程继续运行 | 回收只统计 `provisioning/ready` 的有效申请；已归还/失败申请不持有进程，但仍被其他有效申请引用的进程不回收 |
| 无人使用的进程最迟在可配置空闲时限到期时开始回收，回收前可供复用 | `RETEST_IDLE_TIMEOUT_SECONDS`（默认 30s）；空闲期内新申请命中即复用并刷新计时；到期派发后台回收任务，状态 `reclaiming` |
| 已开始回收的进程实际退出后才能重新拉起同名服务 | 同名服务的启动/回收共用一把 `gate`；`reclaiming` 的新申请在 gate 上等待，`wait()` 回收（状态 `exited`）后才同名重启，新进程获得新 PID |

### 5.1 状态机

- 申请 `RetestApplication.status`：`provisioning → ready`，异常 `failed`，或 `returned`（终态）。
- 服务进程 `ServiceInstance.status`：`starting → running → reclaiming → exited`；启动异常为 `failed`。
- 回收流程：`reclaiming` → SIGTERM（复测进程默认忽略，仅留痕）→ 宽限 `RETEST_RECLAIM_GRACE_SECONDS`
  → SIGKILL → `wait()` 确认实际退出 → `exited`。回收任务在后台并行执行，不阻塞空闲扫描循环。

### 5.2 在 /docs 或仪表盘完成一次复测

1. `PUT /api/retest/catalog` 配置复测服务目录（服务 + 调用关系，成环/自环/悬空边 → 400）；
2. `POST /api/retest/applications`，body `{"entry": "gateway"}`，记录返回的 `application_id`；
3. 轮询 `GET /api/retest/applications/{id}` 看 `provisioning → ready` 与每服务 PID；
4. 对 `entry_health_url` 实发 `GET /health` 复测；
5. `POST /api/retest/applications/{id}/return` 归还；进程在空闲时限到期后自动回收。
   首页仪表盘 ④⑤⑥ 三个面板提供等价的图形操作与 1.5s 轮询。

### 5.3 关键并发设计（修复过的真实缺陷）

早期实现把回收（SIGTERM→宽限→SIGKILL→wait）直接 `await` 在空闲扫描循环里，单个服务
5s 宽限会阻塞整个循环，使多个到期服务**串行排队**（实测三服务最后一个延迟到 ~13s 才开始回收）。
现改为扫描循环只负责判定并 `create_task(_reclaim_guarded)` 派发，回收在后台并行进行；
同名互斥与“实际退出后才能重启”由每服务 `gate` 保证，`_reclaim_inflight` 防止重复派发。
修复后实测三服务均在空闲 **3.00s** 并行进入回收、**1.01s** 内退出。

## 6. API 一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/` | 单文件仪表盘（演练 + 复测） |
| GET | `/docs`、`/openapi.json` | Swagger 文档与 OpenAPI 描述 |
| GET | `/api/health` | 控制面健康检查（Compose healthcheck 用） |
| GET | `/api/examples` | 可粘贴示例（演练三份 + 复测目录一份） |
| POST | `/api/drills` | 创建并校验演练（成环/非法 → 400） |
| GET | `/api/drills` | 演练摘要列表 |
| GET | `/api/drills/{id}` | 完整状态与结果（每服务信号时刻/回执/退出原因/事件） |
| POST | `/api/drills/{id}/start` | 拉起子进程并开始编排（仅 `created` 可启动，否则 409） |
| POST | `/api/drills/{id}/cancel` | 取消：对存活子进程发 SIGKILL |
| GET | `/api/drills/{id}/services/{name}/logs?tail=` | 子进程日志末尾 |
| POST | `/api/drills/{id}/services/{name}/report` | 样例回传收尾报告（自动） |
| POST | `/api/drills/{id}/services/{name}/progress` | 样例进度回调（如收尾开始，自动） |
| PUT | `/api/retest/catalog` | 配置复测服务目录（成环/自环/悬空边 → 400） |
| GET | `/api/retest/catalog` | 查看目录、callers/callees 与拓扑序、空闲时限 |
| POST | `/api/retest/applications` | 选入口申请临时复测，立即返回申请号（未知入口 400，无目录 409） |
| GET | `/api/retest/applications` | 全部复测申请（最新在前） |
| GET | `/api/retest/applications/{id}` | 凭申请号查领用进度、各服务状态/PID/端口/持有者、入口 health URL |
| POST | `/api/retest/applications/{id}/return` | 归还申请（幂等，始终显示已归还） |
| GET | `/api/retest/services` | 全部复测进程总览（状态/PID/端口/持有者/回收时刻） |
| GET | `/api/retest/services/{name}/logs?tail=` | 复测服务子进程日志末尾 |

回执数据有**双通道**：样例收尾后 HTTP 回调控制面；同时把报告写到
`runs/<id>/reports/<service>.json`，编排器在进程回收时若没收到 HTTP 回调会读文件兜底。

## 7. 实测记录（本环境真实执行）

环境：Linux 7.0 / Python 3.11.2 / FastAPI 0.165.0 / uvicorn 0.55.0 / httpx 0.29.0，
控制面以 `python3 -m uvicorn app.main:app --port 8000` 真实运行，样例为真实子进程。

### 7.1 自动化测试

- `python3 -m pytest tests/ -q` → **19 passed**：
  - 演练：图环检测/方向映射、API 400/201/404/409、TestClient 文档可达、真实 `alpha→beta` 双子进程链路；
  - 复测：拓扑序/传递闭包（gateway 闭包含 api/db、不含 worker）、目录环检测 400、
    API 校验（无目录 409、未知入口 400、404、幂等归还）、真实多进程的共享/归还/交错回收/失败释放。
- `python3 scripts/e2e_check.py http://127.0.0.1:8000` → 演练 **54 通过 / 0 失败**，
  覆盖：环/自环/悬空边 400（5 项）；并行场景全部服务干净退出、回执与被调方收信交叉一致、
  顺序约束、并行峰值=2 且不超过上限、前两个入口 SIGTERM 相差 1ms、日志与 /docs（39 项）；
  强停场景的宽限误差、退出码 -9、两种强停原因、下游解锁与干净收尾（14 项）；无残留进程。
- `python3 scripts/retest_e2e_check.py http://127.0.0.1:8000` → 复测 **38 通过 / 0 失败**，
  覆盖：/docs 与 OpenAPI 入口、目录成环 400、拓扑序、申请即返回申请号、依赖先探活（含 0.8s
  预热窗口实测 ~1.3s 才就绪）、入口实发 /health、两笔申请共享 api/db 同 PID 且持有者正确、
  归还幂等且他笔申请的进程继续运行、空闲到期 reclaiming→exited、回收后同名重启得新 PID、
  全部回收后可再拉起、日志留痕、无残留进程。

### 7.2 临时复测实测要点（真实子进程，空闲时限 3s、回收宽限 1s）

- **共享依赖**：申请 `gateway`（拉起 gateway/api/db）后再申请 `worker`，api/db 直接复用、
  PID 全程不变，仅新拉起 worker；api 的 `holders` 恰为两笔申请号。
- **探活顺序**：`db.ready_at <= api.ready_at <= gateway.ready_at`；db 配 0.8s 预热，
  实测 started→ready 约 1.3s，证明控制面在做真实 HTTP 探活等待而非假设拉起即就绪。
- **归还/领用交错**：归还第一笔后其独占的 gateway 在空闲期内仍 `running` 可复用，
  而 api/db 因第二笔仍有效始终不回收；第二笔归还后四个进程才全部退出。
- **回收门控**：在 gateway 处于 `reclaiming` 的瞬间提交新申请，0.2s 后查到的仍是旧 PID，
  等旧进程 `wait()` 实际退出后才以新 PID 同名重启（实测旧 954 → 新 960）。
- **并行回收（缺陷修复验证）**：三服务同时空闲，均在 **3.00s** 并行进入回收、**1.01s** 内退出；
  修复前因回收阻塞扫描循环，最后一个服务要到 ~13s 才开始回收。
- **启动失败**：预热 8s 的 `slow` 配 1.5s 探活时限，申请稳定进入 `failed`，
  `failed_service=slow` 且 `holders` 已清空，失败进程被 SIGKILL 不阻碍后续同名重启。

### 7.3 并行收尾实测时间线（drill `7551c1373fab`，limit=2，相对首个 SIGTERM）

| 服务 | SIGTERM | SIGKILL | 退出 | 退出码 | 退出原因 | 写入回执 |
| --- | --- | --- | --- | --- | --- | --- |
| web | 0 ms | — | 1632 ms | 0 | clean_exit_after_final_writes | → api 200 OK，56.4ms |
| worker | 1 ms | — | 1186 ms | 0 | clean_exit_after_final_writes | → api 200 OK，58.4ms |
| ingest | 1187 ms | — | 1974 ms | 0 | clean_exit_after_final_writes | → api 200 OK，45.8ms |
| api | 1976 ms | — | 3036 ms | 0 | clean_exit_after_final_writes | → db 200 OK，59.7ms |
| db | 3038 ms | — | 3423 ms | 0 | clean_exit_after_final_writes | 无下游 |

关键观测：

- `web` 与 `worker` 在 t≈0 同时收到 SIGTERM（相差 1ms）；`ingest` 因名额=2 排队，
  在 `worker` 于 1186ms 退出、名额释放后的 **1187ms** 才发出 SIGTERM —— 名额确在退出确认后复用；
- `api` 的 SIGTERM（1976ms）晚于最后一个 caller `ingest` 的退出（1974ms）；
  `db` 的 SIGTERM（3038ms）晚于 `api` 退出（3036ms）；
- 用 `[SIGTERM, exit]` 区间重建并发，峰值重叠 = 2，全程不超过 `parallel_limit=2`；
- `api` 实际收到 web/worker/ingest 三笔写入（回执序号 1/2/3），`db` 收到 api 一笔，
  与各服务回传的回执完全交叉吻合；所有写入均一次成功（本地 loopback 延迟约 46–62ms，
  其中主要是 httpx/uvicorn 连接与 JSON 开销）。

### 7.4 超时强停实测时间线（drill `e5768face4a2`，limit=3）

| 服务 | 配置 | SIGTERM | SIGKILL | 退出 | 码 | 退出原因 |
| --- | --- | --- | --- | --- | --- | --- |
| slow | grace=1.2s, delay=6s | 0 ms | 1201 ms | 1214 ms | -9 | sigkill_after_grace__finalize_incomplete |
| stubborn | grace=1.0s, ignore_sigterm | 1 ms | 1001 ms | 1013 ms | -9 | sigkill_after_grace__sigterm_ignored |
| down | grace=10s, delay=0.3s → store | 1216 ms | — | 1969 ms | 0 | clean_exit_after_final_writes（→ store 200 OK） |
| store | 无下游 | 1970 ms | — | 2355 ms | 0 | clean_exit_after_final_writes |

- `slow` 的 SIGTERM→SIGKILL 实测 **1.201s**（= 宽限 1.2s），日志停在
  “收尾延时 6.0s” 的 sleep 中，无任何回执；
- `stubborn` 记录 “收到 SIGTERM，但配置为 ignore_sigterm，已忽略”，
  SIGTERM→SIGKILL **1.000s**，码 -9；
- `down` 在 `slow` 被 SIGKILL 回收（1214ms）后的 1216ms 收到 SIGTERM 并正常完成写入；
  `store` 同理在 `down` 退出后启动 —— 强停路径同样正确推进图。
- 两轮 e2e 结束后 `pgrep -af sample_service.py` 无残留。

原始证据：`runs/<drill_id>/drill.json`（完整状态/事件/回执）与
`runs/<drill_id>/logs/*.log`（子进程原始日志）。

### 7.5 Docker 路径的已做验证与未做项

- `docker-compose.yml` 与 `Dockerfile` 已通过 YAML 解析与人工核对；
- 已按 `requirements.txt` 在干净 virtualenv 中全新安装锁定依赖并成功导入
  `fastapi/uvicorn/httpx/pydantic`（与本机实测版本一致）；
- **未做**：本沙箱无 docker/podman 运行时且无 root，无法实际 `docker compose up --build`。
  镜像内启动命令、Python 版本与依赖和本地实测完全一致，预期可直接运行；
  在装有 Docker 的环境执行 `docker compose up --build` 后，可用
  `python3 scripts/e2e_check.py http://localhost:8000`（或在容器内
  `docker compose exec orchestrator python scripts/e2e_check.py http://127.0.0.1:8000`）复验。

## 8. 复现实验命令

```bash
# 终端 1：启动控制面（缩短复测空闲时限便于观测回收）
RETEST_IDLE_TIMEOUT_SECONDS=3 RETEST_RECLAIM_GRACE_SECONDS=1 ./scripts/run_local.sh

# 终端 2：自动化测试（19 项，含真实多进程复测）
python3 -m pytest tests/ -q

# 终端 3：演练端到端三场景（54 项）
python3 scripts/e2e_check.py http://127.0.0.1:8000

# 终端 4：临时复测端到端（38 项：共享依赖、归还/领用交错、空闲回收门控）
python3 scripts/retest_e2e_check.py http://127.0.0.1:8000

# 或用 /docs / 浏览器仪表盘手工操作：
#   http://127.0.0.1:8000/docs
#   http://127.0.0.1:8000/
```

## 9. 做成了什么 / 待补

**已做成**

- FastAPI 控制面 + 中文 OpenAPI（/docs 可直接填写全部参数）+ 单文件实时仪表盘（演练 + 复测）；
- 配置驱动的真实子进程样例服务：可设收尾延时、可忽略 SIGTERM、依赖写入重试与成功回执校验；
- 严格的方向化关停顺序（caller 全部实际退出才停 callee）、DAG 环检测整轮 400 拒绝；
- 每服务独立宽限计时、到期 SIGKILL、信号时刻/截止时刻/强杀时刻/退出码/退出原因全采集；
- 并行名额信号量与“回收后释放”语义，时间区间可证明并行度与上限；
- 回执 HTTP 回调 + 报告文件双通道、接收侧写入留痕，可交叉核对；
- 每轮产物落盘 `runs/<id>/`（drill.json、日志、报告），提供日志查询 API；
- **临时复测环境（本次新增，`app/retest.py`）**：
  - 复测服务目录（DAG 校验）+ 入口申请即返回申请号，后台沿调用图拓扑拉起入口闭包中缺失进程；
  - 依赖必须通过**实际 HTTP /health 探活**后才启动调用方（预热延时制造真实未就绪窗口）；
  - 同名进程全局复用，多笔申请共用同一服务进程，`holders` 跟踪全部有效申请；
  - 凭申请号查领用进度、各服务状态/PID/端口，就绪后可对入口实发 /health；
  - 启动失败指出出错服务并自动释放占用；归还幂等且永久显示已归还；
  - 可配置空闲时限（`RETEST_IDLE_TIMEOUT_SECONDS`）到期后台并行回收，回收前可复用；
  - 同名启动/回收以 gate 互斥，已开始回收的进程**实际退出 wait 回收后**才能同名重启（新 PID）；
  - 复测状态持续落盘 `runs/retest/retest-state.json`，子进程日志在 `runs/retest/logs/`；
- Dockerfile（非 root、healthcheck、层缓存）与 docker-compose.yml（卷持久化、复测时限环境变量）；
- **19 项 pytest + 演练 54 项 + 复测 38 项 e2e 断言全部通过**，并实测了共享依赖、归还/领用交错、
  空闲并行回收与回收门控，以及演练的并行收尾与两类超时强停。

**待补 / 已知边界**

- 本环境无容器运行时，Docker Compose 仅完成 YAML 静态校验与依赖干净安装验证，**未实际 `compose up`**；
  需在有 Docker 的机器上跑一次并回贴结果（复测进程与控制面同容器，启动命令与本地实测一致）；
- 状态目前保存在控制面进程内存 + 落盘 JSON，控制面重启后不恢复可操作状态（文件仍在，复测目录需重新 PUT）；
- 暂未提供 SSE/WebSocket 推送（仪表盘靠 1~1.5s 轮询）、鉴权、多用户/多轮并发隔离配额；
- 样例写入目标固定为同机 loopback；若要演练跨主机/跨容器网络，需要把端口与网络拓扑
  改成真实服务发现，并把编排器进程管理从本地 Popen 扩展为容器/远程进程适配器；
- 复测回收目前统一走 SIGTERM（复测进程忽略）→ 宽限 → SIGKILL；若未来样例需要优雅下线，
  可在 retest 模式补一套与演练不同的轻量收尾钩子；
- “写入最终失败 → 码 2” 路径已有代码与分类，但演练 e2e 未专门构造一个持续拒绝写入的依赖场景；
- 未做 CI 配置（可加 GitHub Actions 跑 pytest + 两套 e2e + `docker compose config`/build）。
