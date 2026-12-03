"""临时复测环境编排核心。

关停演练结束后，值班员凭“复测申请”临时拉起一条调用链做复测。本模块负责：

1. 复测服务目录（服务清单 + 调用关系，DAG 校验复用 app/graph.py）；
2. 申请受理：提交即返回申请号，后台沿调用图拉起“入口 + 缺失的样例进程”；
3. 启动顺序：被依赖方（callee）先启动，且必须通过**实际 HTTP /health 探活**后，
   调用方才会被拉起；同轮多笔申请共用同一服务进程（按服务名全局复用）；
4. 领用/归还：凭申请号查领用进度与每个服务的运行状态/PID；归还后始终显示已归还；
   后续启动只依据仍有效的申请，其他申请需要的进程继续运行；
5. 空闲回收：无人使用的进程最迟在可配置空闲时限（RETEST_IDLE_TIMEOUT_SECONDS）
   到期时开始回收，回收前可供新申请复用；已开始回收（reclaiming）的进程必须
   **实际退出并被 wait 回收**后，才能重新拉起同名服务。

进程模型与演练一致：每个服务是控制面拉起的真实 Python 子进程
（app/sample_service.py，SERVER_MODE=retest），监听 127.0.0.1 随机端口。
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import socket
import subprocess
import sys
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx

from .graph import build_retest_graph
from .schemas import RetestApplicationCreate, RetestCatalog
from .schemas import RetestServiceSpec

BASE_DIR = Path(__file__).resolve().parent.parent
APP_DIR = Path(__file__).resolve().parent
RUNS_DIR = Path(os.environ.get("DRILL_RUNS_DIR", str(BASE_DIR / "runs")))
RETEST_DIR = RUNS_DIR / "retest"
SAMPLE_SCRIPT = APP_DIR / "sample_service.py"

# 空闲回收时限（秒）：进程最后一次被有效申请引用的时刻起，最迟此时长后开始回收。
IDLE_TIMEOUT_SECONDS = float(os.environ.get("RETEST_IDLE_TIMEOUT_SECONDS", "30") or "30")
# 回收时 SIGTERM -> SIGKILL 的宽限（复测进程默认忽略 SIGTERM，主要走 SIGKILL）。
RECLAIM_GRACE_SECONDS = float(os.environ.get("RETEST_RECLAIM_GRACE_SECONDS", "5") or "5")
# 后台空闲扫描间隔。
SWEEP_INTERVAL_SECONDS = float(os.environ.get("RETEST_SWEEP_INTERVAL_SECONDS", "1") or "1")
# 单次 /health 探活超时与轮询间隔。
PROBE_TIMEOUT = 1.0
PROBE_INTERVAL = 0.2


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def monotonic() -> float:
    return time.monotonic()


def free_tcp_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])
    finally:
        sock.close()


def topo_order(names: list[str], callees: dict[str, list[str]]) -> list[str]:
    """按 callee 优先返回拓扑序（被依赖方排在调用方之前）。"""
    visited: set[str] = set()
    order: list[str] = []

    def visit(n: str) -> None:
        if n in visited:
            return
        visited.add(n)
        for dep in callees.get(n, []):
            visit(dep)
        order.append(n)

    for n in names:
        visit(n)
    return order


def transitive_closure(entry: str, callees: dict[str, list[str]]) -> list[str]:
    """入口沿调用图需要的全部服务（入口自身 + 全部层级依赖），拓扑序返回。"""
    needed: set[str] = set()
    stack = [entry]
    while stack:
        cur = stack.pop()
        if cur in needed:
            continue
        needed.add(cur)
        stack.extend(callees.get(cur, []))
    return [n for n in topo_order(sorted(needed), callees) if n in needed]


# ============================================================ 数据结构
@dataclass
class ServiceInstance:
    """一个服务名对应的（至多一个）可复用进程实例。"""

    name: str
    spec: RetestServiceSpec
    port: int
    log_path: Path
    status: str = "starting"  # starting / running / reclaiming / exited / failed
    pid: int | None = None
    proc: asyncio.subprocess.Process | None = None
    log_handle: Any = None
    error: str | None = None
    started_at: str | None = None
    ready_at: str | None = None
    reclaim_started_at: str | None = None
    exited_at: str | None = None
    exit_code: int | None = None
    # 单调时钟：最近一次被有效申请“引用”的时刻，用于空闲时限判定
    last_used_monotonic: float = field(default_factory=monotonic)
    # 申请号集合：当前有哪些有效（provisioning/ready）申请在用它
    holders: set[str] = field(default_factory=set)
    events: list[dict] = field(default_factory=list)
    # 启动协调：同一服务名同时只允许一个启动/回收流程
    gate: asyncio.Lock = field(default_factory=asyncio.Lock)

    def add_event(self, event: str, **detail: Any) -> None:
        self.events.append({"at": now_iso(), "event": event, **detail})

    def is_live(self) -> bool:
        return self.status in ("starting", "running", "reclaiming")

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "status": self.status,
            "pid": self.pid,
            "port": self.port,
            "error": self.error,
            "started_at": self.started_at,
            "ready_at": self.ready_at,
            "reclaim_started_at": self.reclaim_started_at,
            "exited_at": self.exited_at,
            "exit_code": self.exit_code,
            "holders": sorted(self.holders),
            "startup_delay_seconds": self.spec.startup_delay_seconds,
            "events": self.events,
        }


@dataclass
class RetestApplication:
    """一笔临时复测环境申请。"""

    id: str
    entry: str
    note: str
    startup_timeout: float
    created_at: str
    status: str = "provisioning"  # provisioning / ready / failed / returned
    note_text: str = ""
    error: str | None = None
    failed_service: str | None = None
    ready_at: str | None = None
    returned_at: str | None = None
    # 本笔申请需要的服务（入口闭包，拓扑序）
    services: list[str] = field(default_factory=list)
    task: asyncio.Task | None = None
    events: list[dict] = field(default_factory=list)

    def add_event(self, event: str, **detail: Any) -> None:
        self.events.append({"at": now_iso(), "event": event, **detail})

    @property
    def active(self) -> bool:
        """有效申请：仍在领用中或已就绪但未归还。"""
        return self.status in ("provisioning", "ready")

    def to_dict(self, instances: dict[str, ServiceInstance] | None = None) -> dict[str, Any]:
        out: dict[str, Any] = {
            "application_id": self.id,
            "entry": self.entry,
            "note": self.note,
            "status": self.status,
            "error": self.error,
            "failed_service": self.failed_service,
            "created_at": self.created_at,
            "ready_at": self.ready_at,
            "returned_at": self.returned_at,
            "startup_timeout_seconds": self.startup_timeout,
            "services": list(self.services),
            "events": self.events,
        }
        if instances is not None:
            out["service_states"] = [
                instances[name].to_dict() for name in self.services if name in instances
            ]
            entry_inst = instances.get(self.entry)
            if entry_inst is not None:
                out["entry_health_url"] = f"http://127.0.0.1:{entry_inst.port}/health"
        return out


# ============================================================ 管理器
class RetestManager:
    def __init__(self) -> None:
        self.catalog: RetestCatalog | None = None
        self.catalog_set_at: str | None = None
        self.names: list[str] = []
        self.callers: dict[str, list[str]] = {}
        self.callees: dict[str, list[str]] = {}
        self.topo: list[str] = []
        self.specs: dict[str, RetestServiceSpec] = {}

        self.instances: dict[str, ServiceInstance] = {}
        self.applications: dict[str, RetestApplication] = {}

        self._global_lock = asyncio.Lock()
        self._sweeper_task: asyncio.Task | None = None
        # 正在执行的后台回收任务，关闭时统一等待，避免任务悬挂
        self._reclaim_tasks: set[asyncio.Task] = set()
        # 已派发回收任务的服务名，防止同一实例在拿到 gate 前被重复派发
        self._reclaim_inflight: set[str] = set()
        self._state_path = RETEST_DIR / "retest-state.json"

        RETEST_DIR.mkdir(parents=True, exist_ok=True)
        (RETEST_DIR / "logs").mkdir(parents=True, exist_ok=True)

    # ------------------------------------------------------------ 目录
    def set_catalog(self, catalog: RetestCatalog) -> dict[str, Any]:
        names, callers, callees = build_retest_graph(catalog.services, catalog.edges)
        self.catalog = catalog
        self.catalog_set_at = now_iso()
        self.names = names
        self.callers = callers
        self.callees = callees
        self.topo = topo_order(names, callees)
        self.specs = {s.name: s for s in catalog.services}
        self.add_catalog_event("catalog_updated", service_count=len(names))
        self._persist_state()
        return self.catalog_dict()

    def add_catalog_event(self, event: str, **detail: Any) -> None:
        # 目录事件落到状态文件里的独立事件流
        self._catalog_events.append({"at": now_iso(), "event": event, **detail})
        self._persist_state()

    @property
    def _catalog_events(self) -> list[dict]:
        if not hasattr(self, "_catalog_events_storage"):
            self._catalog_events_storage: list[dict] = []
        return self._catalog_events_storage

    def catalog_dict(self) -> dict[str, Any]:
        if self.catalog is None:
            return {"configured": False, "services": [], "edges": [], "topo_order": []}
        return {
            "configured": True,
            "updated_at": self.catalog_set_at,
            "services": [s.model_dump() for s in self.catalog.services],
            "edges": [e.model_dump() for e in self.catalog.edges],
            "callers": self.callers,
            "callees": self.callees,
            "topo_order": self.topo,
            "idle_timeout_seconds": IDLE_TIMEOUT_SECONDS,
            "events": list(self._catalog_events),
        }

    def _require_catalog(self) -> None:
        if self.catalog is None:
            raise LookupError("复测服务目录尚未配置，请先 PUT /api/retest/catalog")

    # ------------------------------------------------------------ 申请
    async def create_application(self, payload: RetestApplicationCreate) -> RetestApplication:
        self._require_catalog()
        if payload.entry not in self.specs:
            raise KeyError(payload.entry)

        app_id = uuid.uuid4().hex[:12]
        needed = transitive_closure(payload.entry, self.callees)
        app = RetestApplication(
            id=app_id,
            entry=payload.entry,
            note=payload.note,
            note_text=payload.note,
            startup_timeout=payload.startup_timeout_seconds,
            created_at=now_iso(),
            services=needed,
        )
        app.add_event("application_created", entry=payload.entry, needed=needed)

        async with self._global_lock:
            self.applications[app_id] = app
            # 立即把申请登记为各服务的持有者：后续空闲回收只看仍有效的申请
            for name in needed:
                inst = self.instances.get(name)
                if inst is not None and inst.is_live():
                    inst.holders.add(app_id)
                    inst.last_used_monotonic = monotonic()
                    inst.add_event("holder_attached", application_id=app_id)
            self._persist_state()

        app.task = asyncio.create_task(self._provision(app))
        self._ensure_sweeper()
        return app

    def get_application(self, app_id: str) -> RetestApplication | None:
        return self.applications.get(app_id)

    def list_applications(self) -> list[dict]:
        out = [a.to_dict() for a in self.applications.values()]
        out.sort(key=lambda a: a["created_at"], reverse=True)
        return out

    async def return_application(self, app_id: str) -> RetestApplication:
        """归还一笔申请：始终幂等，归还后状态永久为 returned。"""
        app = self.applications.get(app_id)
        if app is None:
            raise KeyError(app_id)
        if app.status == "returned":
            return app
        app.status = "returned"
        app.returned_at = now_iso()
        app.add_event("application_returned")
        # 释放该笔占用；进程是否立即回收交给空闲扫描按仍有效申请判定
        for name in app.services:
            inst = self.instances.get(name)
            if inst is not None and app_id in inst.holders:
                inst.holders.discard(app_id)
                inst.add_event("holder_detached", application_id=app_id)
        self._persist_state()
        return app

    # ------------------------------------------------------------ 领用流水线
    async def _provision(self, app: RetestApplication) -> None:
        """后台任务：按拓扑序（callee 优先）拉起入口闭包中缺失的进程。"""
        try:
            app.add_event("provision_started", order=app.services)
            for name in app.services:
                inst = await self._ensure_service(name, app)
                if inst.status != "running":
                    # 启动失败：指出出错服务，释放该笔占用
                    app.status = "failed"
                    app.failed_service = name
                    app.error = inst.error or f"服务 {name} 未能通过 HTTP 健康探活"
                    app.add_event(
                        "provision_failed",
                        failed_service=name,
                        error=app.error,
                    )
                    self._release_holders(app)
                    self._persist_state()
                    return
                # 该服务已就绪，刷新本申请的占用时间
                inst.holders.add(app.id)
                inst.last_used_monotonic = monotonic()
                app.add_event("service_ready", service=name, pid=inst.pid, port=inst.port)
                self._persist_state()

            app.status = "ready"
            app.ready_at = now_iso()
            app.add_event("provision_ready", entry=app.entry)
            self._persist_state()
        except asyncio.CancelledError:
            app.add_event("provision_cancelled")
            raise
        except Exception as exc:  # 防御：任何意外都要让申请进入终态并释放占用
            app.status = "failed"
            app.error = f"{type(exc).__name__}: {exc}"
            app.add_event("provision_exception", error=app.error)
            self._release_holders(app)
            self._persist_state()

    def _release_holders(self, app: RetestApplication) -> None:
        for name in app.services:
            inst = self.instances.get(name)
            if inst is not None and app.id in inst.holders:
                inst.holders.discard(app.id)
                inst.add_event("holder_detached", application_id=app.id, reason="provision_failed")

    async def _ensure_service(self, name: str, app: RetestApplication) -> ServiceInstance:
        """返回一个 running 的服务实例；必要时在同名 gate 上串行拉起/等待。

        同名服务的所有启动/回收都串行在同一把 gate 上：
        - running  -> 直接复用（多笔申请共用一个进程）；
        - starting -> 等待持有者完成探活，再双检复用；
        - reclaiming/exited/failed -> 等旧流程实际退出（gate 释放）后同名重启。
        """
        for _ in range(2):  # 最多两轮：等锁后若被他人先行拉起则直接返回
            async with self._global_lock:
                inst = self.instances.get(name)
                if inst is not None and inst.status == "running":
                    inst.holders.add(app.id)
                    inst.last_used_monotonic = monotonic()
                    return inst
                if inst is not None:
                    gate = inst.gate
                    just_created = False
                else:
                    inst = ServiceInstance(
                        name=name,
                        spec=self.specs[name],
                        port=free_tcp_port(),
                        log_path=RETEST_DIR / "logs" / f"{name}.log",
                    )
                    inst.status = "starting"
                    self.instances[name] = inst
                    gate = inst.gate
                    just_created = True

            async with gate:
                cur = self.instances.get(name)
                # 双检 1：等锁期间已被别的申请拉起并探活成功
                if cur is not None and cur.status == "running":
                    cur.holders.add(app.id)
                    cur.last_used_monotonic = monotonic()
                    return cur
                # 双检 2：已有另一个启动流程在跑（starting），本轮让出后下一轮重入等待
                if cur is not None and cur is not inst and cur.status == "starting":
                    continue
                return await self._spawn_service(name, app, precreated=inst if just_created else None)

        # 理论上不可达：两轮后仍未拿到 running 实例
        raise RuntimeError(f"服务 {name} 启动协调异常")

    async def _spawn_service(
        self, name: str, app: RetestApplication, precreated: ServiceInstance | None = None
    ) -> ServiceInstance:
        """拉起一个真实子进程，并以实际 HTTP 探活等待就绪。"""
        spec = self.specs[name]
        if precreated is not None:
            inst = precreated
            port = inst.port
            log_path = inst.log_path
        else:
            port = free_tcp_port()
            log_path = RETEST_DIR / "logs" / f"{name}.log"
            inst = ServiceInstance(
                name=name, spec=spec, port=port, log_path=log_path
            )

        # 依赖 URL：此时全部 callee 必须已 running（拓扑序保证）
        deps_env = [
            {"name": dep, "url": f"http://127.0.0.1:{self.instances[dep].port}"}
            for dep in self.callees.get(name, [])
        ]
        env = os.environ.copy()
        env.update(
            {
                "SERVICE_NAME": name,
                "SERVICE_PORT": str(port),
                "DRILL_ID": "retest",
                "ORCHESTRATOR_URL": os.environ.get(
                    "ORCHESTRATOR_BASE_URL", "http://127.0.0.1:8000"
                ).rstrip("/"),
                "DRILL_RUNS_DIR": str(RUNS_DIR),
                "DEPS_JSON": json.dumps(deps_env, ensure_ascii=False),
                "SERVER_MODE": "retest",
                "STARTUP_DELAY_SECONDS": str(spec.startup_delay_seconds),
                "FINALIZE_DELAY_SECONDS": "0",
                "IGNORE_SIGTERM": "1",
                "PYTHONUNBUFFERED": "1",
                "PYTHONPATH": str(BASE_DIR) + os.pathsep + env.get("PYTHONPATH", ""),
            }
        )

        log_handle = log_path.open("ab")
        inst.log_handle = log_handle
        inst.holders.add(app.id)
        inst.started_at = now_iso()
        inst.add_event("spawning", port=port, startup_delay=spec.startup_delay_seconds)
        self.instances[name] = inst
        self._persist_state()

        try:
            proc = await asyncio.create_subprocess_exec(
                sys.executable,
                str(SAMPLE_SCRIPT),
                cwd=str(BASE_DIR),
                env=env,
                stdout=log_handle,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        except Exception as exc:
            inst.status = "failed"
            inst.error = f"{type(exc).__name__}: {exc}"
            inst.add_event("spawn_failed", error=inst.error)
            try:
                log_handle.close()
            except Exception:
                pass
            self._persist_state()
            return inst

        inst.proc = proc
        inst.pid = proc.pid
        inst.add_event("process_spawned", pid=proc.pid)
        self._persist_state()

        # 实际 HTTP 探活：/health 返回 200 + ok 才算就绪；期间进程提前退出则立即失败
        deadline = monotonic() + app.startup_timeout
        async with httpx.AsyncClient(timeout=PROBE_TIMEOUT) as client:
            while monotonic() < deadline:
                if proc.returncode is not None:
                    inst.status = "failed"
                    inst.error = (
                        f"服务 {name} 子进程提前退出(exit={proc.returncode})，"
                        f"日志末尾: {self._log_tail(name, 12)}"
                    )
                    inst.exit_code = proc.returncode
                    inst.exited_at = now_iso()
                    inst.add_event("process_exited_early", exit_code=proc.returncode)
                    try:
                        log_handle.close()
                        inst.log_handle = None
                    except Exception:
                        pass
                    self._persist_state()
                    return inst
                try:
                    resp = await client.get(f"http://127.0.0.1:{port}/health")
                    if resp.status_code == 200 and resp.json().get("ok") is True:
                        inst.status = "running"
                        inst.ready_at = now_iso()
                        inst.last_used_monotonic = monotonic()
                        inst.add_event("health_ok", pid=proc.pid)
                        self._persist_state()
                        return inst
                except Exception:
                    pass
                await asyncio.sleep(PROBE_INTERVAL)

        # 探活超时
        inst.status = "failed"
        inst.error = f"服务 {name} 在 {app.startup_timeout}s 内未通过 HTTP /health 探活"
        inst.add_event("health_timeout")
        # 探活超时的进程不再可用，直接 SIGKILL 回收，避免占住同名服务
        await self._kill_and_wait(inst)
        self._persist_state()
        return inst

    # ------------------------------------------------------------ 空闲回收
    def _ensure_sweeper(self) -> None:
        if self._sweeper_task is None or self._sweeper_task.done():
            self._sweeper_task = asyncio.create_task(self._sweep_loop())

    async def _sweep_loop(self) -> None:
        try:
            while True:
                await asyncio.sleep(SWEEP_INTERVAL_SECONDS)
                try:
                    await self._sweep_once()
                except Exception as exc:
                    self._catalog_events.append(
                        {"at": now_iso(), "event": "sweep_error",
                         "error": f"{type(exc).__name__}: {exc}"}
                    )
        except asyncio.CancelledError:
            raise

    async def _sweep_once(self) -> None:
        """回收所有“无有效申请持有且空闲到期”的进程。

        回收（SIGTERM -> 宽限 -> SIGKILL -> wait）作为独立后台任务派发，
        不阻塞扫描循环，避免多个到期服务因单个回收的宽限等待而串行排队；
        同名服务的回收/启动仍由该实例的 gate 互斥，保证实际退出后才能同名重启。
        """
        now = monotonic()
        to_reclaim: list[ServiceInstance] = []
        async with self._global_lock:
            for inst in list(self.instances.values()):
                if inst.status != "running":
                    continue
                # 只依据仍有效的申请；provisioning/ready 的申请都算持有
                active_holders = {
                    hid for hid in inst.holders
                    if (a := self.applications.get(hid)) is not None and a.active
                }
                inst.holders = active_holders
                if active_holders:
                    inst.last_used_monotonic = max(inst.last_used_monotonic, now)
                    continue
                idle_for = now - inst.last_used_monotonic
                if idle_for < IDLE_TIMEOUT_SECONDS:
                    continue
                # 已派发回收任务则跳过，防止同一实例重复回收
                if inst.name in self._reclaim_inflight:
                    continue
                self._reclaim_inflight.add(inst.name)
                to_reclaim.append(inst)
                inst.add_event("reclaim_scheduled", idle_seconds=round(idle_for, 3))

        for inst in to_reclaim:
            task = asyncio.create_task(self._reclaim_guarded(inst))
            self._reclaim_tasks.add(task)
            task.add_done_callback(self._reclaim_tasks.discard)

    async def _reclaim_guarded(self, inst: ServiceInstance) -> None:
        """在服务自己的 gate 内执行回收，并在拿到锁后复检可回收性。"""
        try:
            async with inst.gate:
                cur = self.instances.get(inst.name)
                if cur is None or cur.status != "running":
                    return
                # 等待 gate 期间可能有新申请复用了它：仍被有效申请持有则取消回收
                if any(
                    (a := self.applications.get(hid)) is not None and a.active
                    for hid in cur.holders
                ):
                    cur.last_used_monotonic = monotonic()
                    cur.add_event("reclaim_cancelled_reused")
                    return
                await self._reclaim(cur, reason="idle_timeout")
        finally:
            self._reclaim_inflight.discard(inst.name)

    async def _reclaim(self, inst: ServiceInstance, reason: str) -> None:
        """开始回收：置 reclaiming -> SIGTERM -> 宽限 -> SIGKILL -> wait 实际退出。"""
        inst.status = "reclaiming"
        inst.reclaim_started_at = now_iso()
        inst.add_event("reclaim_started", reason=reason,
                       idle_timeout_seconds=IDLE_TIMEOUT_SECONDS)
        self._persist_state()

        proc = inst.proc
        if proc is not None and proc.returncode is None:
            try:
                proc.send_signal(signal.SIGTERM)
                inst.add_event("sigterm_sent")
            except ProcessLookupError:
                pass
            try:
                await asyncio.wait_for(proc.wait(), timeout=RECLAIM_GRACE_SECONDS)
            except asyncio.TimeoutError:
                try:
                    proc.send_signal(signal.SIGKILL)
                    inst.add_event("sigkill_sent", reason="reclaim_grace_expired")
                except ProcessLookupError:
                    pass
                await proc.wait()

        inst.exit_code = proc.returncode if proc is not None else None
        inst.status = "exited"
        inst.exited_at = now_iso()
        inst.add_event("process_exited", exit_code=inst.exit_code)
        try:
            if inst.log_handle is not None:
                inst.log_handle.close()
                inst.log_handle = None
        except Exception:
            pass
        self._persist_state()

    async def _kill_and_wait(self, inst: ServiceInstance) -> None:
        """启动失败路径的同步回收：SIGKILL 并 wait 到实际退出。"""
        proc = inst.proc
        if proc is not None and proc.returncode is None:
            try:
                proc.send_signal(signal.SIGKILL)
                inst.add_event("sigkill_sent", reason="startup_failed_cleanup")
            except ProcessLookupError:
                pass
            await proc.wait()
        inst.exit_code = proc.returncode if proc is not None else None
        inst.exited_at = now_iso()
        try:
            if inst.log_handle is not None:
                inst.log_handle.close()
                inst.log_handle = None
        except Exception:
            pass

    # ------------------------------------------------------------ 查询与运维
    def service_overview(self) -> list[dict]:
        return [inst.to_dict() for inst in self.instances.values()]

    def read_log_tail(self, name: str, tail: int = 200) -> list[str]:
        inst = self.instances.get(name)
        if inst is None or not inst.log_path.exists():
            return []
        try:
            lines = inst.log_path.read_text(encoding="utf-8", errors="replace").splitlines()
            return lines[-tail:]
        except Exception:
            return []

    def _log_tail(self, name: str, tail: int) -> str:
        return " | ".join(self.read_log_tail(name, tail))

    async def shutdown_all_processes(self) -> None:
        """控制面退出兜底：等待在途回收任务，再 SIGKILL 全部仍存活的复测进程。"""
        if self._reclaim_tasks:
            await asyncio.gather(*list(self._reclaim_tasks), return_exceptions=True)
        for inst in list(self.instances.values()):
            if inst.proc is not None and inst.proc.returncode is None:
                try:
                    inst.proc.send_signal(signal.SIGKILL)
                except ProcessLookupError:
                    pass
        for inst in list(self.instances.values()):
            if inst.proc is not None and inst.proc.returncode is None:
                try:
                    await asyncio.wait_for(inst.proc.wait(), timeout=3)
                except Exception:
                    pass
            try:
                if inst.log_handle is not None:
                    inst.log_handle.close()
            except Exception:
                pass

    # ------------------------------------------------------------ 状态落盘
    def _persist_state(self) -> None:
        try:
            snapshot = {
                "saved_at": now_iso(),
                "catalog": self.catalog_dict(),
                "instances": [inst.to_dict() for inst in self.instances.values()],
                "applications": [
                    {k: v for k, v in a.to_dict().items() if k != "service_states"}
                    for a in self.applications.values()
                ],
            }
            tmp = self._state_path.with_suffix(".json.tmp")
            tmp.write_text(
                json.dumps(snapshot, ensure_ascii=False, indent=2), encoding="utf-8"
            )
            tmp.replace(self._state_path)
        except Exception:
            pass
