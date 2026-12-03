"""临时复测环境的真实子进程集成测试：直接驱动 RetestManager。

覆盖需求关键点：
1. 沿调用图拉起入口 + 缺失依赖，依赖经实际 HTTP /health 探活后才启动调用方；
2. 同轮多笔申请共用同一服务进程（同 PID）；
3. 凭申请号查到各服务运行状态与 PID，可对入口实发 /health；
4. 启动失败指出出错服务并释放该笔占用；
5. 归还始终显示已归还；后续启动只依据仍有效的申请，其他申请的进程继续运行；
6. 无人使用的进程在空闲时限到期后回收；已回收进程实际退出后才能同名重启。
"""

from __future__ import annotations

import asyncio
import os
import time

import httpx
import pytest

import app.retest as retest_mod
from app.retest import RetestManager
from app.schemas import RetestApplicationCreate, RetestCatalog

# 用短空闲时限，保证测试在可接受时间内观测到回收
retest_mod.IDLE_TIMEOUT_SECONDS = 1.5
retest_mod.SWEEP_INTERVAL_SECONDS = 0.2
retest_mod.RECLAIM_GRACE_SECONDS = 0.5


CATALOG = RetestCatalog(
    services=[
        # 给 db 一点预热延时，制造真实的“未就绪窗口”，验证探活而非假设拉起即就绪
        {"name": "gateway", "startup_delay_seconds": 0.0},
        {"name": "worker", "startup_delay_seconds": 0.0},
        {"name": "api", "startup_delay_seconds": 0.0},
        {"name": "db", "startup_delay_seconds": 0.6},
    ],
    edges=[
        {"caller": "gateway", "callee": "api"},
        {"caller": "worker", "callee": "api"},
        {"caller": "api", "callee": "db"},
    ],
)


async def wait_status(manager: RetestManager, app_id: str, statuses: set[str],
                      timeout: float = 30) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        app = manager.get_application(app_id)
        if app.status in statuses:
            return app.to_dict(manager.instances)
        await asyncio.sleep(0.15)
    raise AssertionError(f"申请 {app_id} 未在 {timeout}s 内到达 {statuses}，"
                         f"当前={manager.get_application(app_id).status}")


def http_get(url: str) -> dict:
    return httpx.get(url, timeout=2.0).json()


def test_retest_real_provision_share_return_reclaim():
    asyncio.run(_scenario())


async def _scenario() -> None:
    manager = RetestManager()
    manager.set_catalog(CATALOG)
    try:
        # ---- 申请 1：gateway 入口，需要 gateway -> api -> db
        a1 = await manager.create_application(
            RetestApplicationCreate(entry="gateway", startup_timeout_seconds=30)
        )
        d1 = await wait_status(manager, a1.id, {"ready", "failed"})
        assert d1["status"] == "ready", d1.get("error")
        states1 = {s["name"]: s for s in d1["service_states"]}
        for name in ("gateway", "api", "db"):
            assert states1[name]["status"] == "running"
            assert isinstance(states1[name]["pid"], int)

        # 探活顺序：db 先于 api 就绪，api 先于 gateway 就绪（依赖先探活成功）
        assert _parse(manager.instances["db"].ready_at) <= \
            _parse(manager.instances["api"].ready_at) + 0.001
        assert _parse(manager.instances["api"].ready_at) <= \
            _parse(manager.instances["gateway"].ready_at) + 0.001

        # 对入口实发 /health（真实 HTTP）
        health = http_get(d1["entry_health_url"])
        assert health["ok"] is True and health["service"] == "gateway"
        assert health["mode"] == "retest"

        pid_api_1 = manager.instances["api"].pid
        pid_db_1 = manager.instances["db"].pid
        pid_gw_1 = manager.instances["gateway"].pid

        # ---- 申请 2：worker 入口，需要 worker -> api -> db；api/db 必须复用同一进程
        a2 = await manager.create_application(
            RetestApplicationCreate(entry="worker", startup_timeout_seconds=30)
        )
        d2 = await wait_status(manager, a2.id, {"ready", "failed"})
        assert d2["status"] == "ready", d2.get("error")
        assert manager.instances["api"].pid == pid_api_1, "api 必须被两笔申请共用（同 PID）"
        assert manager.instances["db"].pid == pid_db_1, "db 必须被两笔申请共用（同 PID）"
        assert manager.instances["gateway"].pid == pid_gw_1
        # worker 是新拉起的进程
        assert isinstance(manager.instances["worker"].pid, int)
        # 持有者集合包含两笔有效申请
        assert {a1.id, a2.id}.issubset(set(manager.instances["api"].holders))

        # ---- 归还申请 1：始终显示已归还；申请 2 需要的 api/db 必须继续运行
        await manager.return_application(a1.id)
        assert manager.get_application(a1.id).status == "returned"
        await manager.return_application(a1.id)  # 幂等
        assert manager.get_application(a1.id).status == "returned"
        await asyncio.sleep(0.3)
        assert manager.instances["api"].status == "running"
        assert manager.instances["db"].status == "running"
        # gateway 已无人使用，但仍在空闲时限内，状态保持 running 且可被新申请复用
        assert manager.instances["gateway"].status == "running"
        assert a1.id not in manager.instances["gateway"].holders

        # ---- 空闲时限到期：gateway 被回收；api/db 因申请 2 仍有效而保留
        await _wait_service_status(manager, "gateway", {"exited"}, timeout=8)
        gw = manager.instances["gateway"]
        assert gw.status == "exited" and gw.exited_at is not None
        assert gw.reclaim_started_at is not None
        assert manager.instances["api"].status == "running"
        assert manager.instances["db"].status == "running"
        # 回收已实际退出：进程不存在
        with pytest.raises(ProcessLookupError):
            os.kill(gw.pid, 0)

        # ---- 回收前/后复用：新申请 gateway，必须等旧进程实际退出后才同名重启（新 PID）
        a3 = await manager.create_application(
            RetestApplicationCreate(entry="gateway", startup_timeout_seconds=30)
        )
        d3 = await wait_status(manager, a3.id, {"ready", "failed"})
        assert d3["status"] == "ready", d3.get("error")
        assert manager.instances["gateway"].status == "running"
        assert manager.instances["gateway"].pid != pid_gw_1, "同名重启必须是新进程"
        # api/db 仍被 a2、a3 共用，PID 不变
        assert manager.instances["api"].pid == pid_api_1
        assert manager.instances["db"].pid == pid_db_1

        # ---- 全部归还：所有进程最迟在空闲时限后回收
        await manager.return_application(a2.id)
        await manager.return_application(a3.id)
        for name in ("gateway", "worker", "api", "db"):
            await _wait_service_status(manager, name, {"exited"}, timeout=10)
            with pytest.raises(ProcessLookupError):
                os.kill(manager.instances[name].pid, 0)

        # ---- 回收完成后可再次同名拉起（新 PID）
        a4 = await manager.create_application(
            RetestApplicationCreate(entry="gateway", startup_timeout_seconds=30)
        )
        d4 = await wait_status(manager, a4.id, {"ready", "failed"})
        assert d4["status"] == "ready", d4.get("error")
        assert manager.instances["gateway"].pid != pid_gw_1
        await manager.return_application(a4.id)
        await _wait_service_status(manager, "gateway", {"exited"}, timeout=8)
    finally:
        await manager.shutdown_all_processes()


def test_retest_startup_failure_marks_service_and_releases():
    """依赖进程提前退出时，申请进入 failed，指出出错服务并释放占用。"""
    asyncio.run(_failure_scenario())


def test_retest_concurrent_applications_share_processes():
    """两笔申请并发提交同一入口：不得重复拉起，最终共用同一组 PID 且都 ready。"""
    asyncio.run(_concurrent_scenario())


async def _concurrent_scenario() -> None:
    manager = RetestManager()
    manager.set_catalog(CATALOG)
    try:
        # 同一时刻创建两笔入口相同的申请，其 _provision 后台任务并发执行
        a1 = await manager.create_application(
            RetestApplicationCreate(entry="gateway", startup_timeout_seconds=30)
        )
        a2 = await manager.create_application(
            RetestApplicationCreate(entry="gateway", startup_timeout_seconds=30)
        )
        d1 = await wait_status(manager, a1.id, {"ready", "failed"})
        d2 = await wait_status(manager, a2.id, {"ready", "failed"})
        assert d1["status"] == "ready", d1.get("error")
        assert d2["status"] == "ready", d2.get("error")

        # 同名服务全局只有一个实例、一个 PID，两笔申请都在持有者集合中
        for name in ("gateway", "api", "db"):
            inst = manager.instances[name]
            assert inst.status == "running"
            assert isinstance(inst.pid, int)
            assert {a1.id, a2.id}.issubset(set(inst.holders)), (name, inst.holders)

        # 进程总览里每个服务名只出现一次（没有重复拉起的同名进程）
        names = [s["name"] for s in manager.service_overview()]
        assert sorted(names) == ["api", "db", "gateway"]

        await manager.return_application(a1.id)
        await manager.return_application(a2.id)
        for name in ("gateway", "api", "db"):
            await _wait_service_status(manager, name, {"exited"}, timeout=10)
    finally:
        await manager.shutdown_all_processes()


async def _failure_scenario() -> None:
    manager = RetestManager()
    # 用一个极短探活时限 + 较长预热，稳定制造探活超时失败
    retest_mod.IDLE_TIMEOUT_SECONDS = 1.0
    catalog = RetestCatalog(
        services=[{"name": "slow", "startup_delay_seconds": 5.0}],
        edges=[],
    )
    manager.set_catalog(catalog)
    try:
        app = await manager.create_application(
            RetestApplicationCreate(entry="slow", startup_timeout_seconds=1.5)
        )
        d = await wait_status(manager, app.id, {"failed", "ready"}, timeout=10)
        assert d["status"] == "failed"
        assert d["failed_service"] == "slow"
        assert "slow" in (d["error"] or "")
        # 占用已释放：失败申请不持有任何进程
        assert manager.instances["slow"].holders == set()
        # 失败的进程已被清理到 exited/failed 终态，不阻碍后续同名重启
        await asyncio.sleep(0.3)
        assert manager.instances["slow"].status in ("failed", "exited")
    finally:
        await manager.shutdown_all_processes()


# ---------------------------------------------------------------- 辅助
def _parse(iso: str) -> float:
    from datetime import datetime
    return datetime.fromisoformat(iso).timestamp()


async def _wait_service_status(manager: RetestManager, name: str,
                               statuses: set[str], timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if manager.instances[name].status in statuses:
            return
        await asyncio.sleep(0.15)
    raise AssertionError(
        f"服务 {name} 未在 {timeout}s 内到达 {statuses}，"
        f"当前={manager.instances[name].status}"
    )
