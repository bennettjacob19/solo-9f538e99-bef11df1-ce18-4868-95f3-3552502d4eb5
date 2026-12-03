"""FastAPI 控制面：关停演练的配置入口、编排触发与结果查询。

启动（本地）：
    python3 -m uvicorn app.main:app --host 127.0.0.1 --port 8000
然后打开 http://127.0.0.1:8000/docs 填写配置。
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse

from .graph import GraphValidationError
from .orchestrator import DrillManager
from .retest import IDLE_TIMEOUT_SECONDS, RetestManager
from .schemas import (
    DrillCreate,
    ProgressEvent,
    RetestApplicationCreate,
    RetestCatalog,
    ServiceReport,
)

WEB_DIR = Path(__file__).resolve().parent.parent / "web"

EXAMPLE_PARALLEL: dict[str, Any] = {
    "name": "parallel-clean-drill",
    "parallel_limit": 2,
    "startup_timeout_seconds": 20,
    "services": [
        {"name": "web", "grace_seconds": 15, "finalize_delay_seconds": 1.2},
        {"name": "worker", "grace_seconds": 15, "finalize_delay_seconds": 0.8},
        {"name": "ingest", "grace_seconds": 15, "finalize_delay_seconds": 0.4},
        {"name": "api", "grace_seconds": 15, "finalize_delay_seconds": 0.6},
        {"name": "db", "grace_seconds": 15, "finalize_delay_seconds": 0.0},
    ],
    "edges": [
        {"caller": "web", "callee": "api"},
        {"caller": "worker", "callee": "api"},
        {"caller": "ingest", "callee": "api"},
        {"caller": "api", "callee": "db"},
    ],
}

EXAMPLE_KILL: dict[str, Any] = {
    "name": "grace-timeout-kill-drill",
    "parallel_limit": 3,
    "startup_timeout_seconds": 20,
    "services": [
        {"name": "slow", "grace_seconds": 1.2, "finalize_delay_seconds": 6.0},
        {"name": "stubborn", "grace_seconds": 1.0, "finalize_delay_seconds": 0.0,
         "ignore_sigterm": True},
        {"name": "down", "grace_seconds": 10, "finalize_delay_seconds": 0.3},
        {"name": "store", "grace_seconds": 10, "finalize_delay_seconds": 0.0},
    ],
    "edges": [
        {"caller": "slow", "callee": "down"},
        {"caller": "down", "callee": "store"},
    ],
}

EXAMPLE_CYCLE_INVALID: dict[str, Any] = {
    "name": "cycle-must-be-rejected",
    "parallel_limit": 2,
    "services": [
        {"name": "a", "grace_seconds": 5},
        {"name": "b", "grace_seconds": 5},
    ],
    "edges": [
        {"caller": "a", "callee": "b"},
        {"caller": "b", "callee": "a"},
    ],
}


@asynccontextmanager
async def lifespan(app: FastAPI):
    manager: DrillManager = app.state.manager
    retest: RetestManager = app.state.retest
    try:
        yield
    finally:
        # 控制面退出时兜底杀掉本进程拉起的样例子进程，避免孤儿
        await manager.shutdown_all_processes()
        await retest.shutdown_all_processes()


app = FastAPI(
    title="服务关停演练与临时复测平台 Shutdown Drill & Retest",
    version="2.0.0",
    description=(
        "## 关停演练\n\n"
        "1. `POST /api/drills` 提交调用关系、各进程宽限期与并行关停上限（成环返回 400）；\n"
        "2. `POST /api/drills/{id}/start` 拉起真实子进程并开始编排；\n"
        "3. `GET /api/drills/{id}` 轮询每个服务的发信号时刻、写入回执与退出原因。\n\n"
        "## 临时复测环境（演练后复测）\n\n"
        "1. `PUT /api/retest/catalog` 配置复测服务目录（服务与调用关系，成环 400）；\n"
        "2. `POST /api/retest/applications` 选一个入口申请临时复测环境，提交即返回申请号；\n"
        "   控制面沿原调用图拉起入口和缺失的样例进程，依赖经实际 HTTP 探活后才启动调用方，\n"
        "   同轮多笔申请共用同一服务进程；\n"
        "3. `GET /api/retest/applications/{id}` 凭申请号查领用进度与各服务运行状态/PID，\n"
        "   依赖链全部就绪后可向入口实发 `/health`；\n"
        "4. `POST /api/retest/applications/{id}/return` 归还（幂等，归还后始终显示已归还）；\n"
        "5. 无人使用的进程最迟在空闲时限到期时回收，回收前可被新申请复用；\n"
        "   已开始回收的进程实际退出后才能重新拉起同名服务。\n\n"
        "方向约定：边 `caller -> callee` 表示 caller 调用 callee。"
    ),
    lifespan=lifespan,
    openapi_tags=[
        {"name": "drills", "description": "演练的创建、启动、取消与结果查询"},
        {"name": "sample-callback", "description": "样例子进程回传报告/进度（由样例自动调用）"},
        {"name": "retest", "description": "临时复测环境：服务目录、申请、领用进度、归还、进程状态"},
        {"name": "meta", "description": "健康检查与示例配置"},
    ],
)
app.state.manager = DrillManager()
app.state.retest = RetestManager()


@app.get("/", include_in_schema=False)
async def dashboard() -> FileResponse:
    return FileResponse(WEB_DIR / "index.html")


@app.get("/api/health", tags=["meta"], summary="控制面健康检查")
async def health() -> dict[str, Any]:
    return {
        "ok": True,
        "service": "shutdown-drill-orchestrator",
        "time": datetime.now(timezone.utc).isoformat(),
    }


RETEST_EXAMPLE_CATALOG: dict[str, Any] = {
    "services": [
        {"name": "gateway", "startup_delay_seconds": 0.2},
        {"name": "worker", "startup_delay_seconds": 0.3},
        {"name": "api", "startup_delay_seconds": 0.2},
        {"name": "db", "startup_delay_seconds": 0.1},
    ],
    "edges": [
        {"caller": "gateway", "callee": "api"},
        {"caller": "worker", "callee": "api"},
        {"caller": "api", "callee": "db"},
    ],
}


@app.get("/api/examples", tags=["meta"], summary="获取可直接粘贴的示例配置")
async def examples() -> dict[str, Any]:
    return {
        "parallel_clean": EXAMPLE_PARALLEL,
        "grace_timeout_and_ignore_kill": EXAMPLE_KILL,
        "cycle_rejected_invalid": EXAMPLE_CYCLE_INVALID,
        "retest_catalog": RETEST_EXAMPLE_CATALOG,
        "note": "cycle_rejected_invalid 提交后应收到 400；演练前两个可直接创建并启动；"
        "retest_catalog 用于 PUT /api/retest/catalog，之后 POST /api/retest/applications "
        "选 gateway 或 worker 作为入口申请复测环境。",
    }


@app.post(
    "/api/drills",
    tags=["drills"],
    response_model=None,
    status_code=201,
    summary="创建一轮演练（校验调用图；成环整轮拒绝）",
)
async def create_drill(config: DrillCreate) -> dict[str, Any]:
    manager: DrillManager = app.state.manager
    try:
        drill = manager.create(config)
    except GraphValidationError as exc:
        raise HTTPException(
            status_code=400,
            detail={"message": str(exc), "cycle": exc.cycle, "rejected": True},
        ) from exc
    return drill.to_dict()


@app.get("/api/drills", tags=["drills"], summary="列出全部演练（摘要）")
async def list_drills() -> dict[str, Any]:
    return {"drills": app.state.manager.list_summaries()}


@app.get("/api/drills/{drill_id}", tags=["drills"], summary="查询一轮演练的完整状态与结果")
async def get_drill(drill_id: str) -> dict[str, Any]:
    drill = app.state.manager.get(drill_id)
    if drill is None:
        raise HTTPException(status_code=404, detail=f"drill '{drill_id}' not found")
    return drill.to_dict()


@app.post(
    "/api/drills/{drill_id}/start",
    tags=["drills"],
    summary="启动演练：拉起子进程并按图调度关停",
)
async def start_drill(drill_id: str) -> dict[str, Any]:
    manager: DrillManager = app.state.manager
    drill = manager.get(drill_id)
    if drill is None:
        raise HTTPException(status_code=404, detail=f"drill '{drill_id}' not found")
    if drill.status != "created":
        raise HTTPException(
            status_code=409,
            detail=f"drill '{drill_id}' 当前状态为 {drill.status}，只有 created 状态可启动",
        )
    drill.task = asyncio.create_task(manager.run_pipeline(drill))
    return drill.to_dict()


@app.post(
    "/api/drills/{drill_id}/cancel",
    tags=["drills"],
    summary="取消演练：对仍在运行的样例进程直接发 SIGKILL",
)
async def cancel_drill(drill_id: str) -> dict[str, Any]:
    manager: DrillManager = app.state.manager
    drill = manager.get(drill_id)
    if drill is None:
        raise HTTPException(status_code=404, detail=f"drill '{drill_id}' not found")
    if drill.status in ("completed", "failed", "cancelled"):
        return drill.to_dict()
    await manager.cancel(drill)
    return drill.to_dict()


@app.get(
    "/api/drills/{drill_id}/services/{name}/logs",
    tags=["drills"],
    summary="查看某个样例服务子进程的日志末尾",
)
async def service_logs(drill_id: str, name: str, tail: int = 200) -> dict[str, Any]:
    manager: DrillManager = app.state.manager
    drill = manager.get(drill_id)
    if drill is None:
        raise HTTPException(status_code=404, detail=f"drill '{drill_id}' not found")
    if name not in drill.services:
        raise HTTPException(status_code=404, detail=f"service '{name}' not found in drill '{drill_id}'")
    return {"service": name, "tail": max(1, min(tail, 2000)),
            "lines": manager.read_log_tail(drill, name, max(1, min(tail, 2000)))}


@app.post(
    "/api/drills/{drill_id}/services/{name}/report",
    tags=["sample-callback"],
    summary="样例服务收尾报告回调（自动调用）",
)
async def service_report(drill_id: str, name: str, report: ServiceReport) -> dict[str, Any]:
    manager: DrillManager = app.state.manager
    drill = manager.get(drill_id)
    if drill is None:
        raise HTTPException(status_code=404, detail=f"drill '{drill_id}' not found")
    if name not in drill.services:
        raise HTTPException(status_code=404, detail=f"service '{name}' not found")
    payload = report.model_dump()
    manager.apply_report(drill, name, payload)
    return {"ok": True, "accepted": name, "receipts": len(report.receipts)}


@app.post(
    "/api/drills/{drill_id}/services/{name}/progress",
    tags=["sample-callback"],
    summary="样例服务进度回调（如收尾开始，自动调用）",
)
async def service_progress(drill_id: str, name: str, event: ProgressEvent) -> dict[str, Any]:
    manager: DrillManager = app.state.manager
    drill = manager.get(drill_id)
    if drill is None:
        raise HTTPException(status_code=404, detail=f"drill '{drill_id}' not found")
    if name not in drill.services:
        raise HTTPException(status_code=404, detail=f"service '{name}' not found")
    manager.apply_progress(drill, name, event.model_dump())
    return {"ok": True}


# ============================================================ 临时复测环境
@app.put(
    "/api/retest/catalog",
    tags=["retest"],
    summary="配置复测服务目录（服务清单 + 调用关系；成环 400 拒绝）",
)
async def put_retest_catalog(catalog: RetestCatalog) -> dict[str, Any]:
    retest: RetestManager = app.state.retest
    try:
        return retest.set_catalog(catalog)
    except GraphValidationError as exc:
        raise HTTPException(
            status_code=400,
            detail={"message": str(exc), "cycle": exc.cycle, "rejected": True},
        ) from exc


@app.get("/api/retest/catalog", tags=["retest"], summary="查看当前复测服务目录与拓扑序")
async def get_retest_catalog() -> dict[str, Any]:
    return app.state.retest.catalog_dict()


@app.post(
    "/api/retest/applications",
    tags=["retest"],
    status_code=201,
    summary="申请临时复测环境：选一个入口，提交即返回申请号",
)
async def create_retest_application(payload: RetestApplicationCreate) -> dict[str, Any]:
    retest: RetestManager = app.state.retest
    try:
        application = await retest.create_application(payload)
    except KeyError as exc:
        raise HTTPException(
            status_code=400,
            detail={"message": f"入口服务 {exc.args[0]} 不在复测目录中", "rejected": True},
        ) from exc
    except LookupError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return application.to_dict(retest.instances)


@app.get(
    "/api/retest/applications",
    tags=["retest"],
    summary="列出全部复测申请（最新在前）",
)
async def list_retest_applications() -> dict[str, Any]:
    return {"applications": app.state.retest.list_applications()}


@app.get(
    "/api/retest/applications/{application_id}",
    tags=["retest"],
    summary="凭申请号查领用进度，以及各服务运行状态与 PID",
)
async def get_retest_application(application_id: str) -> dict[str, Any]:
    retest: RetestManager = app.state.retest
    application = retest.get_application(application_id)
    if application is None:
        raise HTTPException(
            status_code=404, detail=f"复测申请 '{application_id}' 不存在"
        )
    return application.to_dict(retest.instances)


@app.post(
    "/api/retest/applications/{application_id}/return",
    tags=["retest"],
    summary="归还申请（幂等；归还后始终显示已归还，进程按空闲时限回收）",
)
async def return_retest_application(application_id: str) -> dict[str, Any]:
    retest: RetestManager = app.state.retest
    try:
        application = await retest.return_application(application_id)
    except KeyError as exc:
        raise HTTPException(
            status_code=404, detail=f"复测申请 '{exc.args[0]}' 不存在"
        ) from exc
    return application.to_dict(retest.instances)


@app.get(
    "/api/retest/services",
    tags=["retest"],
    summary="查看全部复测服务进程的运行状态、PID、端口与持有者",
)
async def retest_services() -> dict[str, Any]:
    retest: RetestManager = app.state.retest
    return {
        "idle_timeout_seconds": IDLE_TIMEOUT_SECONDS,
        "services": retest.service_overview(),
    }


@app.get(
    "/api/retest/services/{name}/logs",
    tags=["retest"],
    summary="查看某个复测服务进程的日志末尾",
)
async def retest_service_logs(name: str, tail: int = 200) -> dict[str, Any]:
    retest: RetestManager = app.state.retest
    if name not in retest.specs:
        raise HTTPException(status_code=404, detail=f"复测目录中没有服务 '{name}'")
    return {
        "service": name,
        "tail": max(1, min(tail, 2000)),
        "lines": retest.read_log_tail(name, max(1, min(tail, 2000))),
    }


# 便于 `python -m app.main` 直接启动
if __name__ == "__main__":
    import uvicorn

    uvicorn.run("app.main:app", host="127.0.0.1", port=8000, log_level="info")
