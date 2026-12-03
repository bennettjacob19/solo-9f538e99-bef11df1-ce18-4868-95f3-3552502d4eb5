"""请求/响应数据模型。

调用关系方向约定（全项目统一）：
    Edge(caller=A, callee=B) 表示 “A 调用 B”，即 A 是调用方、B 是被依赖方。

关停顺序由此推出：
    * A 收到 SIGTERM 后，在收尾阶段向它的每个 callee（B）发 HTTP 写入，
      收到成功回执才退出；
    * B 必须等所有 caller（所有调用 B 的进程）“实际退出并被回收”后，
      才会收到 SIGTERM。
因此图上的关停波次沿 caller -> callee 方向推进：先停入口/调用方，再停依赖。
"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field


class ServiceSpec(BaseModel):
    """一个样例服务（对应一个真实子进程）的配置。"""

    name: str = Field(
        min_length=1,
        max_length=64,
        pattern=r"^[A-Za-z0-9_.-]+$",
        description="服务唯一名，同时作为进程标识与回调路径参数，例如 gateway、orders-db。",
        examples=["gateway"],
    )
    grace_seconds: float = Field(
        gt=0,
        le=600,
        default=10.0,
        description=(
            "宽限期（秒），从向该进程发出 SIGTERM 的时刻起算。"
            "到期进程仍未退出则立即发 SIGKILL。"
        ),
        examples=[5.0],
    )
    finalize_delay_seconds: float = Field(
        ge=0,
        le=600,
        default=0.0,
        description=(
            "样例服务收到 SIGTERM 后、开始向依赖写最后一笔数据之前的收尾延时（秒）。"
            "调大到超过 grace_seconds 可模拟“收尾太慢被强停”。"
        ),
        examples=[0.5],
    )
    ignore_sigterm: bool = Field(
        default=False,
        description="为 true 时样例进程显式忽略 SIGTERM，只能等宽限期到期后被 SIGKILL。",
        examples=[False],
    )
    write_attempts: int = Field(
        ge=1,
        le=20,
        default=3,
        description="向依赖发 HTTP 写入时，未拿到成功回执的最大重试次数（含首次）。",
    )
    write_timeout_seconds: float = Field(
        gt=0,
        le=60,
        default=5.0,
        description="单次写入 HTTP 请求超时（秒）。",
    )


class EdgeSpec(BaseModel):
    """一条服务间调用关系。"""

    caller: str = Field(description="调用方服务名（先关停、收尾时向 callee 写数据）。", examples=["gateway"])
    callee: str = Field(description="被调用方/依赖服务名（等所有 caller 退出后才关停）。", examples=["orders"])


class DrillCreate(BaseModel):
    """创建一轮关停演练的完整配置（可直接在 /docs 的 POST /api/drills 中填写）。"""

    name: str = Field(default="local-drill", max_length=128, description="演练名称，仅用于展示。")
    parallel_limit: int = Field(
        ge=1,
        le=64,
        default=3,
        description=(
            "并行关停上限：同一时刻处于“已发 SIGTERM 但进程尚未确认退出”的服务数上限。"
            "关停名额只有在进程真正退出（wait 回收）后才释放。"
        ),
        examples=[2],
    )
    startup_timeout_seconds: float = Field(
        gt=0,
        le=120,
        default=15.0,
        description="所有样例子进程启动并通过 /health 检查的最长等待时间。",
    )
    services: list[ServiceSpec] = Field(min_length=1, description="本轮要关停的全部服务。")
    edges: list[EdgeSpec] = Field(
        default_factory=list,
        description="调用关系列表；存在环（含自环）时整轮创建被拒绝（HTTP 400）。",
    )


class ReportReceipt(BaseModel):
    """样例服务回传的一条写入回执（结构宽松，以实际采集为准）。"""

    target: str | None = None
    url: str | None = None
    ok: bool = False
    attempts: int = 1
    requested_at: str | None = None
    finished_at: str | None = None
    status_code: int | None = None
    latency_ms: float | None = None
    response: object | None = None
    error: str | None = None


class ServiceReport(BaseModel):
    """样例服务收尾结束后回调控制面的报告。"""

    service: str
    pid: int | None = None
    finalize: dict | None = None
    receipts: list[dict] = Field(default_factory=list)
    received_writes: list[dict] = Field(default_factory=list)
    sent_at: str | None = None


class ProgressEvent(BaseModel):
    event: str
    delay_seconds: float | None = None
    at: str | None = None


# ============================================================
# 临时复测环境（关停演练后的临时复测申请）
# ============================================================
class RetestServiceSpec(BaseModel):
    """复测服务目录中的一个服务（同名服务全局只对应一个复用进程）。"""

    name: str = Field(
        min_length=1,
        max_length=64,
        pattern=r"^[A-Za-z0-9_.-]+$",
        description="服务唯一名，例如 gateway、orders-db。",
        examples=["gateway"],
    )
    startup_delay_seconds: float = Field(
        ge=0,
        le=60,
        default=0.0,
        description=(
            "样例进程启动后、开始监听 /health 之前的模拟预热延时（秒），"
            "用于实测“依赖通过实际 HTTP 探活后才启动调用方”的等待行为。"
        ),
        examples=[0.2],
    )


class RetestCatalog(BaseModel):
    """复测服务目录：一组服务与它们之间的调用关系（必须是 DAG，成环拒绝）。"""

    services: list[RetestServiceSpec] = Field(min_length=1, description="复测目录中的全部服务。")
    edges: list[EdgeSpec] = Field(
        default_factory=list,
        description="调用关系列表；方向与演练一致：caller 调用 callee，启动时 callee 先就绪。",
    )


class RetestApplicationCreate(BaseModel):
    """值班员在 /docs 提交的临时复测环境申请。"""

    entry: str = Field(
        min_length=1,
        max_length=64,
        description="入口服务名：沿调用图把该入口及其全部缺失依赖拉起；就绪后可对它实发 /health。",
        examples=["gateway"],
    )
    note: str = Field(default="", max_length=256, description="申请备注（可选，仅用于展示）。")
    startup_timeout_seconds: float = Field(
        gt=0,
        le=120,
        default=30.0,
        description="本笔申请的最长领用等待：从提交到整条依赖链全部通过 HTTP 探活的时限。",
    )


RETEST_APP_STATUSES = (
    "provisioning",  # 已受理，正在沿调用图拉起进程
    "ready",         # 入口及整条依赖链全部通过 HTTP 探活，可实发 /health
    "failed",        # 启动失败（出错服务与原因见 failed_service/error），占用已自动释放
    "returned",      # 已归还（终态，始终显示已归还）
)
RETEST_SERVICE_STATUSES = (
    "starting",      # 进程已拉起，尚未通过 /health 探活
    "running",       # 已通过实际 HTTP 探活，可被调用方依赖 / 被新申请复用
    "reclaiming",    # 空闲时限到期开始回收（SIGTERM 已发出，进程尚未实际退出）
    "exited",        # 回收完成、进程已实际退出（此后同名服务才能重新拉起）
    "failed",        # 启动失败（进程提前退出或探活超时）
)
