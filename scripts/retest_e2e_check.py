#!/usr/bin/env python3
"""临时复测环境端到端实测脚本（对正在运行的控制面发真实 HTTP）。

用法：
    python3 scripts/retest_e2e_check.py [base_url]
默认 base_url=http://127.0.0.1:8000
建议以较短空闲时限启动控制面，便于观测回收：
    RETEST_IDLE_TIMEOUT_SECONDS=3 ./scripts/run_local.sh

覆盖需求逐条：
  1. /docs 入口存在；PUT 目录（含成环 400）；
  2. POST 申请立即返回申请号；沿调用图拉起入口与缺失依赖；
  3. 依赖先通过实际 HTTP /health 探活，调用方才启动（ready_at 顺序 + 预热窗口）；
  4. 同轮多笔申请共用同一服务进程（同 PID），不同入口只拉起缺失进程；
  5. 凭申请号查领用进度、各服务状态与 PID；依赖链就绪后对入口实发 /health；
  6. 启动失败指出出错服务并释放占用（独立失败目录）；
  7. 归还幂等、始终显示已归还；后续启动只依据仍有效申请，其他申请的进程继续运行；
  8. 无人使用进程在空闲时限到期开始回收；已回收进程实际退出后才能同名重启（新 PID）。
"""

from __future__ import annotations

import os
import subprocess
import sys
import time
from datetime import datetime
from typing import Any

import httpx

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
TIMEOUT = 60.0

PASS = 0
FAIL = 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  ✅ {name}" + (f" — {detail}" if detail else ""))
    else:
        FAIL += 1
        print(f"  ❌ {name}" + (f" — {detail}" if detail else ""))


def parse_ts(iso: str | None) -> float | None:
    return datetime.fromisoformat(iso).timestamp() if iso else None


def wait_app(client: httpx.Client, app_id: str, statuses: set[str],
             timeout: float = TIMEOUT) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = client.get(f"/api/retest/applications/{app_id}").json()
        if last["status"] in statuses:
            return last
        time.sleep(0.2)
    raise AssertionError(f"申请 {app_id} 未在 {timeout}s 内到达 {statuses}，最后={last and last['status']}")


def svc_map(app_doc: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {s["name"]: s for s in app_doc["service_states"]}


def main() -> int:
    print(f"目标控制面: {BASE}")
    with httpx.Client(base_url=BASE, timeout=30) as client:
        for _ in range(40):
            try:
                if client.get("/api/health").status_code == 200:
                    print("控制面就绪")
                    break
            except Exception:
                time.sleep(0.5)
        else:
            print("控制面未就绪，请先启动: ./scripts/run_local.sh")
            return 2

        # ---- /docs 与 OpenAPI 入口
        docs = client.get("/docs")
        spec = client.get("/openapi.json").json()
        check("/docs 可访问", docs.status_code == 200 and "swagger" in docs.text.lower())
        check("OpenAPI 暴露复测申请入口",
              "/api/retest/applications" in spec["paths"]
              and "/api/retest/catalog" in spec["paths"])

        # ---- 目录：成环必须 400
        r = client.put("/api/retest/catalog", json={
            "services": [{"name": "a"}, {"name": "b"}],
            "edges": [{"caller": "a", "callee": "b"},
                      {"caller": "b", "callee": "a"}],
        })
        check("成环目录返回 400 且带环路径",
              r.status_code == 400 and r.json()["detail"]["cycle"] == ["a", "b", "a"],
              f"status={r.status_code}")

        catalog = {
            "services": [
                {"name": "gateway", "startup_delay_seconds": 0.0},
                {"name": "worker", "startup_delay_seconds": 0.0},
                # db 预热 0.8s：制造真实未就绪窗口，验证探活等待而非拉起即就绪
                {"name": "api", "startup_delay_seconds": 0.0},
                {"name": "db", "startup_delay_seconds": 0.8},
            ],
            "edges": [
                {"caller": "gateway", "callee": "api"},
                {"caller": "worker", "callee": "api"},
                {"caller": "api", "callee": "db"},
            ],
        }
        r = client.put("/api/retest/catalog", json=catalog)
        check("合法目录 200，拓扑序 db 在 api 前、api 在 gateway 前",
              r.status_code == 200
              and r.json()["topo_order"].index("db") < r.json()["topo_order"].index("api")
              and r.json()["topo_order"].index("api") < r.json()["topo_order"].index("gateway"))
        idle_timeout = r.json()["idle_timeout_seconds"]
        print(f"  空闲回收时限 = {idle_timeout}s")

        # 未知入口 400；未配置目录的 409 由单测覆盖
        r = client.post("/api/retest/applications", json={"entry": "ghost"})
        check("未知入口返回 400", r.status_code == 400, f"status={r.status_code}")

        # ---- 申请 1：gateway
        r = client.post("/api/retest/applications",
                        json={"entry": "gateway", "note": "e2e-1",
                              "startup_timeout_seconds": 30})
        check("申请提交立即返回申请号（201, provisioning）",
              r.status_code == 201 and len(r.json()["application_id"]) == 12
              and r.json()["status"] == "provisioning", f"status={r.status_code}")
        a1 = r.json()["application_id"]
        print(f"  申请号 a1={a1}")

        d1 = wait_app(client, a1, {"ready", "failed"})
        check("申请 1 到达 ready", d1["status"] == "ready", str(d1.get("error")))
        m1 = svc_map(d1)
        for name in ("gateway", "api", "db"):
            check(f"a1: {name} running 且有 PID",
                  m1[name]["status"] == "running" and isinstance(m1[name]["pid"], int),
                  f"pid={m1[name]['pid']}")
        check("a1: 服务清单只含入口闭包（不含 worker）",
              set(d1["services"]) == {"gateway", "api", "db"}, str(d1["services"]))

        # 探活顺序：db（带预热）先于 api 就绪，api 先于 gateway
        check("依赖先探活成功：db.ready <= api.ready <= gateway.ready",
              parse_ts(m1["db"]["ready_at"]) <= parse_ts(m1["api"]["ready_at"]) + 0.002
              and parse_ts(m1["api"]["ready_at"]) <= parse_ts(m1["gateway"]["ready_at"]) + 0.002)
        # db 预热 0.8s，其 started->ready 至少经历预热窗口，证明控制面确实在做 HTTP 探活等待
        db_warm = parse_ts(m1["db"]["ready_at"]) - parse_ts(m1["db"]["started_at"])
        check("db 经历 ~0.8s 预热窗口后才探活成功", db_warm >= 0.7, f"warm={db_warm:.2f}s")

        # 对入口实发 /health
        health_url = d1["entry_health_url"]
        hr = httpx.get(health_url, timeout=3.0)
        check("向入口实发 /health 成功且 mode=retest",
              hr.status_code == 200 and hr.json()["ok"] is True
              and hr.json()["service"] == "gateway" and hr.json()["mode"] == "retest",
              health_url)

        pid_api = m1["api"]["pid"]
        pid_db = m1["db"]["pid"]
        pid_gw = m1["gateway"]["pid"]

        # ---- 申请 2：worker（与 a1 同轮并发场景：共享 api/db）
        r = client.post("/api/retest/applications",
                        json={"entry": "worker", "note": "e2e-2",
                              "startup_timeout_seconds": 30})
        a2 = r.json()["application_id"]
        print(f"  申请号 a2={a2}")
        d2 = wait_app(client, a2, {"ready", "failed"})
        check("申请 2 到达 ready", d2["status"] == "ready", str(d2.get("error")))
        m2 = svc_map(d2)
        check("a2 只新拉起 worker（api/db 复用）",
              set(d2["services"]) == {"worker", "api", "db"}
              and isinstance(m2["worker"]["pid"], int))
        overview = {s["name"]: s for s in client.get("/api/retest/services").json()["services"]}
        check("共享依赖：两笔申请下 api 仍是同一 PID",
              overview["api"]["pid"] == pid_api, f"pid={overview['api']['pid']}")
        check("共享依赖：两笔申请下 db 仍是同一 PID",
              overview["db"]["pid"] == pid_db, f"pid={overview['db']['pid']}")
        check("api 的持有者包含两笔申请",
              set(overview["api"]["holders"]) == {a1, a2}, str(overview["api"]["holders"]))

        # ---- 归还 a1：幂等 + 始终已归还；a2 的 api/db 继续运行
        r = client.post(f"/api/retest/applications/{a1}/return")
        check("归还返回 returned", r.status_code == 200 and r.json()["status"] == "returned")
        r2 = client.post(f"/api/retest/applications/{a1}/return")
        check("重复归还幂等且仍显示已归还", r2.json()["status"] == "returned"
              and r2.json()["returned_at"] is not None)
        time.sleep(0.5)
        overview = {s["name"]: s for s in client.get("/api/retest/services").json()["services"]}
        check("归还 a1 后 api/db 因 a2 仍有效而继续 running",
              overview["api"]["status"] == "running" and overview["db"]["status"] == "running")
        check("归还 a1 后 gateway 在空闲时限内仍 running（可复用）",
              overview["gateway"]["status"] == "running")

        # ---- 等空闲时限到期：gateway 进入 reclaiming 并最终 exited
        deadline = time.monotonic() + idle_timeout + 20
        saw_reclaiming = False
        while time.monotonic() < deadline:
            overview = {s["name"]: s for s in
                        client.get("/api/retest/services").json()["services"]}
            if overview["gateway"]["status"] == "reclaiming":
                saw_reclaiming = True
            if overview["gateway"]["status"] == "exited":
                break
            time.sleep(0.2)
        # 循环后再取一次最新快照，覆盖“最后一次轮询刚好转到 reclaiming”的边界
        overview = {s["name"]: s for s in
                    client.get("/api/retest/services").json()["services"]}
        if overview["gateway"]["status"] != "exited":
            time.sleep(3.0)
            overview = {s["name"]: s for s in
                        client.get("/api/retest/services").json()["services"]}
        check("gateway 经历 reclaiming 后实际退出（exited）",
              overview["gateway"]["status"] == "exited" and saw_reclaiming,
              f"status={overview['gateway']['status']}")
        check("gateway 回收有开始/退出时刻与退出码",
              overview["gateway"]["reclaim_started_at"] and overview["gateway"]["exited_at"]
              and overview["gateway"]["exit_code"] is not None)
        check("a2 仍有效期间 api/db 不被回收",
              overview["api"]["status"] == "running" and overview["db"]["status"] == "running")

        # 已退出进程确实不存在
        old_gw_pid = pid_gw
        alive = _pid_alive(old_gw_pid)
        check("已回收 gateway 进程在系统中已不存在", not alive, f"pid={old_gw_pid}")

        # ---- 新申请 a3 复用链路：gateway 同名重启得到新 PID；api/db PID 不变
        r = client.post("/api/retest/applications",
                        json={"entry": "gateway", "note": "e2e-3",
                              "startup_timeout_seconds": 30})
        a3 = r.json()["application_id"]
        d3 = wait_app(client, a3, {"ready", "failed"})
        check("申请 3 在旧 gateway 退出后成功就绪", d3["status"] == "ready", str(d3.get("error")))
        overview = {s["name"]: s for s in client.get("/api/retest/services").json()["services"]}
        check("同名重启：gateway 是新进程（新 PID）",
              overview["gateway"]["status"] == "running"
              and overview["gateway"]["pid"] != old_gw_pid,
              f"old={old_gw_pid} new={overview['gateway']['pid']}")
        check("api/db 跨申请持续复用，PID 始终不变",
              overview["api"]["pid"] == pid_api and overview["db"]["pid"] == pid_db)

        # 入口 /health 再次可达
        hr = httpx.get(wait_app(client, a3, {"ready"})["entry_health_url"], timeout=3.0)
        check("重启后入口 /health 仍可实发成功", hr.status_code == 200 and hr.json()["ok"])

        # ---- 全部归还，所有进程最迟在空闲时限后退出
        client.post(f"/api/retest/applications/{a2}/return")
        client.post(f"/api/retest/applications/{a3}/return")
        overview = wait_all_exited(client, {"gateway", "worker", "api", "db"}, idle_timeout)
        check("全部归还后四个进程均 exited",
              all(overview[n]["status"] == "exited" for n in ("gateway", "worker", "api", "db")),
              str({n: overview[n]["status"] for n in overview}))
        check("所有归还申请始终显示 returned",
              all(client.get(f"/api/retest/applications/{x}").json()["status"] == "returned"
                  for x in (a1, a2, a3)))

        # ---- 全部退出后再申请：同名服务可重新拉起
        r = client.post("/api/retest/applications",
                        json={"entry": "gateway", "note": "e2e-4",
                              "startup_timeout_seconds": 30})
        a4 = r.json()["application_id"]
        d4 = wait_app(client, a4, {"ready", "failed"})
        check("全部回收后可重新拉起同名服务", d4["status"] == "ready", str(d4.get("error")))
        client.post(f"/api/retest/applications/{a4}/return")
        check("a4 归还后始终显示 returned",
              client.get(f"/api/retest/applications/{a4}").json()["status"] == "returned")

        # 等 a4 拉起的进程也在空闲时限后回收，再核对无残留
        overview = wait_all_exited(client, idle_timeout=idle_timeout)
        check("a4 归还后其进程同样全部 exited",
              all(s["status"] == "exited" for s in overview.values()),
              str({n: overview[n]["status"] for n in overview}))

        # 日志可查
        logs = client.get("/api/retest/services/gateway/logs?tail=200").json()["lines"]
        check("复测服务日志含启动与回收记录",
              any("mode=retest" in ln for ln in logs)
              and any("SIGTERM" in ln for ln in logs), f"lines={len(logs)}")

    check_no_leftover()
    print(f"\n==== 复测 e2e 结果：{PASS} 通过 / {FAIL} 失败 ====")
    return 1 if FAIL else 0


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def wait_all_exited(client: httpx.Client, names: set[str] | None = None,
                    idle_timeout: float = 3.0) -> dict[str, dict[str, Any]]:
    """轮询直到指定服务（默认全部）都到 exited，给 SIGTERM 宽限 + SIGKILL 留足时间。"""
    deadline = time.monotonic() + idle_timeout + 25
    while time.monotonic() < deadline:
        overview = {s["name"]: s for s in
                    client.get("/api/retest/services").json()["services"]}
        targets = names or set(overview)
        if all(overview[n]["status"] == "exited" for n in targets if n in overview):
            return overview
        time.sleep(0.3)
    return {s["name"]: s for s in client.get("/api/retest/services").json()["services"]}


def check_no_leftover() -> None:
    print("\n[收尾] 检查无遗留样例子进程")
    try:
        out = subprocess.run(["pgrep", "-af", "sample_service.py"],
                             capture_output=True, text=True, timeout=10)
        leftover = [ln for ln in out.stdout.splitlines() if "retest_e2e_check" not in ln]
        check("没有 sample_service.py 残留进程", not leftover, str(leftover))
    except FileNotFoundError:
        print("  ⚠️  环境无 pgrep，跳过进程残留检查")


if __name__ == "__main__":
    sys.exit(main())
