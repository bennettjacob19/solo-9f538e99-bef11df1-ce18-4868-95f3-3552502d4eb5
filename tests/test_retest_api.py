"""临时复测环境的单元与 API 测试（不拉起真实子进程的部分用 TestClient，
真实进程链路见 test_retest_real.py）。"""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from app.graph import GraphValidationError, build_retest_graph
from app.main import app
from app.retest import RetestManager, topo_order, transitive_closure
from app.schemas import RetestApplicationCreate, RetestCatalog


CATALOG = {
    "services": [
        {"name": "gateway", "startup_delay_seconds": 0},
        {"name": "worker", "startup_delay_seconds": 0},
        {"name": "api", "startup_delay_seconds": 0},
        {"name": "db", "startup_delay_seconds": 0},
    ],
    "edges": [
        {"caller": "gateway", "callee": "api"},
        {"caller": "worker", "callee": "api"},
        {"caller": "api", "callee": "db"},
    ],
}


def test_topo_order_deps_first():
    catalog = RetestCatalog(**CATALOG)
    names, callers, callees = build_retest_graph(catalog.services, catalog.edges)
    order = topo_order(names, callees)
    # db 必须早于 api，api 必须早于 gateway/worker
    assert order.index("db") < order.index("api")
    assert order.index("api") < order.index("gateway")
    assert order.index("api") < order.index("worker")


def test_closure_gateway_contains_chain():
    catalog = RetestCatalog(**CATALOG)
    _, _, callees = build_retest_graph(catalog.services, catalog.edges)
    needed = transitive_closure("gateway", callees)
    assert set(needed) == {"gateway", "api", "db"}
    # 拓扑序：db -> api -> gateway
    assert needed.index("db") < needed.index("api") < needed.index("gateway")


def test_closure_worker_excludes_gateway():
    catalog = RetestCatalog(**CATALOG)
    _, _, callees = build_retest_graph(catalog.services, catalog.edges)
    needed = transitive_closure("worker", callees)
    assert set(needed) == {"worker", "api", "db"}
    assert "gateway" not in needed


def test_retest_catalog_cycle_rejected():
    bad = {
        "services": [{"name": "a"}, {"name": "b"}],
        "edges": [{"caller": "a", "callee": "b"}, {"caller": "b", "callee": "a"}],
    }
    catalog = RetestCatalog(**bad)
    with pytest.raises(GraphValidationError) as ei:
        build_retest_graph(catalog.services, catalog.edges)
    assert ei.value.cycle == ["a", "b", "a"]


def test_api_retest_catalog_and_validation():
    """走 HTTP API 测目录配置与各类校验（不创建真实申请，避免在单测里拉子进程）。"""
    with TestClient(app) as client:
        # 未配置目录先申请 -> 409
        r = client.post("/api/retest/applications", json={"entry": "gateway"})
        assert r.status_code in (400, 409)

        # 成环目录 -> 400
        r = client.put(
            "/api/retest/catalog",
            json={
                "services": [{"name": "a"}, {"name": "b"}],
                "edges": [{"caller": "a", "callee": "b"},
                          {"caller": "b", "callee": "a"}],
            },
        )
        assert r.status_code == 400
        assert r.json()["detail"]["cycle"] == ["a", "b", "a"]

        # 自环 -> 400
        r = client.put(
            "/api/retest/catalog",
            json={"services": [{"name": "x"}],
                  "edges": [{"caller": "x", "callee": "x"}]},
        )
        assert r.status_code == 400

        # 合法目录
        r = client.put("/api/retest/catalog", json=CATALOG)
        assert r.status_code == 200
        body = r.json()
        assert body["configured"] is True
        assert body["topo_order"].index("db") < body["topo_order"].index("api")
        assert body["topo_order"].index("api") < body["topo_order"].index("gateway")

        # 未知入口 -> 400
        r = client.post("/api/retest/applications", json={"entry": "ghost"})
        assert r.status_code == 400

        # 未知申请与未知服务日志 -> 404
        assert client.get("/api/retest/applications/nope").status_code == 404
        assert client.get("/api/retest/services/ghost/logs").status_code == 404

        # 服务总览结构（此刻还没有进程）
        svc = client.get("/api/retest/services").json()
        assert "idle_timeout_seconds" in svc and svc["services"] == []

        # OpenAPI / docs 暴露了复测入口
        spec = client.get("/openapi.json").json()
        assert "/api/retest/applications" in spec["paths"]
        assert client.get("/docs").status_code == 200


def test_manager_return_unknown_raises():
    manager = RetestManager()
    with pytest.raises(KeyError):
        import asyncio
        asyncio.run(manager.return_application("missing"))
