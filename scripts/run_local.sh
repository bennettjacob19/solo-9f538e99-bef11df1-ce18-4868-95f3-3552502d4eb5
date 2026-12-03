#!/usr/bin/env bash
# 本地直接启动控制面（等价于 Docker 容器内的启动命令）。
# 可选环境变量：
#   RETEST_IDLE_TIMEOUT_SECONDS  临时复测进程的空闲回收时限（默认 30s）
#   RETEST_RECLAIM_GRACE_SECONDS 回收时 SIGTERM->SIGKILL 宽限（默认 5s）
#   RETEST_SWEEP_INTERVAL_SECONDS 空闲扫描间隔（默认 1s）
set -euo pipefail
cd "$(dirname "$0")/.."

export DRILL_RUNS_DIR="${DRILL_RUNS_DIR:-$PWD/runs}"
export ORCHESTRATOR_BASE_URL="${ORCHESTRATOR_BASE_URL:-http://127.0.0.1:${PORT:-8000}}"
export RETEST_IDLE_TIMEOUT_SECONDS="${RETEST_IDLE_TIMEOUT_SECONDS:-30}"
export RETEST_RECLAIM_GRACE_SECONDS="${RETEST_RECLAIM_GRACE_SECONDS:-5}"
export RETEST_SWEEP_INTERVAL_SECONDS="${RETEST_SWEEP_INTERVAL_SECONDS:-1}"

echo "启动关停演练/临时复测控制面: http://${HOST:-127.0.0.1}:${PORT:-8000}  (/docs)"
exec python3 -m uvicorn app.main:app --host "${HOST:-127.0.0.1}" --port "${PORT:-8000}"
