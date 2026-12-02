#!/usr/bin/env bash
# 启动 tp-job
# - 用 pid 文件定位进程(支持同机多实例:每个实例独立目录,各自维护 tp-job.pid)
# - 自动检测 CPU 架构,选对应二进制:tp-job-linux-amd64 / tp-job-linux-arm64
# 用法: ./start.sh [附加参数,默认 -config config.release.yaml]

set -euo pipefail
cd "$(dirname "$0")"

PIDFILE=tp-job.pid
LOG=stdio.log

is_tp_job_pid() {
  local pid="$1"
  [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null || return 1
  local cmd
  cmd=$(ps -p "$pid" -o args= 2>/dev/null || true)
  case "$cmd" in
    *tp-job*) return 0 ;;
    *) return 1 ;;
  esac
}

# 1) 用 pid 文件查重:已在运行则不重复拉起(校验进程名防 PID 复用误判)
if [ -f "$PIDFILE" ]; then
  PID=$(cat "$PIDFILE" 2>/dev/null || true)
  if is_tp_job_pid "$PID"; then
    echo "已在运行,PID=$PID(按 $PIDFILE)"
    exit 1
  fi
  # pid 文件残留或 PID 已被其他进程复用,清理
  rm -f "$PIDFILE"
fi

# 2) 检测架构,选择二进制
ARCH=$(uname -m)
case "$ARCH" in
  x86_64|amd64)  BIN=tp-job-linux-amd64 ;;
  aarch64|arm64) BIN=tp-job-linux-arm64 ;;
  *) echo "错误: 不支持的架构 $ARCH" >&2; exit 1 ;;
esac

if [ ! -x "$BIN" ]; then
  echo "错误: 找不到可执行文件或缺少执行权限 $BIN(当前架构 $ARCH)" >&2
  exit 1
fi

# 3) 启动(默认使用安全 release 配置;传参时完整透传 "$@";日志追加避免覆盖崩溃现场)
if [ "$#" -eq 0 ]; then
  set -- -config config.release.yaml
fi
nohup ./"$BIN" "$@" >> "$LOG" 2>&1 &
PID=$!
echo "$PID" > "$PIDFILE"
echo "已启动 [$BIN $*] PID=$PID,日志: $LOG,pid: $PIDFILE"

sleep 1
if kill -0 "$PID" 2>/dev/null; then
  echo "进程存活,启动成功"
else
  echo "警告: 进程未存活,请检查 $LOG" >&2
  rm -f "$PIDFILE"
  exit 1
fi
