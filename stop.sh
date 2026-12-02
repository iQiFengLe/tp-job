#!/usr/bin/env bash
# 停止 tp-job:只按 pid 文件里的 PID 精确停这一个进程
# (同机多实例时,每个实例独立目录、各自的 tp-job.pid,互不影响)
# 先优雅 SIGTERM,超时再 SIGKILL
# 用法: ./stop.sh

cd "$(dirname "$0")"

PIDFILE=tp-job.pid
WAIT=35  # 优雅等待秒数(须 > main.go 的 30s 关闭总预算,避免中途 SIGKILL 打断写库)

if [ ! -f "$PIDFILE" ]; then
  echo "未找到 $PIDFILE,可能未在运行"
  exit 0
fi

PID=$(cat "$PIDFILE" 2>/dev/null || true)
if [ -z "$PID" ]; then
  echo "$PIDFILE 为空"
  rm -f "$PIDFILE"
  exit 0
fi

if ! kill -0 "$PID" 2>/dev/null; then
  echo "进程 $PID 不在运行,清理残留 $PIDFILE"
  rm -f "$PIDFILE"
  exit 0
fi

# 校验 PID 确实对应 tp-job 进程,防止崩溃后 OS PID 复用误杀无关进程
CMD=$(ps -p "$PID" -o args= 2>/dev/null || true)
case "$CMD" in
  *tp-job*) ;;
  *)
    echo "警告: PID=$PID ($CMD) 不是 tp-job 进程,跳过 kill 并清理陈旧 $PIDFILE" >&2
    rm -f "$PIDFILE"
    exit 0
    ;;
esac

echo "停止中 PID=$PID"
kill "$PID" 2>/dev/null || true

for _ in $(seq 1 "$WAIT"); do
  if ! kill -0 "$PID" 2>/dev/null; then
    echo "已停止"
    rm -f "$PIDFILE"
    exit 0
  fi
  sleep 1
done

echo "优雅停止超时,强制杀死 PID=$PID"
kill -9 "$PID" 2>/dev/null || true
rm -f "$PIDFILE"
echo "已强制停止"
