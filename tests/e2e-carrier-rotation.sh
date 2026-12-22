#!/usr/bin/env bash
# R3.4 真实双二进制（rh-server + rh-client）Make-Before-Break 轮换闭环 E2E 测试。
# 依赖 debug 构建的 `RH_TEST_CARRIER_TIMING=fast`（50ms tick / 200ms TTL），
# 真实拉起 rh-server + rh-client，验证：
#   1) 持续并发 TCP 短连接 + 跨越轮换边界的预热空闲流下完成 >= 2 次 Make-Before-Break 轮换；
#   2) 全部并发业务请求 0 失败（精确回显）；
#   3) 真实客户端日志记录 >= 2 次 `carrier rotated (make-before-break)` 与 `carrier drained and closed`；
#   4) 真实服务端 `/metrics` 记录 `rabbithole_tcp_pool_dead_filtered_total > 0`
#      且 `rabbithole_start_forward_retry_total{result="failed"} == 0`；
#   5) 轮换收敛后 OS 级客户端到控制口的 ESTABLISHED TCP 载体连接数回归 2（0 载体泄漏）。
#
# 用法: tests/e2e-carrier-rotation.sh [二进制目录](默认 target/debug)
set -u
BIN_DIR="${1:-target/debug}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
SERVER="$ROOT/$BIN_DIR/rh-server"
CLIENT="$ROOT/$BIN_DIR/rh-client"
WORK=$(mktemp -d /tmp/rh-rot-e2e.XXXXXX)
PASS=0; FAIL=0
PIDS=()

cleanup() {
  for p in "${PIDS[@]:-}"; do kill "$p" 2>/dev/null || true; done
  local waited=0 alive=1
  while [ "$waited" -lt 10 ]; do
    alive=0
    for p in "${PIDS[@]:-}"; do kill -0 "$p" 2>/dev/null && alive=1; done
    [ "$alive" = "0" ] && break
    sleep 1; waited=$((waited+1))
  done
  if [ "$alive" = "1" ]; then
    for p in "${PIDS[@]:-}"; do kill -9 "$p" 2>/dev/null || true; done
  fi
  for p in "${PIDS[@]:-}"; do wait "$p" 2>/dev/null || true; done
  rm -rf "$WORK"
}
trap cleanup EXIT

ok()    { PASS=$((PASS+1)); echo "PASS: $1"; }
bad()   { FAIL=$((FAIL+1)); echo "FAIL: $1"; }
check() { if [ "$1" = "0" ]; then ok "$2"; else bad "$2"; fi; }

if [ ! -x "$SERVER" ] || [ ! -x "$CLIENT" ]; then
  echo "ERROR: 找不到 $SERVER 或 $CLIENT，请先执行 cargo build -p rh-server -p rh-client" >&2
  exit 2
fi

# 动态挑选 5 个空闲本地端口（避免与并行 e2e.sh 冲突）
read -r API_PORT CTL_PORT METRICS_PORT ECHO_PORT PROXY_PORT < <(python3 - <<'PY'
import socket
socks = []
ports = []
for _ in range(5):
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    ports.append(str(s.getsockname()[1]))
    socks.append(s)
for s in socks:
    s.close()
print(" ".join(ports))
PY
)

ADMIN_USER="admin"
ADMIN_PASS="Rot-e2e-pass-123"
echo "== rabbithole R3.4 carrier rotation E2E ($WORK, ctl=$CTL_PORT proxy=$PROXY_PORT) =="

# 1) 本地 TCP Echo 后端
python3 - "$ECHO_PORT" <<'PY' &
import socket, threading, sys
s = socket.socket()
s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
s.bind(("127.0.0.1", int(sys.argv[1])))
s.listen(128)
def handle(c):
    try:
        while True:
            d = c.recv(65536)
            if not d:
                break
            c.sendall(d)
    except OSError:
        pass
    finally:
        c.close()
while True:
    c, _ = s.accept()
    threading.Thread(target=handle, args=(c,), daemon=True).start()
PY
PIDS+=($!)

# 2) 启动真实 rh-server（TCP 多载体 + Prometheus /metrics）
cat > "$WORK/server.toml" <<EOF
bind_addr = "127.0.0.1"
bind_protocol = "tcp"
bind_port = $CTL_PORT
multiplex = true
[web]
bind_addr = "127.0.0.1"
port = $API_PORT
[ports]
auto_range = "21000-22000"
[limits]
default_pool_size = 4
[metrics]
enable_prometheus = true
bind_addr = "127.0.0.1"
port = $METRICS_PORT
[log]
level = "info"
EOF

"$SERVER" --config "$WORK/server.toml" admin create "$ADMIN_USER" "$ADMIN_PASS" >/dev/null 2>&1
check $? "真实 rh-server 管理员初始化"

"$SERVER" --config "$WORK/server.toml" >"$WORK/server.log" 2>&1 &
SRV_PID=$!; PIDS+=($SRV_PID)

# 等待 API 就绪
TOKEN=""
for _ in $(seq 1 30); do
  TOKEN=$(curl -s -X POST "http://127.0.0.1:$API_PORT/api/auth/login" \
    -H 'Content-Type: application/json' \
    -d "{\"username\":\"$ADMIN_USER\",\"password\":\"$ADMIN_PASS\"}" \
    | python3 -c 'import json,sys; print(json.load(sys.stdin)["data"]["accessToken"])' 2>/dev/null || true)
  [ -n "$TOKEN" ] && break
  sleep 0.2
done
[ -n "$TOKEN" ]; check $? "真实 rh-server 登录获取 JWT"

# 创建客户端与 TCP 代理（pool_size=4，确保轮换边界存在预热空闲流）
CRESP=$(curl -s -X POST "http://127.0.0.1:$API_PORT/api/clients" \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"name":"rot-e2e-cli"}')
CLIENT_ID=$(echo "$CRESP" | python3 -c 'import json,sys; print(json.load(sys.stdin)["data"]["id"])' 2>/dev/null || true)
SECRET=$(echo "$CRESP" | python3 -c 'import json,sys; print(json.load(sys.stdin)["data"]["secret"])' 2>/dev/null || true)
[ -n "$CLIENT_ID" ] && [ -n "$SECRET" ]; check $? "创建客户端凭据"

SCode=$(curl -s -X POST "http://127.0.0.1:$API_PORT/api/services" \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d "{\"client_id\":\"$CLIENT_ID\",\"name\":\"rot-echo\",\"kind\":\"tcp\",\"bind_port\":$PROXY_PORT,\"target_host\":\"127.0.0.1\",\"target_port\":$ECHO_PORT,\"pool_size\":4,\"enabled\":true}" \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["code"])' 2>/dev/null || echo "err")
[ "$SCode" = "0" ]; check $? "创建 TCP 代理（pool_size=4）"

# 3) 启动真实 rh-client（debug-only RH_TEST_CARRIER_TIMING=fast：显式锁定 min/max=2 + 50ms tick / 200ms TTL）
cat > "$WORK/client.toml" <<EOF
server_addr = "127.0.0.1:$CTL_PORT"
protocol = "tcp"
multiplex = true
client_id = "$CLIENT_ID"
secret = "$SECRET"
log_level = "info"

[carrier_pool]
min_carriers = 2
max_carriers = 2
EOF

RH_TEST_CARRIER_TIMING=fast "$CLIENT" --config "$WORK/client.toml" >"$WORK/client.log" 2>&1 &
CLI_PID=$!; PIDS+=($CLI_PID)

# 等待客户端完成多载体激活且硬断言显式 min/max=2 下探收敛生效
READY=0
for _ in $(seq 1 40); do
  if grep -q "pool sizing" "$WORK/client.log" 2>/dev/null; then
    READY=1
    break
  fi
  sleep 0.1
done
SIZING_LINES=$(grep "pool sizing" "$WORK/client.log" 2>/dev/null | python3 -c 'import re,sys; print(re.sub(r"\x1b\[[0-9;]*m", "", sys.stdin.read()), end="")' || true)
SIZING_OK=0
if [ "$READY" = "1" ] && [ -n "$SIZING_LINES" ]; then
  SIZING_OK=1
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    if ! (printf '%s\n' "$line" | grep -q "initial_k=2" \
      && printf '%s\n' "$line" | grep -q "min_k=2" \
      && printf '%s\n' "$line" | grep -q "max_k=2" \
      && printf '%s\n' "$line" | grep -q "elastic=false"); then
      SIZING_OK=0
      break
    fi
  done <<< "$SIZING_LINES"
fi
[ "$SIZING_OK" = "1" ]
check $? "真实 rh-client 完成 WAN 轮换多载体池激活（显式 min/max=2）"

# 4) 持续并发短连接 + 跨轮换边界预热流验证
python3 - "$PROXY_PORT" "$WORK/client.log" <<'PY'
import concurrent.futures, socket, sys, time

port = int(sys.argv[1])
log_path = sys.argv[2]

def one_echo(seq):
    payload = f"rot-e2e-req-{seq:05d}\n".encode()
    with socket.create_connection(("127.0.0.1", port), timeout=5.0) as s:
        s.settimeout(5.0)
        s.sendall(payload)
        got = b""
        while len(got) < len(payload):
            chunk = s.recv(4096)
            if not chunk:
                raise RuntimeError(f"short read on seq={seq}: {got!r}")
            got += chunk
        if got != payload:
            raise RuntimeError(f"mismatch on seq={seq}: {got!r} != {payload!r}")

def count_log(needle):
    try:
        with open(log_path, "r", encoding="utf-8", errors="ignore") as f:
            return f.read().count(needle)
    except OSError:
        return 0

total_ok = 0
failures = []
seq = 0
# 跑多轮并发突发 + 350ms 静默间隔（确保预热空闲流完整跨越 200ms TTL + 60ms grace 触发 drain_idle_cancel FIN）
deadline = time.monotonic() + 8.0
with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
    for rnd in range(12):
        futs = []
        for _ in range(8):
            seq += 1
            futs.append(ex.submit(one_echo, seq))
        for f in futs:
            try:
                f.result()
                total_ok += 1
            except Exception as e:
                failures.append(str(e))
        # 停顿让预热流在空闲态跨越至少 1 次 Make-Before-Break 轮换与排空 FIN 冲刷
        time.sleep(0.35)
        if count_log("carrier rotated (make-before-break)") >= 3 and count_log("carrier drained and closed") >= 3 and rnd >= 5:
            break
        if time.monotonic() > deadline:
            break

# 收尾再发 1 批，强制服务端 TcpPool 消费并过滤最后一轮轮换留下的死预热流
with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
    futs = [ex.submit(one_echo, seq + 1 + i) for i in range(8)]
    for f in futs:
        try:
            f.result()
            total_ok += 1
        except Exception as e:
            failures.append(str(e))

print(f"traffic summary: ok={total_ok} failed={len(failures)}")
if failures:
    print("sample failure:", failures[:3], file=sys.stderr)
    sys.exit(1)
if total_ok < 40:
    print(f"too few requests: {total_ok}", file=sys.stderr)
    sys.exit(1)
PY
check $? "跨多轮 Make-Before-Break 轮换并发短连接 0 失败"

# 等待最后一轮排空载体彻底收口
sleep 0.5

# 5) 核验客户端日志：至少 2 次 Make-Before-Break 轮换与 2 次排空关停
ROT_CNT=$(grep -c "carrier rotated (make-before-break)" "$WORK/client.log" 2>/dev/null || true)
DRN_CNT=$(grep -c "carrier drained and closed" "$WORK/client.log" 2>/dev/null || true)
ROT_CNT="${ROT_CNT:-0}"
DRN_CNT="${DRN_CNT:-0}"
echo "client log: rotated=$ROT_CNT drained=$DRN_CNT"
[ "$ROT_CNT" -ge 2 ]; check $? "真实客户端完成 >= 2 次 Make-Before-Break 轮换 (actual=$ROT_CNT)"
[ "$DRN_CNT" -ge 2 ]; check $? "真实客户端完成 >= 2 次旧载体排空关闭 (actual=$DRN_CNT)"

# 6) 核验真实服务端 /metrics：TcpPool 死流过滤 > 0 且 START_FORWARD 重试失败 == 0
METRICS=$(curl -s -m 5 "http://127.0.0.1:$METRICS_PORT/metrics")
DEAD_FILTERED=$(echo "$METRICS" | awk '/^rabbithole_tcp_pool_dead_filtered_total /{print int($2)}' | tail -n 1)
DEAD_FILTERED="${DEAD_FILTERED:-0}"
RETRY_FAILED=$(echo "$METRICS" | awk '/^rabbithole_start_forward_retry_total\{result="failed"\} /{print int($2)}' | tail -n 1)
RETRY_FAILED="${RETRY_FAILED:-0}"
echo "server metrics: tcp_pool_dead_filtered=$DEAD_FILTERED start_forward_retry_failed=$RETRY_FAILED"
[ "$DEAD_FILTERED" -gt 0 ]; check $? "真实服务端 TcpPool 过滤死预热流 > 0 (actual=$DEAD_FILTERED)"
[ "$RETRY_FAILED" -eq 0 ]; check $? "真实服务端 START_FORWARD 不可恢复重试失败 == 0 (actual=$RETRY_FAILED)"

# 7) 核验 OS 级客户端→服务端控制口 ESTABLISHED TCP 连接数回归 2（0 载体泄漏）
if ! command -v lsof >/dev/null 2>&1 && ! command -v ss >/dev/null 2>&1; then
  echo "SKIP: 缺少 lsof 与 ss，跳过 OS 级 TCP 连接数检查"
else
  CONVERGED=0
  CUR_SOCKS=0
  for _ in $(seq 1 20); do
    if command -v lsof >/dev/null 2>&1; then
      # 注：rh-transport 明文 TCP 路径对每条载体通过 dup 拆分读写 fd，lsof 会按 fd 打印 2 行同四元组；
      # 按四元组去重（$9）才是真实 ESTABLISHED TCP 连接数。
      CUR_SOCKS=$(lsof -nP -a -p "$CLI_PID" -iTCP:"$CTL_PORT" -sTCP:ESTABLISHED 2>/dev/null | awk 'NR>1{print $9}' | sort -u | wc -l | tr -d ' ')
    else
      CUR_SOCKS=$(ss -tnp state established "( dport = :$CTL_PORT )" 2>/dev/null | grep -c "pid=$CLI_PID," || echo 0)
    fi
    if [ "$CUR_SOCKS" -eq 2 ]; then
      CONVERGED=1
      break
    fi
    sleep 0.1
  done
  [ "$CONVERGED" = "1" ]; check $? "OS 级客户端载体 TCP 连接数收敛回 2（0 载体泄漏, last=${CUR_SOCKS}）"
fi

echo "== R3.4 真实双二进制轮换 E2E 结果: PASS=$PASS FAIL=$FAIL =="
if [ "$FAIL" != "0" ]; then
  echo "--- client.log (tail 30) ---"
  tail -n 30 "$WORK/client.log" 2>/dev/null || true
  echo "--- server.log (tail 30) ---"
  tail -n 30 "$WORK/server.log" 2>/dev/null || true
  exit 1
fi
exit 0
