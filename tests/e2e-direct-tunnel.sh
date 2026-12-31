#!/usr/bin/env bash
# Direct Tunnel（客户端直连中转隧道）本机多进程 E2E 测试套件。
# 用法: bash tests/e2e-direct-tunnel.sh [二进制目录](默认 target/release)
# 覆盖：
#   T1: 默认 TLS + PEER_CERT 零配置防 MITM + 自动/手动端口分配 + 单隧道 TCP/UDP 多规则复用
#   T2: 分段诊断 (无目标与带目标探测)
#   T3: 双密钥零中断轮换 (存量连接不断流 + 新建连接切新密钥)
#   T4: 零 server 数据转发 (SIGKILL 杀掉 rh-server 后存量与新建直连流均持续通信)
#   T5: 流量统计周期上报、实时查询与 reset-traffic 清零
#   T6: 规则级带宽限速 (TokenBucket)
#   T7: 主备双出口故障转移 (杀掉主出口自动切备出口)
#   T8: 多跳链路 A(entry) -> B(middle) -> C(exit) 端到端转发
#   T9: 出口异端口外部映射 (connect_ip=IP:ext_port) + 多载体池实证与诊断精确校验
set -u
BIN_DIR="${1:-target/release}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
if [[ "$BIN_DIR" = /* ]]; then
  SERVER="$BIN_DIR/rh-server"
  CLIENT="$BIN_DIR/rh-client"
else
  SERVER="$ROOT/$BIN_DIR/rh-server"
  CLIENT="$ROOT/$BIN_DIR/rh-client"
fi
[ -x "$SERVER" ] || { echo "FAIL: 缺少可执行文件 $SERVER (请先 cargo build --release)"; exit 1; }
[ -x "$CLIENT" ] || { echo "FAIL: 缺少可执行文件 $CLIENT (请先 cargo build --release)"; exit 1; }

WORK=$(mktemp -d /tmp/rh-e2e-dt.XXXXXX)
PASS=0
FAIL=0
PIDS=()
SERVER_PID=""
EXIT1_PID=""

CTRL_PORT=28100
WEB_PORT=28080
ECHO_TCP_PORT=29501
ECHO_UDP_PORT=29502
API="http://127.0.0.1:${WEB_PORT}"

cleanup() {
  for p in "${PIDS[@]:-}"; do
    [ -n "$p" ] && kill "$p" 2>/dev/null || true
  done
  local waited=0 alive=1
  while [ "$waited" -lt 10 ]; do
    alive=0
    for p in "${PIDS[@]:-}"; do
      [ -n "$p" ] && kill -0 "$p" 2>/dev/null && alive=1
    done
    [ "$alive" = "0" ] && break
    sleep 1
    waited=$((waited + 1))
  done
  if [ "$alive" = "1" ]; then
    for p in "${PIDS[@]:-}"; do
      [ -n "$p" ] && kill -9 "$p" 2>/dev/null || true
    done
  fi
  rm -rf "$WORK"
}
trap cleanup EXIT

ok() { PASS=$((PASS + 1)); echo "PASS: $1"; }
bad() { FAIL=$((FAIL + 1)); echo "FAIL: $1"; }

port_free_tcp() {
  python3 -c 'import socket,sys
s=socket.socket()
s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
try:
 s.bind(("127.0.0.1",int(sys.argv[1]))); s.close(); sys.exit(0)
except OSError: sys.exit(1)' "$1"
}

port_free_udp() {
  python3 -c 'import socket,sys
s=socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
try:
 s.bind(("127.0.0.1",int(sys.argv[1]))); s.close(); sys.exit(0)
except OSError: sys.exit(1)' "$1"
}

for p in $CTRL_PORT $WEB_PORT $ECHO_TCP_PORT; do
  if ! port_free_tcp "$p"; then
    echo "FAIL: TCP 端口 $p 已被占用，放弃运行"
    exit 2
  fi
done
if ! port_free_udp "$ECHO_UDP_PORT"; then
  echo "FAIL: UDP 端口 $ECHO_UDP_PORT 已被占用，放弃运行"
  exit 2
fi

# ---------- 1. 启动本地 TCP + UDP Echo 服务 ----------
python3 - "$ECHO_TCP_PORT" "$ECHO_UDP_PORT" > "$WORK/echo.log" 2>&1 <<'PYEOF' &
import socket, sys, threading
tcp_port, udp_port = int(sys.argv[1]), int(sys.argv[2])

def handle_tcp(conn):
    try:
        while True:
            data = conn.recv(65536)
            if not data:
                break
            conn.sendall(data)
    except Exception:
        pass
    finally:
        conn.close()

def tcp_srv():
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.bind(("127.0.0.1", tcp_port))
    s.listen(128)
    while True:
        c, _ = s.accept()
        threading.Thread(target=handle_tcp, args=(c,), daemon=True).start()

def udp_srv():
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.bind(("127.0.0.1", udp_port))
    while True:
        data, addr = s.recvfrom(65535)
        s.sendto(data, addr)

threading.Thread(target=tcp_srv, daemon=True).start()
threading.Thread(target=udp_srv, daemon=True).start()
threading.Event().wait()
PYEOF
PIDS+=($!)

# ---------- 2. 配置并启动 rh-server ----------
cat > "$WORK/server.toml" <<TOML
bind_addr = "127.0.0.1"
bind_port = ${CTRL_PORT}
bind_protocol = "tcp"
multiplex = true

[web]
bind_addr = "127.0.0.1"
port = ${WEB_PORT}
jwt_secret = "e2e-direct-tunnel-jwt-secret-key-0123456789"

[log]
level = "info"
TOML

"$SERVER" --config "$WORK/server.toml" admin create admin adminpass123 > "$WORK/admin.log" 2>&1 || {
  echo "FAIL: 创建管理员失败"; cat "$WORK/admin.log"; exit 1
}

start_server() {
  "$SERVER" --config "$WORK/server.toml" >> "$WORK/server.log" 2>&1 &
  SERVER_PID=$!
  PIDS+=("$SERVER_PID")
  for _ in $(seq 1 40); do
    if curl -sf "${API}/api/auth/login" -H 'Content-Type: application/json' \
      -d '{"username":"admin","password":"adminpass123"}' > "$WORK/login.json" 2>/dev/null; then
      return 0
    fi
    sleep 0.25
  done
  return 1
}

start_server || { echo "FAIL: rh-server 启动超时"; cat "$WORK/server.log"; exit 1; }
TOKEN=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["data"]["accessToken"])' "$WORK/login.json")

api_call() {
  local method="$1" path="$2" body="${3:-}"
  if [ -n "$body" ]; then
    curl -sf -X "$method" "${API}${path}" \
      -H "Authorization: Bearer ${TOKEN}" \
      -H "Content-Type: application/json" \
      -d "$body"
  else
    curl -sf -X "$method" "${API}${path}" \
      -H "Authorization: Bearer ${TOKEN}"
  fi
}

api_call_ok() {
  local resp
  resp=$(api_call "$@") || return 1
  python3 -c 'import json,sys; d=json.loads(sys.argv[1]); assert d.get("code")==0, d' "$resp" || return 1
  printf '%s' "$resp"
}

# ---------- 3. 创建并启动 4 个 rh-client (entry / mid / exit1 / exit2) ----------
create_and_start_client() {
  local name="$1" payload="$2" out_var="$3" pid_var="${4:-}"
  local resp cid sec
  resp=$(api_call POST /api/clients "$payload")
  cid=$(python3 -c 'import json,sys; d=json.loads(sys.argv[1]); assert d["code"]==0, d; print(d["data"]["id"])' "$resp")
  sec=$(python3 -c 'import json,sys; d=json.loads(sys.argv[1]); print(d["data"]["secret"])' "$resp")
  cat > "$WORK/client-${name}.toml" <<TOML
server_addr = "127.0.0.1:${CTRL_PORT}"
protocol = "tcp"
client_id = "${cid}"
secret = "${sec}"
TOML
  "$CLIENT" --config "$WORK/client-${name}.toml" > "$WORK/client-${name}.log" 2>&1 &
  local pid=$!
  PIDS+=("$pid")
  eval "${out_var}=${cid}"
  if [ -n "$pid_var" ]; then
    eval "${pid_var}=${pid}"
  fi
}

create_and_start_client entry '{"name":"entry","listen_ip":"127.0.0.1","port_range":"29000-29020","port_alloc_mode":"sequential"}' CID_ENTRY
create_and_start_client mid   '{"name":"mid","public_ipv4":"127.0.0.1","listen_ip":"127.0.0.1","port_range":"31000-31010","port_alloc_mode":"sequential"}' CID_MID
create_and_start_client exit1 '{"name":"exit1","public_ipv4":"127.0.0.1","listen_ip":"127.0.0.1","port_range":"31011-31020","port_alloc_mode":"sequential","allow_private_egress":true}' CID_EXIT1 EXIT1_PID
create_and_start_client exit2 '{"name":"exit2","public_ipv4":"127.0.0.1","listen_ip":"127.0.0.1","port_range":"31021-31030","port_alloc_mode":"sequential","allow_private_egress":true}' CID_EXIT2

# 等待客户端全部在线且声明 direct_tunnel capability（支持传入目标数量，默认 4）
wait_clients_online() {
  local want="${1:-4}"
  for _ in $(seq 1 40); do
    local list
    list=$(api_call GET /api/clients)
    if python3 -c 'import json,sys
rows = json.loads(sys.argv[1])["data"]
want = int(sys.argv[2])
ok = [r for r in rows if r["online"] and r.get("supports_direct_tunnel")]
sys.exit(0 if len(ok) >= want else 1)' "$list" "$want"; then
      return 0
    fi
    sleep 0.25
  done
  return 1
}

wait_clients_online || { echo "FAIL: 客户端未全部上线"; cat "$WORK/server.log"; cat "$WORK/client-entry.log"; exit 1; }
ok "4 个 rh-client 上线并声明 direct_tunnel capability"

# ---------- T1: 默认 TLS + 自动/手动端口分配 + 单隧道 TCP/UDP 多规则复用 ----------
T1_RESP=$(api_call POST /api/direct-tunnels "{
  \"name\": \"dt-tls-main\",
  \"enabled\": true,
  \"protocol\": \"tls\",
  \"allow_private_targets\": true,
  \"nodes\": [
    {\"client_id\": \"${CID_ENTRY}\", \"role\": \"entry\", \"hop_index\": 0, \"strategy\": \"fifo\"},
    {\"client_id\": \"${CID_EXIT1}\", \"role\": \"exit\", \"hop_index\": 1, \"listen_port\": 0, \"priority\": 10}
  ]
}")
if echo "$T1_RESP" | grep -q "auth_secret"; then
  bad "T1: API 响应泄露了 auth_secret"
else
  ok "T1: API 响应无 auth_secret 泄露"
fi
T1_ID=$(python3 -c 'import json,sys; d=json.loads(sys.argv[1]); assert d["code"]==0, d; ex=[n for n in d["data"]["nodes"] if n["role"]=="exit"][0]; assert 31011<=ex["listen_port"]<=31020 and ex["port_auto"], ex; print(d["data"]["id"])' "$T1_RESP")

F1_RESP=$(api_call POST /api/direct-forwards "{
  \"tunnel_id\": ${T1_ID},
  \"name\": \"fwd-tcp-auto\",
  \"enabled\": true,
  \"protocol\": \"tcp\",
  \"listen_port\": 0,
  \"remote_addrs\": [\"127.0.0.1:${ECHO_TCP_PORT}\"]
}")
F1_ID=$(python3 -c 'import json,sys; d=json.loads(sys.argv[1]); assert d["code"]==0, d; assert 29000<=d["data"]["listen_port"]<=29020 and d["data"]["port_auto"], d; print(d["data"]["id"])' "$F1_RESP")
F1_PORT=$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["data"]["listen_port"])' "$F1_RESP")

F2_RESP=$(api_call POST /api/direct-forwards "{
  \"tunnel_id\": ${T1_ID},
  \"name\": \"fwd-udp-manual\",
  \"enabled\": true,
  \"protocol\": \"udp\",
  \"listen_port\": 29015,
  \"remote_addrs\": [\"127.0.0.1:${ECHO_UDP_PORT}\"]
}")
if ! python3 -c 'import json,sys; d=json.loads(sys.argv[1]); assert d["code"]==0 and d["data"]["listen_port"]==29015 and not d["data"]["port_auto"], d' "$F2_RESP"; then
  bad "T1: 手动端口 UDP 转发规则创建校验失败: $F2_RESP"
fi

sleep 0.8

tcp_echo_check() {
  local port="$1" msg="$2" host="${3:-127.0.0.1}"
  python3 - "$host" "$port" "$msg" <<'PYEOF'
import socket, sys
host, port, msg = sys.argv[1], int(sys.argv[2]), sys.argv[3].encode()
s = socket.create_connection((host, port), timeout=5)
s.settimeout(5)
s.sendall(msg)
buf = b""
while len(buf) < len(msg):
    chunk = s.recv(len(msg) - len(buf))
    if not chunk:
        break
    buf += chunk
s.close()
assert buf == msg, f"got {buf!r} != {msg!r}"
PYEOF
}

udp_echo_check() {
  local port="$1" msg="$2"
  python3 - "$port" "$msg" <<'PYEOF'
import socket, sys
port, msg = int(sys.argv[1]), sys.argv[2].encode()
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
s.settimeout(5)
s.sendto(msg, ("127.0.0.1", port))
data, _ = s.recvfrom(4096)
s.close()
assert data == msg, f"got {data!r} != {msg!r}"
PYEOF
}

if tcp_echo_check "$F1_PORT" "hello-direct-tls-tcp" && udp_echo_check 29015 "hello-direct-tls-udp"; then
  ok "T1: 默认 TLS + PEER_CERT + 自动/手工端口分配 + TCP/UDP 多规则复用通过 (tcp:${F1_PORT}, udp:29015)"
else
  bad "T1: TCP/UDP 转发失败"
fi

# ---------- T2: 分段诊断 (无目标与带目标) ----------
DIAG1=$(api_call POST "/api/direct-tunnels/${T1_ID}/diagnose" '{}')
DIAG2=$(api_call POST "/api/direct-tunnels/${T1_ID}/diagnose" "{\"target_addr\":\"127.0.0.1:${ECHO_TCP_PORT}\"}")
if python3 -c 'import json,sys
d1 = json.loads(sys.argv[1])["data"]
d2 = json.loads(sys.argv[2])["data"]
assert all(n["status"] == "ok" for n in d1["nodes"]), d1
ex2 = [n for n in d2["nodes"] if n["role"] == "exit"][0]
assert ex2["status"] == "ok" and any(r["ok"] for r in ex2["results"]), ex2
' "$DIAG1" "$DIAG2"; then
  ok "T2: 分段诊断无目标与带目标探测全绿"
else
  bad "T2: 分段诊断失败: $DIAG1 | $DIAG2"
fi

# ---------- T3: 零中断双密钥轮换 ----------
if python3 - "$F1_PORT" "$API" "$TOKEN" "$T1_ID" <<'PYEOF'
import json, socket, sys, time, urllib.request
port, api, tok, tid = int(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4]
s = socket.create_connection(("127.0.0.1", port), timeout=5)
s.settimeout(5)
s.sendall(b"before-rotate")
assert s.recv(13) == b"before-rotate"

req = urllib.request.Request(
    f"{api}/api/direct-tunnels/{tid}/rotate-secrets",
    data=b"{}",
    method="POST",
    headers={"Authorization": f"Bearer {tok}", "Content-Type": "application/json"},
)
with urllib.request.urlopen(req, timeout=10) as resp:
    d = json.loads(resp.read())
    assert d["code"] == 0, d

time.sleep(0.5)
# 存量连接不中断
s.sendall(b"after-rotate!")
assert s.recv(13) == b"after-rotate!"
s.close()

# 新建连接用新密钥正常通过
s2 = socket.create_connection(("127.0.0.1", port), timeout=5)
s2.settimeout(5)
s2.sendall(b"fresh-after-rotate")
assert s2.recv(18) == b"fresh-after-rotate"
s2.close()
PYEOF
then
  ok "T3: 双密钥零中断轮换通过（存量不断流 + 新建连接正常）"
else
  bad "T3: 双密钥轮换验证失败"
fi

# ---------- T4: 零 rh-server 数据转发 (SIGKILL 杀掉 rh-server 后业务持续通信) ----------
if python3 - "$F1_PORT" "$SERVER_PID" <<'PYEOF'
import os, signal, socket, sys, time
port, spid = int(sys.argv[1]), int(sys.argv[2])
s = socket.create_connection(("127.0.0.1", port), timeout=5)
s.settimeout(5)
s.sendall(b"alive-before-kill")
assert s.recv(17) == b"alive-before-kill"

os.kill(spid, signal.SIGKILL)
for _ in range(20):
    try:
        os.kill(spid, 0)
        time.sleep(0.1)
    except ProcessLookupError:
        break

# rh-server 已彻底死亡：存量连接与全新连接都必须完全正常
s.sendall(b"still-alive-no-server")
assert s.recv(21) == b"still-alive-no-server"
s.close()

s2 = socket.create_connection(("127.0.0.1", port), timeout=5)
s2.settimeout(5)
s2.sendall(b"brand-new-conn-no-server")
assert s2.recv(24) == b"brand-new-conn-no-server"
s2.close()
PYEOF
then
  ok "T4: 杀掉 rh-server 后存量连接与新建连接均正常通信（零 server 数据面实证）"
else
  bad "T4: 零 server 数据面验证失败"
fi

# 重启 rh-server 并等待 4 客户端重连恢复
start_server || { echo "FAIL: rh-server 重启失败"; exit 1; }
TOKEN=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["data"]["accessToken"])' "$WORK/login.json")
wait_clients_online || { echo "FAIL: 重启后客户端未重连"; exit 1; }

# ---------- T5: 流量统计上报与 reset-traffic ----------
python3 - "$F1_PORT" <<'PYEOF'
import socket, sys
port = int(sys.argv[1])
payload = b"X" * 131072
s = socket.create_connection(("127.0.0.1", port), timeout=5)
s.settimeout(10)
s.sendall(payload)
got = 0
while got < len(payload):
    chunk = s.recv(65536)
    if not chunk:
        break
    got += len(chunk)
s.close()
assert got == len(payload), f"got {got}"
PYEOF

# 等待客户端 10s 周期上报一次
T5_OK=0
for _ in $(seq 1 26); do
  FWD_JSON=$(api_call GET "/api/direct-forwards/${F1_ID}")
  if python3 -c 'import json,sys; d=json.loads(sys.argv[1])["data"]; sys.exit(0 if d["bytes_in"]>=131072 and d["bytes_out"]>=131072 else 1)' "$FWD_JSON"; then
    T5_OK=1
    break
  fi
  sleep 0.5
done
if [ "$T5_OK" = "1" ]; then
  api_call POST "/api/direct-forwards/${F1_ID}/reset-traffic" '{}' > /dev/null
  FWD_ZERO=$(api_call GET "/api/direct-forwards/${F1_ID}")
  if python3 -c 'import json,sys; d=json.loads(sys.argv[1])["data"]; assert d["bytes_in"]==0 and d["bytes_out"]==0, d' "$FWD_ZERO"; then
    ok "T5: 流量统计上报 >=128KiB 且 reset-traffic 归零通过"
  else
    bad "T5: reset-traffic 未归零: $FWD_ZERO"
  fi
else
  bad "T5: 等待流量统计上报超时"
fi

# ---------- T6: 双桶带宽限速 (规则级 128KB + 隧道级 64KB → 实效 64KB/s) ----------
api_call_ok PUT "/api/direct-tunnels/${T1_ID}" "{
  \"name\": \"dt-tls-main\",
  \"enabled\": true,
  \"protocol\": \"tls\",
  \"allow_private_targets\": true,
  \"bandwidth_limit\": \"64KB\",
  \"nodes\": [
    {\"client_id\": \"${CID_ENTRY}\", \"role\": \"entry\", \"hop_index\": 0, \"strategy\": \"fifo\"},
    {\"client_id\": \"${CID_EXIT1}\", \"role\": \"exit\", \"hop_index\": 1, \"listen_port\": 0, \"priority\": 10}
  ]
}" > /dev/null
api_call_ok PUT "/api/direct-forwards/${F1_ID}" "{
  \"tunnel_id\": ${T1_ID},
  \"name\": \"fwd-tcp-auto\",
  \"enabled\": true,
  \"protocol\": \"tcp\",
  \"listen_port\": ${F1_PORT},
  \"remote_addrs\": [\"127.0.0.1:${ECHO_TCP_PORT}\"],
  \"bandwidth_limit\": \"128KB\"
}" > /dev/null
sleep 0.6

if python3 - "$F1_PORT" <<'PYEOF'
import socket, sys, time
port = int(sys.argv[1])
payload = b"R" * (192 * 1024)
t0 = time.monotonic()
s = socket.create_connection(("127.0.0.1", port), timeout=5)
s.settimeout(15)
s.sendall(payload)
got = 0
while got < len(payload):
    chunk = s.recv(65536)
    if not chunk:
        break
    got += len(chunk)
s.close()
dt = time.monotonic() - t0
assert got == len(payload), f"got {got}"
# 双方向共 384 KiB：仅规则桶 128KB/s 约 2.0s，隧道桶 64KB/s 生效约 5.0s；下界 >= 3.2s 严格区分双桶取小
assert dt >= 3.2, f"tunnel bucket not effective: elapsed {dt:.2f}s"
PYEOF
then
  ok "T6: 双桶带宽限速（隧道 64KB/s + 规则 128KB/s）生效"
else
  bad "T6: 双桶带宽限速未生效"
fi

# 取消限速以便后续测试快速执行
api_call_ok PUT "/api/direct-forwards/${F1_ID}" "{
  \"tunnel_id\": ${T1_ID},
  \"name\": \"fwd-tcp-auto\",
  \"enabled\": true,
  \"protocol\": \"tcp\",
  \"listen_port\": ${F1_PORT},
  \"remote_addrs\": [\"127.0.0.1:${ECHO_TCP_PORT}\"],
  \"bandwidth_limit\": \"\"
}" > /dev/null

# ---------- T7: 主备双出口故障转移 ----------
api_call_ok PUT "/api/direct-tunnels/${T1_ID}" "{
  \"name\": \"dt-tls-main\",
  \"enabled\": true,
  \"protocol\": \"tls\",
  \"allow_private_targets\": true,
  \"bandwidth_limit\": \"\",
  \"nodes\": [
    {\"client_id\": \"${CID_ENTRY}\", \"role\": \"entry\", \"hop_index\": 0, \"strategy\": \"fifo\"},
    {\"client_id\": \"${CID_EXIT1}\", \"role\": \"exit\", \"hop_index\": 1, \"listen_port\": 0, \"priority\": 10},
    {\"client_id\": \"${CID_EXIT2}\", \"role\": \"exit\", \"hop_index\": 1, \"listen_port\": 0, \"priority\": 20}
  ]
}" > /dev/null
sleep 0.8

kill -9 "$EXIT1_PID" 2>/dev/null || true
sleep 0.3
if tcp_echo_check "$F1_PORT" "failover-to-exit2"; then
  ok "T7: 主出口宕机自动故障转移到备出口 exit2 通过"
else
  bad "T7: 主备出口故障转移失败"
fi

# ---------- T8: 多跳链路 A(entry) -> B(mid) -> C(exit2) ----------
T2_RESP=$(api_call POST /api/direct-tunnels "{
  \"name\": \"dt-multihop\",
  \"enabled\": true,
  \"protocol\": \"tls\",
  \"allow_private_targets\": true,
  \"nodes\": [
    {\"client_id\": \"${CID_ENTRY}\", \"role\": \"entry\", \"hop_index\": 0, \"strategy\": \"fifo\"},
    {\"client_id\": \"${CID_MID}\",   \"role\": \"middle\", \"hop_index\": 1, \"listen_port\": 0, \"strategy\": \"fifo\"},
    {\"client_id\": \"${CID_EXIT2}\", \"role\": \"exit\", \"hop_index\": 2, \"listen_port\": 0}
  ]
}")
T2_ID=$(python3 -c 'import json,sys; d=json.loads(sys.argv[1]); assert d["code"]==0, d; print(d["data"]["id"])' "$T2_RESP")
F3_RESP=$(api_call POST /api/direct-forwards "{
  \"tunnel_id\": ${T2_ID},
  \"name\": \"fwd-multihop\",
  \"enabled\": true,
  \"protocol\": \"tcp\",
  \"listen_port\": 0,
  \"remote_addrs\": [\"127.0.0.1:${ECHO_TCP_PORT}\"]
}")
F3_PORT=$(python3 -c 'import json,sys; d=json.loads(sys.argv[1]); assert d["code"]==0, d; print(d["data"]["listen_port"])' "$F3_RESP")
sleep 1.0

if tcp_echo_check "$F3_PORT" "three-hop-entry-mid-exit2"; then
  ok "T8: 多跳链路 entry -> mid -> exit2 端到端转发通过 (port:${F3_PORT})"
else
  bad "T8: 多跳链路转发失败"
fi

# ---------- T9: 出口异端口外部映射（connect_ip=IP:ext_port）+ 多载体池实证（防假绿） ----------
EXT_MAP_PORT=39288
EXIT_LOCAL_PORT=31029
MAP_STATS_FILE="${WORK}/t9-map-stats.json"
for p in "$EXT_MAP_PORT" "$EXIT_LOCAL_PORT"; do
  if ! python3 -c "import socket,sys; s=socket.socket(); s.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1); s.bind(('127.0.0.1',int(sys.argv[1]))); s.close()" "$p" 2>/dev/null; then
    bad "T9: 端口 ${p} 已被占用，无法启动外部端口映射代理"
    exit 1
  fi
done

python3 - "$EXT_MAP_PORT" "$EXIT_LOCAL_PORT" "$MAP_STATS_FILE" <<'PYEOF' &
import json, os, socket, sys, threading
ext_port, dst_port, stats_path = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]
lock = threading.Lock()
state = {"accepted_conns": 0, "bytes_relayed": 0}
def flush_stats():
    tmp = stats_path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(state, f)
    os.replace(tmp, stats_path)
flush_stats()

def pump(src, dst):
    try:
        while True:
            data = src.recv(32768)
            if not data:
                break
            dst.sendall(data)
            with lock:
                state["bytes_relayed"] += len(data)
                flush_stats()
    except Exception:
        pass
    finally:
        try: dst.shutdown(socket.SHUT_WR)
        except Exception: pass

def handle(c):
    try:
        u = socket.create_connection(("127.0.0.1", dst_port), timeout=5)
    except Exception:
        c.close()
        return
    with lock:
        state["accepted_conns"] += 1
        flush_stats()
    t1 = threading.Thread(target=pump, args=(c, u), daemon=True)
    t2 = threading.Thread(target=pump, args=(u, c), daemon=True)
    t1.start(); t2.start()
    t1.join(); t2.join()
    c.close(); u.close()

srv = socket.socket()
srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
srv.bind(("127.0.0.1", ext_port))
srv.listen(64)
while True:
    c, _ = srv.accept()
    threading.Thread(target=handle, args=(c,), daemon=True).start()
PYEOF
PIDS+=($!)
sleep 0.3

T9_RESP=$(api_call POST /api/direct-tunnels "{
  \"name\": \"dt-ext-mapped\",
  \"enabled\": true,
  \"protocol\": \"tls\",
  \"allow_private_targets\": true,
  \"nodes\": [
    {\"client_id\": \"${CID_ENTRY}\", \"role\": \"entry\", \"hop_index\": 0, \"strategy\": \"fifo\"},
    {\"client_id\": \"${CID_EXIT2}\", \"role\": \"exit\",  \"hop_index\": 1, \"listen_port\": ${EXIT_LOCAL_PORT}, \"connect_ip\": \"127.0.0.1:${EXT_MAP_PORT}\"}
  ]
}")
T9_ID=$(python3 -c 'import json,sys; d=json.loads(sys.argv[1]); assert d["code"]==0, d; print(d["data"]["id"])' "$T9_RESP")
F9_RESP=$(api_call POST /api/direct-forwards "{
  \"tunnel_id\": ${T9_ID},
  \"name\": \"fwd-ext-mapped\",
  \"enabled\": true,
  \"protocol\": \"tcp\",
  \"listen_port\": 0,
  \"remote_addrs\": [\"127.0.0.1:${ECHO_TCP_PORT}\"]
}")
F9_PORT=$(python3 -c 'import json,sys; d=json.loads(sys.argv[1]); assert d["code"]==0, d; print(d["data"]["listen_port"])' "$F9_RESP")
sleep 0.8

# 先并发跑通 8 路 TCP echo（先校验代理计数 >= 2 与 bytes_relayed > 0，再执行 diagnose 防止探针连接污染计数）
if python3 - "$F9_PORT" "$MAP_STATS_FILE" <<'PYEOF'
import concurrent.futures, json, socket, sys, time
port, stats_path = int(sys.argv[1]), sys.argv[2]
def one(i):
    msg = f"mapped-carrier-check-{i:02d}".encode()
    s = socket.create_connection(("127.0.0.1", port), timeout=5)
    s.settimeout(5)
    s.sendall(msg)
    got = b""
    while len(got) < len(msg):
        chunk = s.recv(1024)
        if not chunk:
            break
        got += chunk
    s.close()
    assert got == msg, f"stream {i} mismatch: {got!r} != {msg!r}"

# 触发首条载体与后台多载体预热后再并发 8 路校验
one(0)
time.sleep(0.4)
with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
    futs = [ex.submit(one, i) for i in range(1, 9)]
    for f in futs:
        f.result()

# 等待计数落盘
time.sleep(0.2)
with open(stats_path) as f:
    st = json.load(f)
assert st["bytes_relayed"] > 0, f"bytes_relayed must be > 0, got {st}"
assert st["accepted_conns"] >= 2, f"pool_carriers=2 must open >= 2 carriers via ext_port, got {st}"
PYEOF
then
  T9_DIAG=$(api_call POST "/api/direct-tunnels/${T9_ID}/diagnose" '{}')
  if python3 - "$T9_DIAG" "127.0.0.1:${EXT_MAP_PORT}" <<'PYEOF'
import json, sys
d = json.loads(sys.argv[1])
want_addr = sys.argv[2]
assert d["code"] == 0, d
hops = []
for n in d["data"].get("nodes", []):
    hops.extend(n.get("results", []))
assert any(h.get("addr") == want_addr and h.get("ok") is True for h in hops), f"expected ok hop {want_addr}, got {d}"
PYEOF
  then
    ok "T9: 异端口映射(127.0.0.1:${EXT_MAP_PORT} -> :${EXIT_LOCAL_PORT}) + 双载体并发转发与诊断精确校验通过"
  else
    bad "T9: 异端口映射诊断 addr 未精确命中 127.0.0.1:${EXT_MAP_PORT}: ${T9_DIAG}"
  fi
else
  bad "T9: 异端口映射代理流量或多载体建连校验失败 (stats: $(cat "$MAP_STATS_FILE" 2>/dev/null || echo missing))"
fi

# ---------- T10: 多入口服务器（双入口交集自动分配端口 + 双入口并发转发 + 诊断 + 热摘除零中断防假绿） ----------
ENTRY2_BIND_IP=""
if python3 -c "import socket; s=socket.socket(socket.AF_INET6, socket.SOCK_STREAM); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1); s.bind(('::1', 0)); s.close()" 2>/dev/null; then
  ENTRY2_BIND_IP="::1"
elif python3 -c "import socket; s=socket.socket(socket.AF_INET, socket.SOCK_STREAM); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1); s.bind(('127.0.0.2', 0)); s.close()" 2>/dev/null; then
  ENTRY2_BIND_IP="127.0.0.2"
else
  bad "T10: 本机既不支持绑定 ::1 也不支持绑定 127.0.0.2，无法隔离双入口同端口监听"
fi

if [ -n "$ENTRY2_BIND_IP" ]; then
  create_and_start_client entry2 "{\"name\":\"entry2\",\"listen_ip\":\"${ENTRY2_BIND_IP}\",\"port_range\":\"29010-29030\",\"port_alloc_mode\":\"sequential\"}" CID_ENTRY2
  # 注意：T7 杀掉了 exit1，当前应在线 4 个旧存活客户端中的 3 个(entry/mid/exit2) + 新 entry2 = 4，显式按 client_id 轮询等待 CID_ENTRY2 上线
  ENTRY2_UP=0
  for _ in $(seq 1 40); do
    CLI_LIST=$(api_call GET /api/clients)
    if python3 -c 'import json,sys
cid = sys.argv[2]
rows = json.loads(sys.argv[1])["data"]
ok = any(r["id"] == cid and r["online"] and r.get("supports_direct_tunnel") for r in rows)
sys.exit(0 if ok else 1)' "$CLI_LIST" "$CID_ENTRY2"; then
      ENTRY2_UP=1
      break
    fi
    sleep 0.25
  done
  if [ "$ENTRY2_UP" != "1" ]; then
    bad "T10: 第 5 客户端 entry2 未上线"
  else
    T10_RESP=$(api_call POST /api/direct-tunnels "{
      \"name\": \"dt-multi-entry\",
      \"enabled\": true,
      \"protocol\": \"tls\",
      \"allow_private_targets\": true,
      \"nodes\": [
        {\"client_id\": \"${CID_ENTRY}\",  \"role\": \"entry\", \"hop_index\": 0, \"strategy\": \"fifo\"},
        {\"client_id\": \"${CID_ENTRY2}\", \"role\": \"entry\", \"hop_index\": 0, \"strategy\": \"fifo\"},
        {\"client_id\": \"${CID_EXIT2}\",  \"role\": \"exit\",  \"hop_index\": 1, \"listen_port\": 0}
      ]
    }")
    T10_ID=$(python3 -c 'import json,sys; d=json.loads(sys.argv[1]); assert d["code"]==0, d; entries=[n for n in d["data"]["nodes"] if n["role"]=="entry"]; assert len(entries)==2, entries; print(d["data"]["id"])' "$T10_RESP") || T10_ID=""
    if [ -z "$T10_ID" ]; then
      bad "T10: 创建双入口隧道失败: $T10_RESP"
    else
      F10_RESP=$(api_call POST /api/direct-forwards "{
        \"tunnel_id\": ${T10_ID},
        \"name\": \"fwd-multi-entry\",
        \"enabled\": true,
        \"protocol\": \"tcp\",
        \"listen_ip\": \"\",
        \"listen_port\": 0,
        \"remote_addrs\": [\"127.0.0.1:${ECHO_TCP_PORT}\"]
      }")
      F10_ID=$(python3 -c 'import json,sys; d=json.loads(sys.argv[1]); assert d["code"]==0, d; p=d["data"]["listen_port"]; assert 29010<=p<=29020 and d["data"]["port_auto"], d; print(d["data"]["id"])' "$F10_RESP") || F10_ID=""
      if [ -z "$F10_ID" ]; then
        bad "T10: 双入口自动分配交集端口失败: $F10_RESP"
      else
        F10_PORT=$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["data"]["listen_port"])' "$F10_RESP")
        sleep 0.9

        # 双入口真正并发发起 TCP echo 校验
        if python3 - "$F10_PORT" "$ENTRY2_BIND_IP" <<'PYEOF'
import concurrent.futures, socket, sys
port, host_b = int(sys.argv[1]), sys.argv[2]
def check(host, payload):
    s = socket.create_connection((host, port), timeout=5)
    s.settimeout(5)
    s.sendall(payload)
    buf = b""
    while len(buf) < len(payload):
        chunk = s.recv(len(payload) - len(buf))
        if not chunk:
            break
        buf += chunk
    s.close()
    assert buf == payload, f"{host}:{port} got {buf!r} != {payload!r}"

with concurrent.futures.ThreadPoolExecutor(max_workers=2) as ex:
    f1 = ex.submit(check, "127.0.0.1", b"multi-entry-concurrent-A")
    f2 = ex.submit(check, host_b, b"multi-entry-concurrent-B")
    f1.result()
    f2.result()
PYEOF
        then
          F10_VIEW=$(api_call GET "/api/direct-forwards/${F10_ID}")
          T10_DIAG=$(api_call POST "/api/direct-forwards/${F10_ID}/diagnose" '{}')
          if python3 - "$F10_VIEW" "$T10_DIAG" "$CID_ENTRY" "$CID_ENTRY2" <<'PYEOF'
import json, sys
fv = json.loads(sys.argv[1])["data"]
dg = json.loads(sys.argv[2])["data"]
cid1, cid2 = sys.argv[3], sys.argv[4]
es = fv.get("entry_statuses", [])
assert len(es) == 2, f"expected 2 entry_statuses, got {es}"
assert {e["client_id"] for e in es} == {cid1, cid2}, es
assert all(e["status"] == "running" for e in es), es
en_diag = [n for n in dg.get("nodes", []) if n.get("role") == "entry"]
assert len(en_diag) == 2 and all(n.get("status") == "ok" for n in en_diag), dg
PYEOF
          then
            # 热摘除入口 B：先在入口 A 建立持久连接，再 PUT 更新隧道只保留入口 A，断言入口 A 存量+新建不断流且入口 B 端口拒连
            if python3 - "$F10_PORT" "$ENTRY2_BIND_IP" "$API" "$TOKEN" "$T10_ID" "$F10_ID" "$CID_ENTRY" "$CID_EXIT2" <<'PYEOF'
import json, socket, sys, time, urllib.request
port, host_b, api, tok, tid, fid, cid_a, cid_ex = int(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4], sys.argv[5], sys.argv[6], sys.argv[7], sys.argv[8]
def recv_exact(sock, n):
    buf = b""
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            break
        buf += chunk
    return buf

s_keep = socket.create_connection(("127.0.0.1", port), timeout=5)
s_keep.settimeout(5)
s_keep.sendall(b"keep-before-rm")
assert recv_exact(s_keep, 14) == b"keep-before-rm"

payload = json.dumps({
    "name": "dt-multi-entry",
    "enabled": True,
    "protocol": "tls",
    "allow_private_targets": True,
    "nodes": [
        {"client_id": cid_a, "role": "entry", "hop_index": 0, "strategy": "fifo"},
        {"client_id": cid_ex, "role": "exit", "hop_index": 1, "listen_port": 0},
    ],
}).encode()
req = urllib.request.Request(
    f"{api}/api/direct-tunnels/{tid}",
    data=payload,
    method="PUT",
    headers={"Authorization": f"Bearer {tok}", "Content-Type": "application/json"},
)
with urllib.request.urlopen(req, timeout=10) as resp:
    d = json.loads(resp.read())
    assert d["code"] == 0, d

time.sleep(0.8)
# 1. 入口 A 存量连接不中断
s_keep.sendall(b"keep-after-rm!")
assert recv_exact(s_keep, 14) == b"keep-after-rm!"
s_keep.close()

# 2. 入口 A 全新连接通
s_new = socket.create_connection(("127.0.0.1", port), timeout=5)
s_new.settimeout(5)
s_new.sendall(b"fresh-after-rm")
assert recv_exact(s_new, 14) == b"fresh-after-rm"
s_new.close()

# 3. 入口 B 端口必然连接被拒（防假绿：确认 ServiceRemove 真正关停监听）
refused = False
try:
    sb = socket.create_connection((host_b, port), timeout=2)
    sb.close()
except ConnectionRefusedError:
    refused = True
assert refused, f"entry2 ({host_b}:{port}) should refuse connections with ConnectionRefusedError after removal"

# 4. entry_statuses 收敛为 1 条且仅余入口 A
req_get = urllib.request.Request(
    f"{api}/api/direct-forwards/{fid}",
    headers={"Authorization": f"Bearer {tok}"},
)
with urllib.request.urlopen(req_get, timeout=10) as resp:
    fv2 = json.loads(resp.read())["data"]
    es2 = fv2.get("entry_statuses", [])
    assert len(es2) == 1 and es2[0]["client_id"] == cid_a and es2[0]["status"] == "running", fv2
PYEOF
            then
              ok "T10: 多入口交集自动分配(port:${F10_PORT}) + 双入口并发转发(127.0.0.1 & ${ENTRY2_BIND_IP}) + 诊断 + 热摘除零中断与拒连防假绿通过"
            else
              bad "T10: 热摘除入口 B 后零中断/拒连/entry_statuses 收敛断言失败"
            fi
          else
            bad "T10: entry_statuses 或双入口诊断校验失败: view=${F10_VIEW} diag=${T10_DIAG}"
          fi
        else
          bad "T10: 双入口并发 TCP echo 失败 (127.0.0.1:${F10_PORT} / ${ENTRY2_BIND_IP}:${F10_PORT})"
        fi
      fi
    fi
  fi
fi

echo "========================================"
echo "Direct Tunnel E2E Summary: PASS=${PASS} FAIL=${FAIL}"
echo "========================================"
[ "$FAIL" = "0" ]
