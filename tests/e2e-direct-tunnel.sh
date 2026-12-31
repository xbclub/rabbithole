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
#   T10: 多入口服务器 (交集自动分配端口 + 双入口并发转发 + 诊断 + 热摘除零中断)
#   T11: 公网入口共享中继口 ◀── 无公网 NAT 出口反向穿透 + 主备容灾 + 密钥轮换 + 诊断
#   T12: 双 NAT 借公网中转单共享口混合多跳 + 同共享口多隧道隔离与删一不停另一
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
# ---------- T11 & T12 跨平台 OS 级监听口核验助手 ----------
pid_tcp_listen_ports() {
  local pid="$1"
  python3 - "$pid" <<'PYEOF'
import os, re, shutil, subprocess, sys
pid = sys.argv[1]
try:
    os.kill(int(pid), 0)
except OSError as e:
    sys.stderr.write(f"pid {pid} not alive: {e}\n")
    sys.exit(2)
ports = set()
if shutil.which("lsof"):
    res = subprocess.run(
        ["lsof", "-nP", "-a", "-p", pid, "-iTCP", "-sTCP:LISTEN"],
        capture_output=True, text=True, check=False
    )
    # lsof 在该进程 0 个匹配套接字时返回码 1 且 stderr 为空，属正常情况；其余非 0 视为执行失败
    if res.returncode not in (0, 1) or (res.returncode == 1 and res.stderr.strip()):
        sys.stderr.write(f"lsof failed (rc={res.returncode}): {res.stderr}\n")
        sys.exit(2)
    for line in res.stdout.splitlines()[1:]:
        m = re.search(r":(\d+)\s*\(LISTEN\)", line)
        if m:
            ports.add(int(m.group(1)))
elif shutil.which("ss"):
    res = subprocess.run(["ss", "-H", "-ltnp"], capture_output=True, text=True, check=False)
    if res.returncode != 0:
        sys.stderr.write(f"ss failed (rc={res.returncode}): {res.stderr}\n")
        sys.exit(2)
    pat = re.compile(rf"\bpid={re.escape(pid)}(?:,|\))")
    for line in res.stdout.splitlines():
        if pat.search(line):
            cols = line.split()
            if len(cols) >= 4:
                m = re.search(r":(\d+)$", cols[3])
                if m:
                    ports.add(int(m.group(1)))
else:
    sys.stderr.write("neither lsof nor ss found in PATH\n")
    sys.exit(2)
print(" ".join(str(p) for p in sorted(ports)))
PYEOF
}

wait_tunnel_running() {
  local tid="$1"
  for _ in $(seq 1 40); do
    local resp
    resp=$(api_call GET "/api/direct-tunnels/${tid}") || { sleep 0.25; continue; }
    if python3 -c 'import json,sys; d=json.loads(sys.argv[1]); sys.exit(0 if d.get("code")==0 and d["data"].get("runtime_status")=="running" else 1)' "$resp"; then
      return 0
    fi
    sleep 0.25
  done
  return 1
}

wait_client_v2_online() {
  local cid="$1" want_relay="${2:-0}"
  for _ in $(seq 1 40); do
    local cli_list
    cli_list=$(api_call GET /api/clients) || { sleep 0.25; continue; }
    if python3 -c 'import json,sys
cid, want_relay = sys.argv[2], sys.argv[3] == "1"
rows = json.loads(sys.argv[1])["data"]
for r in rows:
    if r["id"] == cid and r["online"] and r.get("supports_reverse_shared_relay"):
        if not want_relay or r.get("relay_status") == "running":
            sys.exit(0)
sys.exit(1)' "$cli_list" "$cid" "$want_relay"; then
      return 0
    fi
    sleep 0.25
  done
  return 1
}

# ---------- T11: 公网入口共享中继口 ◀── 无公网 NAT 出口反向穿透 + 主备容灾 + 密钥轮换 + 诊断 ----------
create_and_start_client rev_entry '{"name":"rev_entry","public_ipv4":"127.0.0.1","listen_ip":"127.0.0.1","port_range":"32100-32120","port_alloc_mode":"sequential","relay_enabled":true,"relay_port":32100,"relay_protocol":"tls"}' CID_REV_ENTRY REV_ENTRY_PID
create_and_start_client nat_exit1 '{"name":"nat_exit1","allow_private_egress":true}' CID_NAT_EXIT1 NAT_EXIT1_PID
create_and_start_client nat_exit2 '{"name":"nat_exit2","allow_private_egress":true}' CID_NAT_EXIT2 NAT_EXIT2_PID

if ! wait_client_v2_online "$CID_REV_ENTRY" 1 || ! wait_client_v2_online "$CID_NAT_EXIT1" 0 || ! wait_client_v2_online "$CID_NAT_EXIT2" 0; then
  bad "T11: 反向穿透测试客户端未就绪或共享中继口未进入 running"
else
  T11_RESP=$(api_call POST /api/direct-tunnels "{
    \"name\": \"dt-rev-shared\",
    \"enabled\": true,
    \"protocol\": \"tls\",
    \"allow_private_targets\": true,
    \"nodes\": [
      {\"client_id\": \"${CID_REV_ENTRY}\", \"role\": \"entry\", \"hop_index\": 0, \"strategy\": \"fifo\"},
      {\"client_id\": \"${CID_NAT_EXIT1}\", \"role\": \"exit\",  \"hop_index\": 1, \"connect_mode\": \"auto\", \"priority\": 10},
      {\"client_id\": \"${CID_NAT_EXIT2}\", \"role\": \"exit\",  \"hop_index\": 1, \"connect_mode\": \"auto\", \"priority\": 20}
    ]
  }")
  T11_ID=$(python3 -c 'import json,sys
d = json.loads(sys.argv[1])
assert d["code"] == 0, d
nodes = d["data"]["nodes"]
en = [n for n in nodes if n["role"] == "entry"][0]
exs = [n for n in nodes if n["role"] == "exit"]
assert en["reverse_use_shared_relay"] is True and en["effective_relay_port"] == 32100, en
assert len(exs) == 2 and all(x["resolved_connect_mode"] == "reverse" and x["listen_port"] == 0 for x in exs), exs
print(d["data"]["id"])' "$T11_RESP") || T11_ID=""

  if [ -z "$T11_ID" ]; then
    bad "T11: 创建反向共享中继隧道失败或字段断言不符: $T11_RESP"
  else
    if ! wait_tunnel_running "$T11_ID"; then
      bad "T11: 反向共享中继隧道未收敛至 running"
    else
    # OS 级监听口实证（确认隧道进入 running 后）：NAT 出口 0 个监听口，入口共享口进程恰好 1 个监听口 (32100)
    P_EX1=$(pid_tcp_listen_ports "$NAT_EXIT1_PID") || P_EX1="ERR"
    P_EX2=$(pid_tcp_listen_ports "$NAT_EXIT2_PID") || P_EX2="ERR"
    P_REN=$(pid_tcp_listen_ports "$REV_ENTRY_PID") || P_REN="ERR"
    if [ -n "$P_EX1" ] || [ -n "$P_EX2" ] || [ "$P_REN" != "32100" ]; then
      bad "T11: OS 监听口断言失败 (nat_exit1='${P_EX1}' nat_exit2='${P_EX2}' rev_entry='${P_REN}', want '' '' '32100')"
    else
      F11_RESP=$(api_call POST /api/direct-forwards "{
        \"tunnel_id\": ${T11_ID},
        \"name\": \"fwd-rev-shared\",
        \"enabled\": true,
        \"protocol\": \"tcp+udp\",
        \"listen_port\": 0,
        \"remote_addrs\": [\"127.0.0.1:${ECHO_TCP_PORT}\"]
      }")
      F11_PORT=$(python3 -c 'import json,sys; d=json.loads(sys.argv[1]); assert d["code"]==0, d; print(d["data"]["listen_port"])' "$F11_RESP")
      F11_UDP_RESP=$(api_call POST /api/direct-forwards "{
        \"tunnel_id\": ${T11_ID},
        \"name\": \"fwd-rev-udp\",
        \"enabled\": true,
        \"protocol\": \"udp\",
        \"listen_port\": 0,
        \"remote_addrs\": [\"127.0.0.1:${ECHO_UDP_PORT}\"]
      }")
      F11_UDP_PORT=$(python3 -c 'import json,sys; d=json.loads(sys.argv[1]); assert d["code"]==0, d; print(d["data"]["listen_port"])' "$F11_UDP_RESP")
      sleep 0.9

      WANT_REN_AFTER=$(python3 -c 'import sys; print(" ".join(str(p) for p in sorted({32100, int(sys.argv[1])})))' "$F11_PORT")
      if tcp_echo_check "$F11_PORT" "t11-reverse-tcp-ok" && udp_echo_check "$F11_UDP_PORT" "t11-reverse-udp-ok"; then
        # 数据面实通后再次复核 OS 监听表，防止建链延迟掩盖多余监听口
        P_EX1_AFTER=$(pid_tcp_listen_ports "$NAT_EXIT1_PID") || P_EX1_AFTER="ERR"
        P_EX2_AFTER=$(pid_tcp_listen_ports "$NAT_EXIT2_PID") || P_EX2_AFTER="ERR"
        P_REN_AFTER=$(pid_tcp_listen_ports "$REV_ENTRY_PID") || P_REN_AFTER="ERR"
        if [ -n "$P_EX1_AFTER" ] || [ -n "$P_EX2_AFTER" ] || [ "$P_REN_AFTER" != "$WANT_REN_AFTER" ]; then
          bad "T11: 数据面实通后 OS 监听口复核失败 (ex1='${P_EX1_AFTER}' ex2='${P_EX2_AFTER}' ren='${P_REN_AFTER}', want '' '' '${WANT_REN_AFTER}')"
        else
        T11_DIAG=$(api_call POST "/api/direct-tunnels/${T11_ID}/diagnose" '{}')
        if python3 - "$T11_DIAG" "$CID_NAT_EXIT1" "$CID_NAT_EXIT2" <<'PYEOF'
import json, sys
d = json.loads(sys.argv[1])
ex1, ex2 = sys.argv[2], sys.argv[3]
assert d["code"] == 0, d
hops = []
for n in d["data"].get("nodes", []):
    if n.get("role") == "entry":
        hops.extend(n.get("results", []))
by_addr = {h["addr"]: h for h in hops}
for cid in (ex1, ex2):
    k = f"reverse:{cid}"
    assert k in by_addr and by_addr[k]["ok"] is True and by_addr[k].get("rtt_ms") is not None, f"missing ok reverse probe {k}: {hops}"
PYEOF
        then
          # 双密钥零中断轮换：长连接保活 + 校验 auth_version 递增 + 重启 nat_exit1 后用 diagnose 强断言其以新密钥真正连回 + 杀主出口用 diagnose 强断言切备出口
          if python3 - "$F11_PORT" "$API" "$TOKEN" "$T11_ID" "$CID_NAT_EXIT1" "$CID_NAT_EXIT2" "$NAT_EXIT1_PID" "$CLIENT" "$WORK/client-nat_exit1.toml" "$WORK/client-nat_exit1.log" <<'PYEOF'
import json, os, signal, socket, subprocess, sys, time, urllib.request
port, api, tok, tid, cid_ex1, cid_ex2, old_pid, cli_bin, cfg_path, log_path = (
    int(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4], sys.argv[5],
    sys.argv[6], int(sys.argv[7]), sys.argv[8], sys.argv[9], sys.argv[10]
)
def api_req(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    headers = {"Authorization": f"Bearer {tok}"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(f"{api}{path}", data=data, method=method, headers=headers)
    with urllib.request.urlopen(req, timeout=10) as r:
        return json.loads(r.read())

def diag_entry_map():
    d = api_req("POST", f"/api/direct-tunnels/{tid}/diagnose", {})
    assert d["code"] == 0, d
    hops = []
    for n in d["data"].get("nodes", []):
        if n.get("role") == "entry":
            hops.extend(n.get("results", []))
    return {h["addr"]: h for h in hops}

def recv_exact(s, n):
    buf = b""
    while len(buf) < n:
        c = s.recv(n - len(buf))
        if not c:
            break
        buf += c
    return buf

before = api_req("GET", f"/api/direct-tunnels/{tid}")["data"]
ver_before = {n["client_id"]: n["auth_version"] for n in before["nodes"] if n["role"] == "exit"}

s_keep = socket.create_connection(("127.0.0.1", port), timeout=5)
s_keep.settimeout(5)
s_keep.sendall(b"rev-rot-before")
assert recv_exact(s_keep, 14) == b"rev-rot-before"

rot = api_req("POST", f"/api/direct-tunnels/{tid}/rotate-secrets", {})
assert rot["code"] == 0, rot
time.sleep(0.8)

after = api_req("GET", f"/api/direct-tunnels/{tid}")["data"]
ver_after = {n["client_id"]: n["auth_version"] for n in after["nodes"] if n["role"] == "exit"}
for cid, vb in ver_before.items():
    assert ver_after[cid] > vb, f"auth_version did not increment for {cid}: {vb} -> {ver_after[cid]}"

# 1. 存量长连接在轮换后零中断
s_keep.sendall(b"rev-rot-after!")
assert recv_exact(s_keep, 14) == b"rev-rot-after!"
s_keep.close()

# 2. 重启 nat_exit1 强制以新密钥重新反向建连，用 diagnose 强断言 reverse:<nat_exit1> 真实就绪（防备出口 nat_exit2 掩盖假绿）
try:
    os.kill(old_pid, signal.SIGKILL)
except ProcessLookupError:
    pass
time.sleep(0.3)
with open(log_path, "ab") as lf:
    proc = subprocess.Popen([cli_bin, "--config", cfg_path], stdout=lf, stderr=lf)
try:
    ex1_ready = False
    for _ in range(5):
        time.sleep(1.0)
        m = diag_entry_map()
        h1 = m.get(f"reverse:{cid_ex1}")
        if h1 and h1.get("ok") is True and h1.get("rtt_ms") is not None:
            ex1_ready = True
            break
    assert ex1_ready, "restarted nat_exit1 did not reconnect with rotated secret"

    s_new = socket.create_connection(("127.0.0.1", port), timeout=5)
    s_new.settimeout(5)
    s_new.sendall(b"rev-new-secret")
    assert recv_exact(s_new, 14) == b"rev-new-secret"
    s_new.close()

    # 3. 杀掉新 nat_exit1，确认 diagnose 中 nat_exit1 已失联且 nat_exit2 在线，再断言自动切备转发实通
    proc.kill()
    proc.wait(timeout=5)
    ex1_down = False
    for _ in range(3):
        time.sleep(0.8)
        m = diag_entry_map()
        h1 = m.get(f"reverse:{cid_ex1}")
        h2 = m.get(f"reverse:{cid_ex2}")
        if h1 and h1.get("ok") is False and h2 and h2.get("ok") is True:
            ex1_down = True
            break
    assert ex1_down, "expected nat_exit1 down and nat_exit2 ok in diagnose after kill"

    s_failover = socket.create_connection(("127.0.0.1", port), timeout=5)
    s_failover.settimeout(5)
    s_failover.sendall(b"rev-failover!!")
    assert recv_exact(s_failover, 14) == b"rev-failover!!"
    s_failover.close()
finally:
    if proc.poll() is None:
        proc.kill()
PYEOF
          then
            ok "T11: 公网入口共享口 ◀── NAT 出口反向穿透(TCP/UDP) + OS 监听口实证 + 1-RTT 诊断 + 双密钥零中断轮换 + 主备容灾全部通过"
          else
            bad "T11: 反向密钥轮换或主备容灾失败"
          fi
        else
          bad "T11: 反向隧道诊断未命中 reverse:<exit_client_id> 实时 1-RTT: ${T11_DIAG}"
        fi
        fi
      else
        bad "T11: 反向共享中继 TCP/UDP 转发失败 (tcp:${F11_PORT} udp:${F11_UDP_PORT})"
      fi
    fi
    fi
  fi
fi

# ---------- T12: 双 NAT 借公网中转单共享口混合多跳 + 同共享口多隧道隔离与删一不停另一 ----------
create_and_start_client nat_entry  '{"name":"nat_entry","listen_ip":"127.0.0.1","port_range":"32300-32320","port_alloc_mode":"sequential"}' CID_NAT_ENTRY NAT_ENTRY_PID
create_and_start_client shared_mid '{"name":"shared_mid","public_ipv4":"127.0.0.1","listen_ip":"127.0.0.1","port_range":"32200-32220","port_alloc_mode":"sequential","relay_enabled":true,"relay_port":32200,"relay_protocol":"tls"}' CID_SHARED_MID SHARED_MID_PID
create_and_start_client nat_exit3  '{"name":"nat_exit3","allow_private_egress":true}' CID_NAT_EXIT3 NAT_EXIT3_PID

if ! wait_client_v2_online "$CID_NAT_ENTRY" 0 || ! wait_client_v2_online "$CID_SHARED_MID" 1 || ! wait_client_v2_online "$CID_NAT_EXIT3" 0; then
  bad "T12: 双 NAT 多跳客户端未就绪或 shared_mid 共享口未进入 running"
else
  T12A_RESP=$(api_call POST /api/direct-tunnels "{
    \"name\": \"dt-dual-nat-a\",
    \"enabled\": true,
    \"protocol\": \"tls\",
    \"allow_private_targets\": true,
    \"nodes\": [
      {\"client_id\": \"${CID_NAT_ENTRY}\",  \"role\": \"entry\",  \"hop_index\": 0, \"strategy\": \"fifo\"},
      {\"client_id\": \"${CID_SHARED_MID}\", \"role\": \"middle\", \"hop_index\": 1, \"connect_mode\": \"auto\", \"strategy\": \"fifo\"},
      {\"client_id\": \"${CID_NAT_EXIT3}\",  \"role\": \"exit\",   \"hop_index\": 2, \"connect_mode\": \"auto\"}
    ]
  }")
  T12A_ID=$(python3 -c 'import json,sys
d = json.loads(sys.argv[1])
assert d["code"] == 0, d
nodes = d["data"]["nodes"]
mid = [n for n in nodes if n["role"] == "middle"][0]
ex = [n for n in nodes if n["role"] == "exit"][0]
assert mid["resolved_connect_mode"] == "forward" and mid["use_shared_relay"] is True and mid["reverse_use_shared_relay"] is True and mid["listen_port"] == 0, mid
assert ex["resolved_connect_mode"] == "reverse" and ex["listen_port"] == 0, ex
print(d["data"]["id"])' "$T12A_RESP") || T12A_ID=""

  if [ -z "$T12A_ID" ]; then
    bad "T12: 创建双 NAT 单共享口多跳隧道失败: $T12A_RESP"
  else
    if ! wait_tunnel_running "$T12A_ID"; then
      bad "T12: 双 NAT 单共享口多跳隧道未收敛至 running"
    else
    P_MID=$(pid_tcp_listen_ports "$SHARED_MID_PID") || P_MID="ERR"
    P_EX3=$(pid_tcp_listen_ports "$NAT_EXIT3_PID") || P_EX3="ERR"
    if [ "$P_MID" != "32200" ] || [ -n "$P_EX3" ]; then
      bad "T12: OS 监听口断言失败 (shared_mid='${P_MID}' nat_exit3='${P_EX3}', want '32200' '')"
    else
      F12A_RESP=$(api_call POST /api/direct-forwards "{
        \"tunnel_id\": ${T12A_ID},
        \"name\": \"fwd-dual-a-tcp\",
        \"enabled\": true,
        \"protocol\": \"tcp\",
        \"listen_port\": 0,
        \"remote_addrs\": [\"127.0.0.1:${ECHO_TCP_PORT}\"]
      }")
      F12A_PORT=$(python3 -c 'import json,sys; d=json.loads(sys.argv[1]); assert d["code"]==0, d; print(d["data"]["listen_port"])' "$F12A_RESP")
      F12A_UDP_RESP=$(api_call POST /api/direct-forwards "{
        \"tunnel_id\": ${T12A_ID},
        \"name\": \"fwd-dual-a-udp\",
        \"enabled\": true,
        \"protocol\": \"udp\",
        \"listen_port\": 0,
        \"remote_addrs\": [\"127.0.0.1:${ECHO_UDP_PORT}\"]
      }")
      F12A_UDP_PORT=$(python3 -c 'import json,sys; d=json.loads(sys.argv[1]); assert d["code"]==0, d; print(d["data"]["listen_port"])' "$F12A_UDP_RESP")
      sleep 0.9

      # 同 shared_mid(:32200) 再挂载第 2 条反向隧道 T12B，强断言复用 :32200 共享口不退化为独享口
      T12B_RESP=$(api_call POST /api/direct-tunnels "{
        \"name\": \"dt-dual-nat-b\",
        \"enabled\": true,
        \"protocol\": \"tls\",
        \"allow_private_targets\": true,
        \"nodes\": [
          {\"client_id\": \"${CID_SHARED_MID}\", \"role\": \"entry\", \"hop_index\": 0, \"strategy\": \"fifo\"},
          {\"client_id\": \"${CID_NAT_EXIT2}\",  \"role\": \"exit\",  \"hop_index\": 1, \"connect_mode\": \"auto\"}
        ]
      }")
      T12B_ID=$(python3 -c 'import json,sys
d = json.loads(sys.argv[1])
assert d["code"] == 0, d
nodes = d["data"]["nodes"]
en = [n for n in nodes if n["role"] == "entry"][0]
ex = [n for n in nodes if n["role"] == "exit"][0]
assert en["reverse_use_shared_relay"] is True and en["effective_relay_port"] == 32200 and en["listen_port"] == 0, en
assert ex["resolved_connect_mode"] == "reverse" and ex["listen_port"] == 0, ex
print(d["data"]["id"])' "$T12B_RESP")
      F12B_RESP=$(api_call POST /api/direct-forwards "{
        \"tunnel_id\": ${T12B_ID},
        \"name\": \"fwd-dual-b-tcp\",
        \"enabled\": true,
        \"protocol\": \"tcp\",
        \"listen_port\": 0,
        \"remote_addrs\": [\"127.0.0.1:${ECHO_TCP_PORT}\"]
      }")
      F12B_PORT=$(python3 -c 'import json,sys; d=json.loads(sys.argv[1]); assert d["code"]==0, d; print(d["data"]["listen_port"])' "$F12B_RESP")
      sleep 0.9

      P_MID_AFTER=$(pid_tcp_listen_ports "$SHARED_MID_PID") || P_MID_AFTER="ERR"
      P_EX3_AFTER=$(pid_tcp_listen_ports "$NAT_EXIT3_PID") || P_EX3_AFTER="ERR"
      WANT_MID_AFTER=$(python3 -c 'import sys; print(" ".join(str(p) for p in sorted({32200, int(sys.argv[1])})))' "$F12B_PORT")

      if tcp_echo_check "$F12A_PORT" "t12-dual-nat-a-tcp" \
        && udp_echo_check "$F12A_UDP_PORT" "t12-dual-nat-a-udp" \
        && tcp_echo_check "$F12B_PORT" "t12-dual-nat-b-tcp" \
        && [ "$P_MID_AFTER" = "$WANT_MID_AFTER" ] && [ -z "$P_EX3_AFTER" ]; then
        T12_DIAG=$(api_call POST "/api/direct-tunnels/${T12A_ID}/diagnose" '{}')
        if python3 - "$T12_DIAG" "$CID_NAT_EXIT3" <<'PYEOF'
import json, sys
d = json.loads(sys.argv[1])
ex3 = sys.argv[2]
assert d["code"] == 0, d
by_role = {n["role"]: n.get("results", []) for n in d["data"].get("nodes", [])}
assert any(h["addr"] == "127.0.0.1:32200" and h["ok"] is True for h in by_role.get("entry", [])), by_role
assert any(h["addr"] == f"reverse:{ex3}" and h["ok"] is True for h in by_role.get("middle", [])), by_role
PYEOF
        then
          # 删除第 2 条隧道：第 1 条隧道存量长流不断流 + 新流仍通 + 第 2 条转发口必报 ConnectionRefusedError
          if python3 - "$F12A_PORT" "$F12B_PORT" "$API" "$TOKEN" "$T12B_ID" <<'PYEOF'
import json, socket, sys, time, urllib.request
port_a, port_b, api, tok, tid_b = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3], sys.argv[4], sys.argv[5]
def recv_exact(s, n):
    buf = b""
    while len(buf) < n:
        c = s.recv(n - len(buf))
        if not c:
            break
        buf += c
    return buf

sa = socket.create_connection(("127.0.0.1", port_a), timeout=5)
sa.settimeout(5)
sa.sendall(b"dual-a-before!")
assert recv_exact(sa, 14) == b"dual-a-before!"

req = urllib.request.Request(
    f"{api}/api/direct-tunnels/{tid_b}",
    method="DELETE",
    headers={"Authorization": f"Bearer {tok}"},
)
with urllib.request.urlopen(req, timeout=10) as r:
    d = json.loads(r.read())
    assert d["code"] == 0, d
time.sleep(0.8)

# 1. 第 1 条隧道存量长流零中断
sa.sendall(b"dual-a-after!!")
assert recv_exact(sa, 14) == b"dual-a-after!!"
sa.close()

# 2. 第 1 条隧道新建连接通
sa2 = socket.create_connection(("127.0.0.1", port_a), timeout=5)
sa2.settimeout(5)
sa2.sendall(b"dual-a-fresh!!")
assert recv_exact(sa2, 14) == b"dual-a-fresh!!"
sa2.close()

# 3. 第 2 条隧道转发口必报 ConnectionRefusedError（防假绿）
refused = False
try:
    sb = socket.create_connection(("127.0.0.1", port_b), timeout=2)
    sb.close()
except ConnectionRefusedError:
    refused = True
assert refused, f"deleted tunnel B forward port {port_b} must raise ConnectionRefusedError"
PYEOF
          then
            ok "T12: 双 NAT 单共享口混合多跳(NAT Entry -> Middle:32200 <- NAT Exit) + 同口多隧道隔离与删一不停另一全部通过"
          else
            bad "T12: 删除第 2 条隧道后零中断或拒连断言失败"
          fi
        else
          bad "T12: 双 NAT 多跳逐跳诊断校验失败: ${T12_DIAG}"
        fi
      else
        bad "T12: 双 NAT 多跳或第 2 条共口隧道转发/OS 监听口校验失败 (a_tcp:${F12A_PORT} a_udp:${F12A_UDP_PORT} b_tcp:${F12B_PORT} mid:${P_MID_AFTER} ex3:${P_EX3_AFTER})"
      fi
    fi
    fi
  fi
fi

echo "========================================"
echo "Direct Tunnel E2E Summary: PASS=${PASS} FAIL=${FAIL}"
echo "========================================"
[ "$FAIL" = "0" ]
