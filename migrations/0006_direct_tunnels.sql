-- Direct Tunnel（客户端直连中转隧道）schema 迁移。
-- 时间戳全库统一采用 Unix 毫秒（db::now_ms()）。

-- 1. 扩展 clients 表：节点网络元数据与端口分配池配置
ALTER TABLE clients ADD COLUMN public_ipv4 TEXT NOT NULL DEFAULT '';
ALTER TABLE clients ADD COLUMN public_ipv6 TEXT NOT NULL DEFAULT '';
ALTER TABLE clients ADD COLUMN intranet_ip TEXT NOT NULL DEFAULT '';
ALTER TABLE clients ADD COLUMN listen_ip TEXT NOT NULL DEFAULT '0.0.0.0';
ALTER TABLE clients ADD COLUMN port_range TEXT NOT NULL DEFAULT '';
ALTER TABLE clients ADD COLUMN port_alloc_mode TEXT NOT NULL DEFAULT 'sequential'
  CHECK (port_alloc_mode IN ('sequential','random'));
ALTER TABLE clients ADD COLUMN allow_private_egress INTEGER NOT NULL DEFAULT 0
  CHECK (allow_private_egress IN (0,1));

-- 2. 直连隧道主表（只做统计与限速，无计费倍率/配额暂停）
CREATE TABLE direct_tunnels (
  id                    INTEGER PRIMARY KEY AUTOINCREMENT,
  name                  TEXT NOT NULL UNIQUE,
  enabled               INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0,1)),
  protocol              TEXT NOT NULL DEFAULT 'tls'
                        CHECK (protocol IN ('tls','quic','kcp','ws','wss','tcp')),
  ip_preference         TEXT NOT NULL DEFAULT 'auto'
                        CHECK (ip_preference IN ('auto','v4','v6')),
  use_compression       INTEGER NOT NULL DEFAULT 0 CHECK (use_compression IN (0,1)),
  allow_private_targets INTEGER NOT NULL DEFAULT 0 CHECK (allow_private_targets IN (0,1)),
  bandwidth_limit       TEXT NOT NULL DEFAULT '',
  runtime_status        TEXT NOT NULL DEFAULT 'pending'
                        CHECK (runtime_status IN ('running','pending','bind_error','error','stopped')),
  runtime_message       TEXT NOT NULL DEFAULT '',
  remark                TEXT NOT NULL DEFAULT '',
  created_at            INTEGER NOT NULL,
  updated_at            INTEGER NOT NULL
);

-- 3. 隧道拓扑节点表（entry / middle / exit）
-- client_id 采用 ON DELETE RESTRICT，禁止静默级联删除仍被隧道引用的客户端。
-- 不加跨协议全局唯一索引，由应用事务内按 L4 协议（TCP/UDP）与 bind_ip 统一判冲突。
CREATE TABLE direct_tunnel_nodes (
  id              INTEGER PRIMARY KEY AUTOINCREMENT,
  tunnel_id       INTEGER NOT NULL REFERENCES direct_tunnels(id) ON DELETE CASCADE,
  client_id       TEXT NOT NULL REFERENCES clients(id) ON DELETE RESTRICT,
  role            TEXT NOT NULL CHECK (role IN ('entry','middle','exit')),
  hop_index       INTEGER NOT NULL DEFAULT 0 CHECK (hop_index >= 0),
  listen_port     INTEGER NOT NULL DEFAULT 0 CHECK (listen_port BETWEEN 0 AND 65535),
  port_auto       INTEGER NOT NULL DEFAULT 0 CHECK (port_auto IN (0,1)),
  connect_ip      TEXT NOT NULL DEFAULT '',
  protocol        TEXT NOT NULL DEFAULT ''
                  CHECK (protocol IN ('','tls','quic','kcp','ws','wss','tcp')),
  strategy        TEXT NOT NULL DEFAULT 'fifo'
                  CHECK (strategy IN ('fifo','round','rand','best_rtt')),
  auth_secret     TEXT NOT NULL DEFAULT '',
  auth_secret_old TEXT NOT NULL DEFAULT '',
  auth_version    INTEGER NOT NULL DEFAULT 1 CHECK (auth_version >= 1),
  priority        INTEGER NOT NULL DEFAULT 0,
  created_at      INTEGER NOT NULL,
  updated_at      INTEGER NOT NULL,
  UNIQUE (tunnel_id, client_id, role, hop_index)
);
CREATE INDEX idx_dt_nodes_tunnel ON direct_tunnel_nodes(tunnel_id);
CREATE INDEX idx_dt_nodes_client ON direct_tunnel_nodes(client_id);

-- 4. 业务转发规则表（挂在直连隧道下）
CREATE TABLE direct_tunnel_forwards (
  id                  INTEGER PRIMARY KEY AUTOINCREMENT,
  tunnel_id           INTEGER NOT NULL REFERENCES direct_tunnels(id) ON DELETE CASCADE,
  name                TEXT NOT NULL,
  enabled             INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0,1)),
  protocol            TEXT NOT NULL DEFAULT 'tcp+udp'
                      CHECK (protocol IN ('tcp','udp','tcp+udp')),
  listen_ip           TEXT NOT NULL DEFAULT '',
  listen_port         INTEGER NOT NULL CHECK (listen_port BETWEEN 1 AND 65535),
  port_auto           INTEGER NOT NULL DEFAULT 0 CHECK (port_auto IN (0,1)),
  remote_addrs        TEXT NOT NULL,
  target_strategy     TEXT NOT NULL DEFAULT 'fifo'
                      CHECK (target_strategy IN ('fifo','round','rand')),
  proxy_proto_in      TEXT NOT NULL DEFAULT 'none' CHECK (proxy_proto_in IN ('none','v1','v2')),
  proxy_proto_out     TEXT NOT NULL DEFAULT 'none' CHECK (proxy_proto_out IN ('none','v1','v2')),
  bandwidth_limit     TEXT NOT NULL DEFAULT '',
  max_conns           INTEGER NOT NULL DEFAULT 0 CHECK (max_conns >= 0),
  bytes_in            INTEGER NOT NULL DEFAULT 0 CHECK (bytes_in >= 0),
  bytes_out           INTEGER NOT NULL DEFAULT 0 CHECK (bytes_out >= 0),
  runtime_status      TEXT NOT NULL DEFAULT 'pending'
                      CHECK (runtime_status IN ('running','pending','bind_error','error','stopped')),
  runtime_message     TEXT NOT NULL DEFAULT '',
  remark              TEXT NOT NULL DEFAULT '',
  created_at          INTEGER NOT NULL,
  updated_at          INTEGER NOT NULL,
  UNIQUE (tunnel_id, name)
);
CREATE INDEX idx_dt_forwards_tunnel ON direct_tunnel_forwards(tunnel_id);
