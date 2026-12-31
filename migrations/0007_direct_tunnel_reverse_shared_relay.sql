-- Direct Tunnel 按跳正反向混合建链（1B）与节点级共享中继口（2B）schema 迁移。
-- 所有新增列均带向后兼容默认值与 CHECK 约束，存量 v0.10.x 数据零破坏。

-- 1. 扩展 clients 表：节点级共享中继口配置
ALTER TABLE clients ADD COLUMN relay_enabled INTEGER NOT NULL DEFAULT 0
  CHECK (relay_enabled IN (0,1));
ALTER TABLE clients ADD COLUMN relay_listen_ip TEXT NOT NULL DEFAULT '';
ALTER TABLE clients ADD COLUMN relay_port INTEGER NOT NULL DEFAULT 0
  CHECK (relay_port BETWEEN 0 AND 65535);
ALTER TABLE clients ADD COLUMN relay_port_auto INTEGER NOT NULL DEFAULT 0
  CHECK (relay_port_auto IN (0,1));
ALTER TABLE clients ADD COLUMN relay_protocol TEXT NOT NULL DEFAULT 'tls'
  CHECK (relay_protocol IN ('tls','quic','kcp','ws','wss','tcp'));
ALTER TABLE clients ADD COLUMN relay_external_addr TEXT NOT NULL DEFAULT '';

-- 2. 扩展 direct_tunnel_nodes 表：按跳正反向配置、确定性推导结果与正/反向共享口独立标记
ALTER TABLE direct_tunnel_nodes ADD COLUMN connect_mode TEXT NOT NULL DEFAULT 'forward'
  CHECK (connect_mode IN ('forward','reverse','auto'));
ALTER TABLE direct_tunnel_nodes ADD COLUMN resolved_connect_mode TEXT NOT NULL DEFAULT 'forward'
  CHECK (resolved_connect_mode IN ('forward','reverse'));
ALTER TABLE direct_tunnel_nodes ADD COLUMN use_shared_relay INTEGER NOT NULL DEFAULT 0
  CHECK (use_shared_relay IN (0,1));
ALTER TABLE direct_tunnel_nodes ADD COLUMN reverse_use_shared_relay INTEGER NOT NULL DEFAULT 0
  CHECK (reverse_use_shared_relay IN (0,1));
