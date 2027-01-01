-- Direct Tunnel 转发规则级优先出口配置（按 client_id 有序列表，默认空沿用隧道选路策略）。
-- 存量数据自动填充 '[]'，零破坏。

ALTER TABLE direct_tunnel_forwards ADD COLUMN preferred_exit_client_ids TEXT NOT NULL DEFAULT '[]';
