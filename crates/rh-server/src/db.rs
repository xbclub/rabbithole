//! 数据库访问层:sqlx + SQLite。运行时查询(非宏),迁移嵌入。

use anyhow::{Context, Result};
use rh_protocol::{ProxySpec, VisitorKind, VisitorSpec};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions, SqliteRow};
use sqlx::{Row, SqlitePool};

#[derive(Clone)]
pub struct Db {
    pool: SqlitePool,
}

/// 时间戳统一毫秒口径;`pub(crate)` 供 state.rs 的 apikey_touch 等复用,
/// 避免两处取时间逻辑漂移。
pub(crate) fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl Db {
    pub async fn open(path: &str) -> Result<Self> {
        let path = path.strip_prefix("sqlite://").unwrap_or(path);
        let in_memory = path.ends_with(":memory:");
        let opts = if in_memory {
            // 内存库:解析 URL 语义(测试用)。
            // 每个池连接是独立空库,必须限制单连接,否则迁移与查询落在不同库上
            <SqliteConnectOptions as std::str::FromStr>::from_str(&format!("sqlite:{path}"))?
        } else {
            SqliteConnectOptions::new()
                .filename(path)
                .create_if_missing(true)
        }
        .foreign_keys(true)
        .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
        // D-10:WAL + synchronous=Normal 是 SQLite 官方推荐组合(掉电至多
        // 回滚最近几笔提交,无损坏风险;FULL 则每笔提交一次 fsync)。
        // 客户端每次连接的 update_client_meta 单条 UPDATE 即一笔提交,
        // FULL 的 fsync 在默认路径上白付。
        .synchronous(sqlx::sqlite::SqliteSynchronous::Normal);
        let pool = SqlitePoolOptions::new()
            .max_connections(if in_memory { 1 } else { 8 })
            .connect_with(opts)
            .await
            .with_context(|| format!("open sqlite {path}"))?;
        let db = Self { pool };
        db.migrate().await?;
        Ok(db)
    }

    /// 轻量迁移器:按序应用未执行的迁移文件(嵌入二进制)。
    async fn migrate(&self) -> Result<()> {
        const MIGRATIONS: &[(&str, &str)] = &[
            (
                "0001_init",
                include_str!("../../../migrations/0001_init.sql"),
            ),
            (
                "0002_client_quotas",
                include_str!("../../../migrations/0002_client_quotas.sql"),
            ),
            (
                "0003_certs",
                include_str!("../../../migrations/0003_certs.sql"),
            ),
            (
                "0004_user_pwd_version",
                include_str!("../../../migrations/0004_user_pwd_version.sql"),
            ),
            (
                "0005_api_keys",
                include_str!("../../../migrations/0005_api_keys.sql"),
            ),
            (
                "0006_direct_tunnels",
                include_str!("../../../migrations/0006_direct_tunnels.sql"),
            ),
            (
                "0007_direct_tunnel_reverse_shared_relay",
                include_str!("../../../migrations/0007_direct_tunnel_reverse_shared_relay.sql"),
            ),
            (
                "0008_direct_forward_preferred_exits",
                include_str!("../../../migrations/0008_direct_forward_preferred_exits.sql"),
            ),
        ];
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS _migrations (name TEXT PRIMARY KEY, applied_at INTEGER NOT NULL)",
        )
        .execute(&self.pool)
        .await?;
        for (name, sql_text) in MIGRATIONS {
            let done: Option<i64> = sqlx::query_scalar("SELECT 1 FROM _migrations WHERE name=?1")
                .bind(name)
                .fetch_optional(&self.pool)
                .await?
                .flatten();
            if done.is_some() {
                continue;
            }
            let mut tx = self.pool.begin().await?;
            // raw_sql 原生执行整段脚本(含注释与多语句)
            sqlx::raw_sql(*sql_text).execute(&mut *tx).await?;
            sqlx::query("INSERT INTO _migrations (name, applied_at) VALUES (?1, ?2)")
                .bind(name)
                .bind(now_ms())
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            tracing::info!(name, "migration applied");
        }
        Ok(())
    }

    // ---------- users ----------

    pub async fn create_user(&self, username: &str, password_hash: &str) -> Result<i64> {
        let r = sqlx::query(
            "INSERT INTO users (username, password_hash, role, created_at) VALUES (?1, ?2, 'admin', ?3)",
        )
        .bind(username)
        .bind(password_hash)
        .bind(now_ms())
        .execute(&self.pool)
        .await?;
        Ok(r.last_insert_rowid())
    }

    pub async fn count_users(&self) -> Result<i64> {
        let row: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM users")
            .fetch_one(&self.pool)
            .await?;
        Ok(row.0)
    }

    pub async fn update_user_password(&self, username: &str, password_hash: &str) -> Result<bool> {
        // B11:改密同时递增 pwd_version,既有令牌(含当前)立即失效。
        let r = sqlx::query(
            "UPDATE users SET password_hash = ?2, pwd_version = pwd_version + 1 WHERE username = ?1",
        )
        .bind(username)
        .bind(password_hash)
        .execute(&self.pool)
        .await?;
        Ok(r.rows_affected() > 0)
    }

    /// B11:读取用户当前 pwd_version(登出/改密令牌失效判据)。
    pub async fn user_pwd_version(&self, username: &str) -> Result<i64> {
        let v: Option<i64> =
            sqlx::query_scalar("SELECT pwd_version FROM users WHERE username = ?1")
                .bind(username)
                .fetch_optional(&self.pool)
                .await?;
        Ok(v.unwrap_or(0))
    }

    /// B11:登出 —— 递增 pwd_version 使该用户全部既有 JWT 失效。
    pub async fn bump_user_pwd_version(&self, username: &str) -> Result<bool> {
        let r = sqlx::query("UPDATE users SET pwd_version = pwd_version + 1 WHERE username = ?1")
            .bind(username)
            .execute(&self.pool)
            .await?;
        Ok(r.rows_affected() > 0)
    }
    pub async fn get_user(&self, username: &str) -> Result<Option<(i64, String, String)>> {
        let row = sqlx::query("SELECT id, password_hash, role FROM users WHERE username = ?1")
            .bind(username)
            .fetch_optional(&self.pool)
            .await?;
        Ok(row.map(|r| {
            (
                r.get::<i64, _>(0),
                r.get::<String, _>(1),
                r.get::<String, _>(2),
            )
        }))
    }

    /// 仅测试使用(初始化断言:首用户存在)。
    #[cfg(test)]
    pub async fn user_count(&self) -> Result<i64> {
        let r: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM users")
            .fetch_one(&self.pool)
            .await?;
        Ok(r)
    }

    // ---------- api_keys ----------

    /// last_used_at 不写 → 落 NULL(表示"从未使用过")。
    #[allow(clippy::too_many_arguments)] // 逐列对齐 INSERT,与 A-3 定义的签名一致
    pub async fn create_api_key(
        &self,
        id: &str,
        name: &str,
        prefix: &str,
        hash: &str,
        scopes: u32,
        created_by: &str,
        expires_at: Option<i64>,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO api_keys (id, name, prefix, key_hash, scopes, enabled, created_at, created_by, expires_at) VALUES (?1, ?2, ?3, ?4, ?5, 1, ?6, ?7, ?8)",
        )
        .bind(id)
        .bind(name)
        .bind(prefix)
        .bind(hash)
        .bind(scopes as i64)
        .bind(now_ms())
        .bind(created_by)
        .bind(expires_at)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// 鉴权用,只认有效的(enabled=0 直接当不存在);至多 1 行。
    /// ★返回含 key_hash(校验用);`list_api_keys` 才由 API 层决定不回显。
    pub async fn get_api_key_by_prefix(&self, prefix: &str) -> Result<Option<ApiKeyRow>> {
        let row = sqlx::query(
            "SELECT id, name, prefix, key_hash, scopes, enabled, created_at, created_by, last_used_at, expires_at FROM api_keys WHERE prefix = ?1 AND enabled = 1",
        )
        .bind(prefix)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map(|r| ApiKeyRow::from_row(&r)))
    }

    /// 管理用,含已吊销(前端要显示"已吊销"状态),按创建时间倒序。
    pub async fn list_api_keys(&self) -> Result<Vec<ApiKeyRow>> {
        let rows = sqlx::query(
            "SELECT id, name, prefix, key_hash, scopes, enabled, created_at, created_by, last_used_at, expires_at FROM api_keys ORDER BY created_at DESC",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.iter().map(ApiKeyRow::from_row).collect())
    }

    /// 软删/启用;返回是否命中行。
    pub async fn set_api_key_enabled(&self, id: &str, enabled: bool) -> Result<bool> {
        let r = sqlx::query("UPDATE api_keys SET enabled = ?2 WHERE id = ?1")
            .bind(id)
            .bind(enabled as i64)
            .execute(&self.pool)
            .await?;
        Ok(r.rows_affected() > 0)
    }

    /// 换 prefix + hash(rotate);返回是否命中行。
    pub async fn rotate_api_key(&self, id: &str, new_prefix: &str, new_hash: &str) -> Result<bool> {
        let r = sqlx::query("UPDATE api_keys SET prefix = ?2, key_hash = ?3 WHERE id = ?1")
            .bind(id)
            .bind(new_prefix)
            .bind(new_hash)
            .execute(&self.pool)
            .await?;
        Ok(r.rows_affected() > 0)
    }

    /// UPDATE last_used_at(低频调用,60s 节流由调用方保证)。
    pub async fn touch_api_key(&self, id: &str, ts: i64) -> Result<()> {
        sqlx::query("UPDATE api_keys SET last_used_at = ?2 WHERE id = ?1")
            .bind(id)
            .bind(ts)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    // ---------- clients ----------

    pub async fn create_client(
        &self,
        id: &str,
        name: &str,
        secret: &str,
        remark: &str,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO clients (id, name, secret, remark, created_at) VALUES (?1, ?2, ?3, ?4, ?5)",
        )
        .bind(id)
        .bind(name)
        .bind(secret)
        .bind(remark)
        .bind(now_ms())
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn get_client(&self, id: &str) -> Result<Option<ClientRow>> {
        let row = sqlx::query(
            "SELECT id, name, secret, enabled, remark, config_revision, created_at, last_online_at, client_version, hostname, os, rate_limit, max_conns, max_services, flow_limit, public_ipv4, public_ipv6, intranet_ip, listen_ip, port_range, port_alloc_mode, allow_private_egress, relay_enabled, relay_listen_ip, relay_port, relay_port_auto, relay_protocol, relay_external_addr FROM clients WHERE id = ?1",
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map(|r| ClientRow::from_row(&r)))
    }

    pub async fn list_clients(&self) -> Result<Vec<ClientRow>> {
        let rows = sqlx::query(
            "SELECT id, name, secret, enabled, remark, config_revision, created_at, last_online_at, client_version, hostname, os, rate_limit, max_conns, max_services, flow_limit, public_ipv4, public_ipv6, intranet_ip, listen_ip, port_range, port_alloc_mode, allow_private_egress, relay_enabled, relay_listen_ip, relay_port, relay_port_auto, relay_protocol, relay_external_addr FROM clients ORDER BY created_at",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.iter().map(ClientRow::from_row).collect())
    }

    /// Direct Tunnel 节点网络元数据与共享中继口配置更新（逐字段可空 = 不改）。
    pub async fn update_client_network(&self, id: &str, u: &ClientNetworkUpdate) -> Result<()> {
        sqlx::query(
            "UPDATE clients SET \
             public_ipv4 = COALESCE(?2, public_ipv4), \
             public_ipv6 = COALESCE(?3, public_ipv6), \
             intranet_ip = COALESCE(?4, intranet_ip), \
             listen_ip = COALESCE(?5, listen_ip), \
             port_range = COALESCE(?6, port_range), \
             port_alloc_mode = COALESCE(?7, port_alloc_mode), \
             allow_private_egress = COALESCE(?8, allow_private_egress), \
             relay_enabled = COALESCE(?9, relay_enabled), \
             relay_listen_ip = COALESCE(?10, relay_listen_ip), \
             relay_port = COALESCE(?11, relay_port), \
             relay_port_auto = COALESCE(?12, relay_port_auto), \
             relay_protocol = COALESCE(?13, relay_protocol), \
             relay_external_addr = COALESCE(?14, relay_external_addr) \
             WHERE id = ?1",
        )
        .bind(id)
        .bind(u.public_ipv4.as_deref())
        .bind(u.public_ipv6.as_deref())
        .bind(u.intranet_ip.as_deref())
        .bind(u.listen_ip.as_deref())
        .bind(u.port_range.as_deref())
        .bind(u.port_alloc_mode.as_deref())
        .bind(u.allow_private_egress.map(|b| b as i64))
        .bind(u.relay_enabled.map(|b| b as i64))
        .bind(u.relay_listen_ip.as_deref())
        .bind(u.relay_port.map(|p| p as i64))
        .bind(u.relay_port_auto.map(|b| b as i64))
        .bind(u.relay_protocol.as_deref())
        .bind(u.relay_external_addr.as_deref())
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// 测试缝:关闭连接池,使后续查询返回错误(round-10.2 §2.4 覆盖
    /// `attach_additional_carrier` 的 DB 错误 → INTERNAL 回包路径)。
    #[cfg(test)]
    pub async fn close_for_test(&self) {
        self.pool.close().await;
    }

    pub async fn update_client_meta(
        &self,
        id: &str,
        version: &str,
        hostname: &str,
        os: &str,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE clients SET client_version=?2, hostname=?3, os=?4, last_online_at=?5 WHERE id=?1",
        )
        .bind(id)
        .bind(version)
        .bind(hostname)
        .bind(os)
        .bind(now_ms())
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn set_client_enabled(&self, id: &str, enabled: bool) -> Result<()> {
        sqlx::query("UPDATE clients SET enabled=?2 WHERE id=?1")
            .bind(id)
            .bind(enabled as i64)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// 更新客户端名称/备注(控制台编辑)。
    pub async fn update_client_profile(
        &self,
        id: &str,
        name: Option<&str>,
        remark: Option<&str>,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE clients SET name=COALESCE(?2, name), remark=COALESCE(?3, remark) WHERE id=?1",
        )
        .bind(id)
        .bind(name)
        .bind(remark)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// F2 配额更新(控制台);逐字段可空 = 不改。
    pub async fn update_client_quota(
        &self,
        id: &str,
        rate_limit: Option<&str>,
        max_conns: Option<i64>,
        max_services: Option<i64>,
        flow_limit: Option<i64>,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE clients SET rate_limit=COALESCE(?2, rate_limit), max_conns=COALESCE(?3, max_conns), max_services=COALESCE(?4, max_services), flow_limit=COALESCE(?5, flow_limit) WHERE id=?1",
        )
        .bind(id)
        .bind(rate_limit)
        .bind(max_conns)
        .bind(max_services)
        .bind(flow_limit)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn rotate_client_secret(&self, id: &str, new_secret: &str) -> Result<()> {
        sqlx::query("UPDATE clients SET secret=?2 WHERE id=?1")
            .bind(id)
            .bind(new_secret)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn delete_client(&self, id: &str) -> Result<()> {
        sqlx::query("DELETE FROM clients WHERE id=?1")
            .bind(id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    // ---------- proxies ----------

    pub async fn insert_proxy(
        &self,
        client_id: &str,
        spec: &ProxySpec,
        port_auto: bool,
        source: &str,
    ) -> Result<i64> {
        // C6b:INSERT 与 id 回填 UPDATE 放进同一事务(与 insert_proxy_bump
        // 同款)。修前是两次独立往返且 `let _ =` 吞错 —— UPDATE 失败会
        // 留下 spec.id=0 的行(读取方依赖 spec.id),且静默不可见。
        // R1:INSERT 的 spec 列用 '{}' 占位(事务内中间态不可见),真实
        // spec 只序列化一次 —— 修前 id=0 版本先序列化、回填后再序列化,
        // 每次创建白付一份。
        let mut tx = self.pool.begin().await?;
        let mut spec = spec.clone();
        let r = sqlx::query(
            "INSERT INTO proxies (client_id, name, kind, enabled, bind_ip, bind_port, port_auto, target_host, target_port, pool_size, group_name, group_key, source, spec, created_at, updated_at) \
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?15)",
        )
        .bind(client_id)
        .bind(&spec.name)
        .bind(spec.kind.as_str())
        .bind(spec.enabled as i64)
        .bind(&spec.bind_ip)
        .bind(spec.bind_port as i64)
        .bind(port_auto as i64)
        .bind(&spec.target_host)
        .bind(spec.target_port as i64)
        .bind(spec.pool_size as i64)
        .bind(spec.group.clone().unwrap_or_default())
        .bind(&spec.group_key)
        .bind(source)
        .bind("{}")
        .bind(now_ms())
        .execute(&mut *tx)
        .await?;
        let id = r.last_insert_rowid();
        spec.id = id as u64;
        // 回填 id 保证 spec JSON 与行一致(读取方依赖 spec.id);
        // 失败随事务回滚,不再静默。
        sqlx::query("UPDATE proxies SET spec=?2 WHERE id=?1")
            .bind(id)
            .bind(serde_json::to_string(&spec)?)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(id)
    }

    /// 创建规则 + revision+1(单事务;§4.4 步骤 4)。
    pub async fn insert_proxy_bump(
        &self,
        client_id: &str,
        spec: &ProxySpec,
        port_auto: bool,
        source: &str,
    ) -> Result<(i64, u64)> {
        // R1:同 insert_proxy —— 占位 INSERT + 单次序列化;UPDATE 失败
        // 随事务回滚(修前 `let _ =` 吞错,与 insert_proxy 的 C6b 口径
        // 不一致,失败会留下 spec.id=0 的行且静默)。
        let mut tx = self.pool.begin().await?;
        let mut spec = spec.clone();
        let r = sqlx::query(
            "INSERT INTO proxies (client_id, name, kind, enabled, bind_ip, bind_port, port_auto, target_host, target_port, pool_size, group_name, group_key, source, spec, created_at, updated_at) \
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?15)",
        )
        .bind(client_id)
        .bind(&spec.name)
        .bind(spec.kind.as_str())
        .bind(spec.enabled as i64)
        .bind(&spec.bind_ip)
        .bind(spec.bind_port as i64)
        .bind(port_auto as i64)
        .bind(&spec.target_host)
        .bind(spec.target_port as i64)
        .bind(spec.pool_size as i64)
        .bind(spec.group.clone().unwrap_or_default())
        .bind(&spec.group_key)
        .bind(source)
        .bind("{}")
        .bind(now_ms())
        .execute(&mut *tx)
        .await?;
        let id = r.last_insert_rowid();
        spec.id = id as u64;
        sqlx::query("UPDATE proxies SET spec=?2 WHERE id=?1")
            .bind(id)
            .bind(serde_json::to_string(&spec)?)
            .execute(&mut *tx)
            .await?;
        sqlx::query("UPDATE clients SET config_revision = config_revision + 1 WHERE id=?1")
            .bind(client_id)
            .execute(&mut *tx)
            .await?;
        let rev: i64 = sqlx::query_scalar("SELECT config_revision FROM clients WHERE id=?1")
            .bind(client_id)
            .fetch_one(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok((id, rev as u64))
    }

    /// 更新规则 + revision+1(单事务)。
    pub async fn update_proxy_bump(
        &self,
        id: i64,
        client_id: &str,
        spec: &ProxySpec,
        port_auto: bool,
    ) -> Result<u64> {
        let spec_json = serde_json::to_string(&spec)?;
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "UPDATE proxies SET name=?2, kind=?3, enabled=?4, bind_ip=?5, bind_port=?6, port_auto=?7, target_host=?8, target_port=?9, pool_size=?10, group_name=?11, group_key=?12, spec=?13, updated_at=?14 WHERE id=?1",
        )
        .bind(id)
        .bind(&spec.name)
        .bind(spec.kind.as_str())
        .bind(spec.enabled as i64)
        .bind(&spec.bind_ip)
        .bind(spec.bind_port as i64)
        .bind(port_auto as i64)
        .bind(&spec.target_host)
        .bind(spec.target_port as i64)
        .bind(spec.pool_size as i64)
        .bind(spec.group.clone().unwrap_or_default())
        .bind(&spec.group_key)
        .bind(&spec_json)
        .bind(now_ms())
        .execute(&mut *tx)
        .await?;
        sqlx::query("UPDATE clients SET config_revision = config_revision + 1 WHERE id=?1")
            .bind(client_id)
            .execute(&mut *tx)
            .await?;
        let rev: i64 = sqlx::query_scalar("SELECT config_revision FROM clients WHERE id=?1")
            .bind(client_id)
            .fetch_one(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(rev as u64)
    }

    pub async fn update_proxy(&self, id: i64, spec: &ProxySpec, port_auto: bool) -> Result<()> {
        let spec_json = serde_json::to_string(&spec)?;
        sqlx::query(
            "UPDATE proxies SET name=?2, kind=?3, enabled=?4, bind_ip=?5, bind_port=?6, port_auto=?7, target_host=?8, target_port=?9, pool_size=?10, group_name=?11, group_key=?12, spec=?13, updated_at=?14 WHERE id=?1",
        )
        .bind(id)
        .bind(&spec.name)
        .bind(spec.kind.as_str())
        .bind(spec.enabled as i64)
        .bind(&spec.bind_ip)
        .bind(spec.bind_port as i64)
        .bind(port_auto as i64)
        .bind(&spec.target_host)
        .bind(spec.target_port as i64)
        .bind(spec.pool_size as i64)
        .bind(spec.group.clone().unwrap_or_default())
        .bind(&spec.group_key)
        .bind(&spec_json)
        .bind(now_ms())
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn set_proxy_enabled(&self, id: i64, enabled: bool) -> Result<()> {
        sqlx::query("UPDATE proxies SET enabled=?2, updated_at=?3 WHERE id=?1")
            .bind(id)
            .bind(enabled as i64)
            .bind(now_ms())
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn delete_proxy(&self, id: i64) -> Result<()> {
        sqlx::query("DELETE FROM proxies WHERE id=?1")
            .bind(id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// R4:按客户端数规则(create_service 的 per-client 上限检查;
    /// idx_proxies_client 索引范围扫描,不做 spec 反序列化)。
    pub async fn count_proxies_for_client(&self, client_id: &str) -> Result<i64> {
        let r: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM proxies WHERE client_id=?1")
            .bind(client_id)
            .fetch_one(&self.pool)
            .await?;
        Ok(r)
    }

    /// R4:客户端的全部规则 id(delete_client/update_client 禁用分支的
    /// teardown/REMOVE 清单;一列投影,不做 spec 反序列化)。
    pub async fn list_proxy_ids(&self, client_id: &str) -> Result<Vec<i64>> {
        let rows = sqlx::query("SELECT id FROM proxies WHERE client_id=?1")
            .bind(client_id)
            .fetch_all(&self.pool)
            .await?;
        Ok(rows.into_iter().map(|r| r.get::<i64, _>(0)).collect())
    }

    /// D-5:与 [`list_proxy_ids`] 对称的 visitor 一列投影(消费方只用 id;
    /// 修前 update_client 禁用分支全量取回 + 逐行构造 VisitorSpec)。
    pub async fn list_visitor_ids(&self, client_id: &str) -> Result<Vec<i64>> {
        let rows = sqlx::query("SELECT id FROM visitors WHERE client_id=?1")
            .bind(client_id)
            .fetch_all(&self.pool)
            .await?;
        Ok(rows.into_iter().map(|r| r.get::<i64, _>(0)).collect())
    }

    /// R3:全部规则的 (id, client_id) 轻量列表(batch_services 的属主
    /// 映射;不做 spec JSON 反序列化 —— 修前 list_proxies(None) 全表
    /// 解析只为取两列)。
    pub async fn list_proxy_owners(&self) -> Result<Vec<(i64, String)>> {
        let rows = sqlx::query("SELECT id, client_id FROM proxies")
            .fetch_all(&self.pool)
            .await?;
        Ok(rows
            .into_iter()
            .map(|r| (r.get::<i64, _>(0), r.get::<String, _>(1)))
            .collect())
    }

    /// R1:全部规则的 (id, port_auto) 轻量列表(启动恢复的端口重分配
    /// 判定;不做 spec JSON 反序列化)。
    pub async fn list_port_auto(&self) -> Result<Vec<(i64, bool)>> {
        let rows = sqlx::query("SELECT id, port_auto FROM proxies")
            .fetch_all(&self.pool)
            .await?;
        Ok(rows
            .into_iter()
            .map(|r| (r.get::<i64, _>(0), r.get::<i64, _>(1) != 0))
            .collect())
    }

    /// R1:轻量 (client_id, name, kind) 列表(resolve_visitor_target 的
    /// 名称匹配;不做 spec JSON 反序列化)。
    pub async fn list_proxy_names(&self) -> Result<Vec<(String, String, String)>> {
        let rows = sqlx::query("SELECT client_id, name, kind FROM proxies")
            .fetch_all(&self.pool)
            .await?;
        Ok(rows
            .into_iter()
            .map(|r| {
                (
                    r.get::<String, _>(0),
                    r.get::<String, _>(1),
                    r.get::<String, _>(2),
                )
            })
            .collect())
    }

    /// R1:按 id 精确取 visitor(update/toggle/delete 的属主定位;修前
    /// `list_visitors(None)` 全表取回 + 线性 find,每次操作 O(M) 行构造)。
    pub async fn get_visitor(&self, id: i64) -> Result<Option<(i64, String, String, VisitorSpec)>> {
        // 列集与 list_visitors 一致(visitors 表无 spec JSON 列,按列构造)
        let row = sqlx::query(
            "SELECT id, client_id, target_client_id, name, kind, enabled, bind_addr, bind_port, target_proxy_name, secret_key, use_compression FROM visitors WHERE id=?1",
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await?;
        match row {
            Some(r) => {
                let spec = VisitorSpec {
                    id: r.get::<i64, _>(0) as u64,
                    name: r.get::<String, _>(3),
                    kind: match r.get::<String, _>(4).as_str() {
                        "sudp" => VisitorKind::Sudp,
                        "xtcp" => VisitorKind::Xtcp,
                        _ => VisitorKind::Stcp,
                    },
                    enabled: r.get::<i64, _>(5) != 0,
                    bind_addr: r.get::<String, _>(6),
                    bind_port: r.get::<i64, _>(7) as u16,
                    target_proxy_name: r.get::<String, _>(8),
                    secret_key: r.get::<String, _>(9),
                    use_compression: r.get::<i64, _>(10) != 0,
                };
                Ok(Some((
                    r.get::<i64, _>(0),
                    r.get::<String, _>(1),
                    r.get::<String, _>(2),
                    spec,
                )))
            }
            None => Ok(None),
        }
    }

    /// R1:轻量计数(仪表盘轮询;修前 list_proxies/list_clients 全表取回
    /// + 逐行 JSON 反序列化只为 `.len()`)。
    pub async fn count_proxies(&self) -> Result<i64> {
        let r: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM proxies")
            .fetch_one(&self.pool)
            .await?;
        Ok(r)
    }

    pub async fn count_clients(&self) -> Result<i64> {
        let r: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM clients")
            .fetch_one(&self.pool)
            .await?;
        Ok(r)
    }

    pub async fn get_proxy(&self, id: i64) -> Result<Option<(i64, String, ProxySpec, bool)>> {
        let row =
            sqlx::query("SELECT id, client_id, port_auto, enabled, spec FROM proxies WHERE id=?1")
                .bind(id)
                .fetch_optional(&self.pool)
                .await?;
        match row {
            Some(r) => {
                let pid: i64 = r.get(0);
                let client_id: String = r.get(1);
                let port_auto: bool = r.get::<i64, _>(2) != 0;
                let enabled = r.get::<i64, _>(3) != 0;
                let mut spec: ProxySpec = serde_json::from_str(&r.get::<String, _>(4))?;
                spec.id = pid as u64;
                spec.enabled = enabled;
                Ok(Some((pid, client_id, spec, port_auto)))
            }
            None => Ok(None),
        }
    }

    /// B8:端口冲突探测的轻量行(不做 spec JSON 反序列化)。
    ///
    /// `port_in_use_full` 修前走 `list_proxies(None)` 全表 + 每行把 spec
    /// JSON 反序列化成 ProxySpec;N 条规则下每次建/改/启一条都是 O(N),
    /// 批量 N 条 = O(N²)。本查询只取判定 `bind_conflicts` 所需的列,
    /// 且可走 `idx_proxies_bind(kind, bind_port)` 部分索引。
    /// 返回 (id, kind, bind_ip, enabled, group)。组键在调用方按
    /// `kind|bind_ip|bind_port|group` 派生(与 ProxyManager::group_key
    /// 同式)—— DB 的 group_key 列存的是 spec 字段,不是派生键。
    pub async fn list_proxies_on_port(
        &self,
        port: u16,
    ) -> Result<Vec<(i64, String, String, bool, String)>> {
        let rows = sqlx::query(
            "SELECT id, kind, bind_ip, enabled, group_name FROM proxies \
             WHERE bind_port=?1 AND bind_port>0 AND kind IN ('tcp','udp')",
        )
        .bind(port as i64)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|r| {
                let id: i64 = r.get(0);
                let kind: String = r.get(1);
                let bind_ip: String = r.get(2);
                let enabled = r.get::<i64, _>(3) != 0;
                let group: String = r.get(4);
                (id, kind, bind_ip, enabled, group)
            })
            .collect())
    }

    pub async fn list_proxies(
        &self,
        client_id: Option<&str>,
    ) -> Result<Vec<(i64, String, ProxySpec)>> {
        let rows = match client_id {
            Some(cid) => sqlx::query(
                "SELECT id, client_id, enabled, spec FROM proxies WHERE client_id=?1 ORDER BY id",
            )
            .bind(cid)
            .fetch_all(&self.pool)
            .await?,
            None => {
                sqlx::query("SELECT id, client_id, enabled, spec FROM proxies ORDER BY id")
                    .fetch_all(&self.pool)
                    .await?
            }
        };
        let mut out = Vec::new();
        for r in rows {
            let id: i64 = r.get(0);
            let client_id: String = r.get(1);
            let enabled = r.get::<i64, _>(2) != 0;
            // 单行损坏(如手工改库/版本残留)只跳过该行,不得令整个列表失败
            let raw: String = r.get(3);
            let Ok(mut spec) = serde_json::from_str::<ProxySpec>(&raw) else {
                tracing::warn!(proxy = id, "proxies row has corrupted spec json; skipping");
                continue;
            };
            spec.id = id as u64;
            spec.enabled = enabled;
            out.push((id, client_id, spec));
        }
        Ok(out)
    }

    /// 单事务:推进 config_revision 并返回新值(与规则变更同事务调用)。
    /// SQLite 无 FOR UPDATE;单写者 + 事务内原子自增保证单调。
    pub async fn bump_revision(&self, client_id: &str) -> Result<u64> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("UPDATE clients SET config_revision = config_revision + 1 WHERE id=?1")
            .bind(client_id)
            .execute(&mut *tx)
            .await?;
        let new_rev: i64 = sqlx::query_scalar("SELECT config_revision FROM clients WHERE id=?1")
            .bind(client_id)
            .fetch_one(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(new_rev as u64)
    }

    // ---------- visitors ----------

    pub async fn insert_visitor(
        &self,
        client_id: &str,
        target_client_id: &str,
        spec: &VisitorSpec,
    ) -> Result<i64> {
        let r = sqlx::query(
            "INSERT INTO visitors (client_id, name, kind, enabled, bind_addr, bind_port, target_proxy_name, target_client_id, secret_key, use_compression, created_at, updated_at) \
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?11)",
        )
        .bind(client_id)
        .bind(&spec.name)
        .bind(spec.kind.as_str())
        .bind(spec.enabled as i64)
        .bind(&spec.bind_addr)
        .bind(spec.bind_port as i64)
        .bind(&spec.target_proxy_name)
        .bind(target_client_id)
        .bind(&spec.secret_key)
        .bind(spec.use_compression as i64)
        .bind(now_ms())
        .execute(&self.pool)
        .await?;
        Ok(r.last_insert_rowid())
    }

    pub async fn update_visitor(
        &self,
        id: i64,
        target_client_id: &str,
        spec: &VisitorSpec,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE visitors SET name=?2, kind=?3, enabled=?4, bind_addr=?5, bind_port=?6, target_proxy_name=?7, target_client_id=?8, secret_key=?9, use_compression=?10, updated_at=?11 WHERE id=?1",
        )
        .bind(id)
        .bind(&spec.name)
        .bind(spec.kind.as_str())
        .bind(spec.enabled as i64)
        .bind(&spec.bind_addr)
        .bind(spec.bind_port as i64)
        .bind(&spec.target_proxy_name)
        .bind(target_client_id)
        .bind(&spec.secret_key)
        .bind(spec.use_compression as i64)
        .bind(now_ms())
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn delete_visitor(&self, id: i64) -> Result<()> {
        sqlx::query("DELETE FROM visitors WHERE id=?1")
            .bind(id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn set_visitor_enabled(&self, id: i64, enabled: bool) -> Result<()> {
        sqlx::query("UPDATE visitors SET enabled=?2, updated_at=?3 WHERE id=?1")
            .bind(id)
            .bind(enabled as i64)
            .bind(now_ms())
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn list_visitors(
        &self,
        client_id: Option<&str>,
    ) -> Result<Vec<(i64, String, String, VisitorSpec)>> {
        let rows = match client_id {
            Some(cid) => sqlx::query("SELECT id, client_id, target_client_id, name, kind, enabled, bind_addr, bind_port, target_proxy_name, secret_key, use_compression FROM visitors WHERE client_id=?1 ORDER BY id")
                .bind(cid).fetch_all(&self.pool).await?,
            None => sqlx::query("SELECT id, client_id, target_client_id, name, kind, enabled, bind_addr, bind_port, target_proxy_name, secret_key, use_compression FROM visitors ORDER BY id")
                .fetch_all(&self.pool).await?,
        };
        let mut out = Vec::new();
        for r in rows {
            let spec = VisitorSpec {
                id: r.get::<i64, _>(0) as u64,
                name: r.get::<String, _>(3),
                kind: match r.get::<String, _>(4).as_str() {
                    "sudp" => VisitorKind::Sudp,
                    "xtcp" => VisitorKind::Xtcp,
                    _ => VisitorKind::Stcp,
                },
                enabled: r.get::<i64, _>(5) != 0,
                bind_addr: r.get::<String, _>(6),
                bind_port: r.get::<i64, _>(7) as u16,
                target_proxy_name: r.get::<String, _>(8),
                secret_key: r.get::<String, _>(9),
                use_compression: r.get::<i64, _>(10) != 0,
            };
            out.push((
                r.get::<i64, _>(0),
                r.get::<String, _>(1),
                r.get::<String, _>(2),
                spec,
            ));
        }
        Ok(out)
    }

    // ---------- events ----------

    /// 批量写入事件,**单事务提交**。
    ///
    /// SQLite 下每次单独的 INSERT 都是一次隐式事务(各带一次 fsync)。
    /// 事件是旁路数据,不值得为每条付一次 fsync —— 一个事务包住整批,
    /// 把 N 次同步压成 1 次。这是 [`crate::events`] 批量 writer 的收益来源。
    ///
    /// 空批次直接返回,不开启事务。
    pub async fn insert_events(&self, rows: &[(&str, &str, &str, &str)]) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let mut tx = self.pool.begin().await?;
        let ts = now_ms();
        for (level, source, message, detail) in rows {
            sqlx::query(
                "INSERT INTO events (ts, level, source, message, detail) VALUES (?1,?2,?3,?4,?5)",
            )
            .bind(ts)
            .bind(level)
            .bind(source)
            .bind(message)
            .bind(detail)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn insert_event(
        &self,
        level: &str,
        source: &str,
        message: &str,
        detail: &str,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO events (ts, level, source, message, detail) VALUES (?1,?2,?3,?4,?5)",
        )
        .bind(now_ms())
        .bind(level)
        .bind(source)
        .bind(message)
        .bind(detail)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// 删除超出保留量的旧事件(按 id 倒序保留最新 `keep` 条)。
    ///
    /// events 表此前**没有任何清理机制**:登录失败、配置变更、错误日志都往
    /// 这里写,长期运行会无限增长(P5 修好了单条可达 2MB 的问题,但条数
    /// 仍然只增不减)。返回删除行数,供日志观测。
    pub async fn prune_events(&self, keep: i64) -> Result<u64> {
        let keep = keep.max(100);
        // 用 id 阈值一次删除,避免 `NOT IN (SELECT ... LIMIT)` 的二次扫描
        let cutoff: Option<(i64,)> =
            sqlx::query_as("SELECT id FROM events ORDER BY id DESC LIMIT 1 OFFSET ?1")
                .bind(keep - 1)
                .fetch_optional(&self.pool)
                .await?;
        let Some((cutoff,)) = cutoff else {
            return Ok(0); // 尚未超过保留量
        };
        let r = sqlx::query("DELETE FROM events WHERE id < ?1")
            .bind(cutoff)
            .execute(&self.pool)
            .await?;
        Ok(r.rows_affected())
    }

    pub async fn list_events(&self, limit: i64, level: Option<&str>) -> Result<Vec<EventRow>> {
        let rows = match level {
            Some(lv) => sqlx::query("SELECT id, ts, level, source, message, detail FROM events WHERE level=?1 ORDER BY id DESC LIMIT ?2")
                .bind(lv).bind(limit).fetch_all(&self.pool).await?,
            None => sqlx::query("SELECT id, ts, level, source, message, detail FROM events ORDER BY id DESC LIMIT ?1")
                .bind(limit).fetch_all(&self.pool).await?,
        };
        Ok(rows.iter().map(EventRow::from_row).collect())
    }
}

#[derive(Debug, Clone)]
pub struct ClientRow {
    pub id: String,
    pub name: String,
    pub secret: String,
    pub enabled: bool,
    pub remark: String,
    pub config_revision: i64,
    pub created_at: i64,
    pub last_online_at: Option<i64>,
    pub client_version: String,
    pub hostname: String,
    pub os: String,
    /// F2 配额(0/空 = 不限)。rate_limit 如 "1MB";flow_limit 单位字节。
    pub rate_limit: String,
    pub max_conns: i64,
    pub max_services: i64,
    pub flow_limit: i64,
    /// Direct Tunnel 节点网络元数据与端口分配池。
    pub public_ipv4: String,
    pub public_ipv6: String,
    pub intranet_ip: String,
    pub listen_ip: String,
    pub port_range: String,
    pub port_alloc_mode: String,
    pub allow_private_egress: bool,
    /// 节点级共享中继口配置（2B）。
    pub relay_enabled: bool,
    pub relay_listen_ip: String,
    pub relay_port: u16,
    pub relay_port_auto: bool,
    pub relay_protocol: String,
    pub relay_external_addr: String,
}

#[derive(Debug, Clone, Default)]
pub struct ClientNetworkUpdate {
    pub public_ipv4: Option<String>,
    pub public_ipv6: Option<String>,
    pub intranet_ip: Option<String>,
    pub listen_ip: Option<String>,
    pub port_range: Option<String>,
    pub port_alloc_mode: Option<String>,
    pub allow_private_egress: Option<bool>,
    pub relay_enabled: Option<bool>,
    pub relay_listen_ip: Option<String>,
    pub relay_port: Option<u16>,
    pub relay_port_auto: Option<bool>,
    pub relay_protocol: Option<String>,
    pub relay_external_addr: Option<String>,
}

impl ClientRow {
    fn from_row(r: &SqliteRow) -> Self {
        Self {
            id: r.get(0),
            name: r.get(1),
            secret: r.get(2),
            enabled: r.get::<i64, _>(3) != 0,
            remark: r.get(4),
            config_revision: r.get(5),
            created_at: r.get(6),
            last_online_at: r.get(7),
            client_version: r.get(8),
            hostname: r.get(9),
            os: r.get(10),
            rate_limit: r.get(11),
            max_conns: r.get(12),
            max_services: r.get(13),
            flow_limit: r.get(14),
            public_ipv4: r.get(15),
            public_ipv6: r.get(16),
            intranet_ip: r.get(17),
            listen_ip: r.get(18),
            port_range: r.get(19),
            port_alloc_mode: r.get(20),
            allow_private_egress: r.get::<i64, _>(21) != 0,
            relay_enabled: r.get::<i64, _>(22) != 0,
            relay_listen_ip: r.get(23),
            relay_port: r.get::<i64, _>(24) as u16,
            relay_port_auto: r.get::<i64, _>(25) != 0,
            relay_protocol: r.get(26),
            relay_external_addr: r.get(27),
        }
    }
}

/// API Key 行结构:DB 层只做字段映射,不含任何鉴权/缓存逻辑。
#[derive(Clone)]
pub struct ApiKeyRow {
    pub id: String,
    pub name: String,
    pub prefix: String,
    pub key_hash: String,
    pub scopes: u32,
    pub enabled: bool,
    pub created_at: i64,
    pub created_by: String,
    pub last_used_at: Option<i64>,
    pub expires_at: Option<i64>,
}

impl ApiKeyRow {
    fn from_row(r: &SqliteRow) -> Self {
        Self {
            id: r.get(0),
            name: r.get(1),
            prefix: r.get(2),
            key_hash: r.get(3),
            scopes: r.get::<i64, _>(4) as u32,
            enabled: r.get::<i64, _>(5) != 0,
            created_at: r.get(6),
            created_by: r.get(7),
            last_used_at: r.get(8),
            expires_at: r.get(9),
        }
    }
}

#[derive(Debug, Clone)]
pub struct CertRow {
    pub id: i64,
    pub name: String,
    /// JSON 数组字符串。
    pub domains: String,
    pub cert_pem: String,
    pub key_pem: String,
    pub fingerprint: String,
    /// unix ms。
    pub not_after: i64,
    pub created_at: i64,
}

/// 证书写入参数(domains 为 JSON 数组字符串)。
pub struct CertUpdate {
    pub name: String,
    pub domains: String,
    pub cert_pem: String,
    pub key_pem: String,
    pub fingerprint: String,
    pub not_after: i64,
}

impl Db {
    pub async fn insert_cert(&self, c: &CertUpdate) -> Result<i64> {
        let r = sqlx::query(
            "INSERT INTO certs (name, domains, cert_pem, key_pem, fingerprint, not_after, created_at) VALUES (?1,?2,?3,?4,?5,?6,?7)",
        )
        .bind(&c.name)
        .bind(&c.domains)
        .bind(&c.cert_pem)
        .bind(&c.key_pem)
        .bind(&c.fingerprint)
        .bind(c.not_after)
        .bind(now_ms())
        .execute(&self.pool)
        .await?;
        Ok(r.last_insert_rowid())
    }

    /// R1:证书存在性(update_cert 前置校验;修前全表取回 PEM)。
    pub async fn cert_exists(&self, id: i64) -> Result<bool> {
        let r: Option<i64> = sqlx::query_scalar("SELECT id FROM certs WHERE id=?1")
            .bind(id)
            .fetch_optional(&self.pool)
            .await?;
        Ok(r.is_some())
    }

    pub async fn list_certs(&self) -> Result<Vec<CertRow>> {
        let rows = sqlx::query(
            "SELECT id, name, domains, cert_pem, key_pem, fingerprint, not_after, created_at FROM certs ORDER BY created_at",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .iter()
            .map(|r| CertRow {
                id: r.get(0),
                name: r.get(1),
                domains: r.get(2),
                cert_pem: r.get(3),
                key_pem: r.get(4),
                fingerprint: r.get(5),
                not_after: r.get(6),
                created_at: r.get(7),
            })
            .collect())
    }

    pub async fn update_cert(&self, id: i64, c: &CertUpdate) -> Result<()> {
        sqlx::query(
            "UPDATE certs SET name=?2, domains=?3, cert_pem=?4, key_pem=?5, fingerprint=?6, not_after=?7 WHERE id=?1",
        )
        .bind(id)
        .bind(&c.name)
        .bind(&c.domains)
        .bind(&c.cert_pem)
        .bind(&c.key_pem)
        .bind(&c.fingerprint)
        .bind(c.not_after)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn delete_cert(&self, id: i64) -> Result<()> {
        sqlx::query("DELETE FROM certs WHERE id=?1")
            .bind(id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    // ---------- direct_tunnels / direct_tunnel_nodes / direct_tunnel_forwards ----------

    async fn bump_clients_in_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        client_ids: &[String],
    ) -> Result<Vec<(String, i64)>> {
        let mut uniq: Vec<String> = client_ids.to_vec();
        uniq.sort();
        uniq.dedup();
        let mut out = Vec::with_capacity(uniq.len());
        for cid in uniq {
            sqlx::query("UPDATE clients SET config_revision = config_revision + 1 WHERE id = ?1")
                .bind(&cid)
                .execute(&mut **tx)
                .await?;
            if let Some(rev) =
                sqlx::query_scalar::<_, i64>("SELECT config_revision FROM clients WHERE id = ?1")
                    .bind(&cid)
                    .fetch_optional(&mut **tx)
                    .await?
            {
                out.push((cid, rev));
            }
        }
        Ok(out)
    }

    pub async fn create_direct_tunnel_with_nodes(
        &self,
        t: &NewDirectTunnel,
        nodes: &[NewDirectTunnelNode],
        bump_clients: &[String],
    ) -> Result<(i64, Vec<(String, i64)>)> {
        let now = now_ms();
        let mut tx = self.pool.begin().await?;
        let r = sqlx::query(
            "INSERT INTO direct_tunnels (name, enabled, protocol, ip_preference, use_compression, allow_private_targets, bandwidth_limit, runtime_status, runtime_message, remark, created_at, updated_at) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, '', ?9, ?10, ?10)",
        )
        .bind(&t.name)
        .bind(t.enabled as i64)
        .bind(&t.protocol)
        .bind(&t.ip_preference)
        .bind(t.use_compression as i64)
        .bind(t.allow_private_targets as i64)
        .bind(&t.bandwidth_limit)
        .bind(if t.enabled { "pending" } else { "stopped" })
        .bind(&t.remark)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        let tid = r.last_insert_rowid();
        for n in nodes {
            sqlx::query(
                "INSERT INTO direct_tunnel_nodes (tunnel_id, client_id, role, hop_index, listen_port, port_auto, connect_ip, protocol, strategy, auth_secret, auth_secret_old, auth_version, priority, connect_mode, resolved_connect_mode, use_shared_relay, reverse_use_shared_relay, created_at, updated_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?18)",
            )
            .bind(tid)
            .bind(&n.client_id)
            .bind(&n.role)
            .bind(n.hop_index)
            .bind(n.listen_port as i64)
            .bind(n.port_auto as i64)
            .bind(&n.connect_ip)
            .bind(&n.protocol)
            .bind(&n.strategy)
            .bind(&n.auth_secret)
            .bind(&n.auth_secret_old)
            .bind(n.auth_version.max(1))
            .bind(n.priority)
            .bind(&n.connect_mode)
            .bind(&n.resolved_connect_mode)
            .bind(n.use_shared_relay as i64)
            .bind(n.reverse_use_shared_relay as i64)
            .bind(now)
            .execute(&mut *tx)
            .await?;
        }
        let revs = Self::bump_clients_in_tx(&mut tx, bump_clients).await?;
        tx.commit().await?;
        Ok((tid, revs))
    }

    /// 原地 diff 更新隧道及节点集合：
    /// - 保留 `(client_id, role, hop_index)` 匹配的既有节点 `id`、`auth_secret`、`auth_secret_old`、`auth_version`、`created_at`
    ///   （确保下游中继监听与上游 PeerPool 零中断热更新，且不破坏 60s 轮换清理任务持有的 `node_id`）；
    /// - 仅删除已移除节点、仅插入新增节点；
    /// - 主表未命中（`rows_affected == 0`）时不推进 `config_revision`，返回 `(false, vec![])`。
    pub async fn update_direct_tunnel_with_nodes(
        &self,
        tunnel_id: i64,
        t: &NewDirectTunnel,
        nodes: &[NewDirectTunnelNode],
        bump_clients: &[String],
    ) -> Result<(bool, Vec<(String, i64)>)> {
        let now = now_ms();
        let mut tx = self.pool.begin().await?;
        let r = sqlx::query(
            "UPDATE direct_tunnels SET name=?2, enabled=?3, protocol=?4, ip_preference=?5, use_compression=?6, allow_private_targets=?7, bandwidth_limit=?8, runtime_status=?9, runtime_message='', remark=?10, updated_at=?11 WHERE id=?1",
        )
        .bind(tunnel_id)
        .bind(&t.name)
        .bind(t.enabled as i64)
        .bind(&t.protocol)
        .bind(&t.ip_preference)
        .bind(t.use_compression as i64)
        .bind(t.allow_private_targets as i64)
        .bind(&t.bandwidth_limit)
        .bind(if t.enabled { "pending" } else { "stopped" })
        .bind(&t.remark)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        if r.rows_affected() == 0 {
            tx.rollback().await?;
            return Ok((false, Vec::new()));
        }

        // 读取既有节点做集合 diff（按语义键 (client_id, role, hop_index)）
        let existing_rows = sqlx::query(
            "SELECT id, client_id, role, hop_index, auth_secret FROM direct_tunnel_nodes WHERE tunnel_id = ?1",
        )
        .bind(tunnel_id)
        .fetch_all(&mut *tx)
        .await?;
        let mut existing: std::collections::HashMap<(String, String, i64), (i64, String)> =
            std::collections::HashMap::with_capacity(existing_rows.len());
        for er in existing_rows {
            existing.insert((er.get(1), er.get(2), er.get(3)), (er.get(0), er.get(4)));
        }

        let desired_keys: std::collections::HashSet<(String, String, i64)> = nodes
            .iter()
            .map(|n| (n.client_id.clone(), n.role.clone(), n.hop_index))
            .collect();

        // 1. 删除已移除节点
        for (k, (old_id, _)) in &existing {
            if !desired_keys.contains(k) {
                sqlx::query("DELETE FROM direct_tunnel_nodes WHERE id = ?1")
                    .bind(old_id)
                    .execute(&mut *tx)
                    .await?;
            }
        }

        // 2. 保留节点原地 UPDATE（稳定 id / auth_secret / auth_version），新增节点 INSERT
        for n in nodes {
            let key = (n.client_id.clone(), n.role.clone(), n.hop_index);
            if let Some((old_id, old_secret)) = existing.get(&key) {
                // 若既有节点原本无密钥且新角色需要密钥，则补齐新密钥；否则保留现有密钥及轮换状态
                let secret_to_keep = if old_secret.is_empty() && !n.auth_secret.is_empty() {
                    &n.auth_secret
                } else {
                    old_secret
                };
                sqlx::query(
                    "UPDATE direct_tunnel_nodes \
                     SET listen_port=?2, port_auto=?3, connect_ip=?4, protocol=?5, strategy=?6, auth_secret=?7, priority=?8, connect_mode=?9, resolved_connect_mode=?10, use_shared_relay=?11, reverse_use_shared_relay=?12, updated_at=?13 \
                     WHERE id=?1",
                )
                .bind(old_id)
                .bind(n.listen_port as i64)
                .bind(n.port_auto as i64)
                .bind(&n.connect_ip)
                .bind(&n.protocol)
                .bind(&n.strategy)
                .bind(secret_to_keep)
                .bind(n.priority)
                .bind(&n.connect_mode)
                .bind(&n.resolved_connect_mode)
                .bind(n.use_shared_relay as i64)
                .bind(n.reverse_use_shared_relay as i64)
                .bind(now)
                .execute(&mut *tx)
                .await?;
            } else {
                sqlx::query(
                    "INSERT INTO direct_tunnel_nodes (tunnel_id, client_id, role, hop_index, listen_port, port_auto, connect_ip, protocol, strategy, auth_secret, auth_secret_old, auth_version, priority, connect_mode, resolved_connect_mode, use_shared_relay, reverse_use_shared_relay, created_at, updated_at) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?18)",
                )
                .bind(tunnel_id)
                .bind(&n.client_id)
                .bind(&n.role)
                .bind(n.hop_index)
                .bind(n.listen_port as i64)
                .bind(n.port_auto as i64)
                .bind(&n.connect_ip)
                .bind(&n.protocol)
                .bind(&n.strategy)
                .bind(&n.auth_secret)
                .bind(&n.auth_secret_old)
                .bind(n.auth_version.max(1))
                .bind(n.priority)
                .bind(&n.connect_mode)
                .bind(&n.resolved_connect_mode)
                .bind(n.use_shared_relay as i64)
                .bind(n.reverse_use_shared_relay as i64)
                .bind(now)
                .execute(&mut *tx)
                .await?;
            }
        }
        // 3. 事务内联动清理该隧道下所有转发规则中已不属于新 exit 集合的 preferred_exit_client_ids
        let desired_exits: std::collections::HashSet<&str> = nodes
            .iter()
            .filter(|n| n.role == "exit")
            .map(|n| n.client_id.as_str())
            .collect();
        let fwd_rows = sqlx::query(
            "SELECT id, preferred_exit_client_ids FROM direct_tunnel_forwards WHERE tunnel_id = ?1",
        )
        .bind(tunnel_id)
        .fetch_all(&mut *tx)
        .await?;
        for fr in fwd_rows {
            let fid: i64 = fr.get(0);
            let raw_pref: String = fr.get(1);
            let (filtered, needs_update) = match serde_json::from_str::<Vec<String>>(&raw_pref) {
                Ok(cur_pref) => {
                    if cur_pref.is_empty() {
                        continue;
                    }
                    let next: Vec<String> = cur_pref
                        .iter()
                        .filter(|cid| desired_exits.contains(cid.as_str()))
                        .cloned()
                        .collect();
                    let changed = next.len() != cur_pref.len();
                    (next, changed)
                }
                Err(e) => {
                    tracing::warn!(
                        tunnel_id,
                        forward_id = fid,
                        error = %e,
                        "corrupted preferred_exit_client_ids JSON in direct_tunnel_forwards; repairing to []"
                    );
                    (Vec::new(), true)
                }
            };
            if needs_update {
                let next_json = serde_json::to_string(&filtered)?;
                sqlx::query(
                    "UPDATE direct_tunnel_forwards SET preferred_exit_client_ids = ?2, updated_at = ?3 WHERE id = ?1",
                )
                .bind(fid)
                .bind(&next_json)
                .bind(now)
                .execute(&mut *tx)
                .await?;
            }
        }
        let revs = Self::bump_clients_in_tx(&mut tx, bump_clients).await?;
        tx.commit().await?;
        Ok((true, revs))
    }

    pub async fn get_direct_tunnel(&self, id: i64) -> Result<Option<DirectTunnelRow>> {
        let row = sqlx::query(
            "SELECT id, name, enabled, protocol, ip_preference, use_compression, allow_private_targets, bandwidth_limit, runtime_status, runtime_message, remark, created_at, updated_at \
             FROM direct_tunnels WHERE id = ?1",
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map(|r| DirectTunnelRow::from_row(&r)))
    }

    pub async fn list_direct_tunnels(&self) -> Result<Vec<DirectTunnelRow>> {
        let rows = sqlx::query(
            "SELECT id, name, enabled, protocol, ip_preference, use_compression, allow_private_targets, bandwidth_limit, runtime_status, runtime_message, remark, created_at, updated_at \
             FROM direct_tunnels ORDER BY created_at, id",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.iter().map(DirectTunnelRow::from_row).collect())
    }

    pub async fn list_direct_tunnel_nodes(
        &self,
        tunnel_id: i64,
    ) -> Result<Vec<DirectTunnelNodeRow>> {
        let rows = sqlx::query(
            "SELECT id, tunnel_id, client_id, role, hop_index, listen_port, port_auto, connect_ip, protocol, strategy, auth_secret, auth_secret_old, auth_version, priority, created_at, updated_at, connect_mode, resolved_connect_mode, use_shared_relay, reverse_use_shared_relay \
             FROM direct_tunnel_nodes WHERE tunnel_id = ?1 ORDER BY hop_index, priority, id",
        )
        .bind(tunnel_id)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.iter().map(DirectTunnelNodeRow::from_row).collect())
    }

    pub async fn list_all_direct_tunnel_nodes(&self) -> Result<Vec<DirectTunnelNodeRow>> {
        let rows = sqlx::query(
            "SELECT id, tunnel_id, client_id, role, hop_index, listen_port, port_auto, connect_ip, protocol, strategy, auth_secret, auth_secret_old, auth_version, priority, created_at, updated_at, connect_mode, resolved_connect_mode, use_shared_relay, reverse_use_shared_relay \
             FROM direct_tunnel_nodes ORDER BY tunnel_id, hop_index, priority, id",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.iter().map(DirectTunnelNodeRow::from_row).collect())
    }

    pub async fn list_direct_tunnel_nodes_for_client(
        &self,
        client_id: &str,
    ) -> Result<Vec<DirectTunnelNodeRow>> {
        let rows = sqlx::query(
            "SELECT id, tunnel_id, client_id, role, hop_index, listen_port, port_auto, connect_ip, protocol, strategy, auth_secret, auth_secret_old, auth_version, priority, created_at, updated_at, connect_mode, resolved_connect_mode, use_shared_relay, reverse_use_shared_relay \
             FROM direct_tunnel_nodes WHERE client_id = ?1 ORDER BY tunnel_id, hop_index, priority, id",
        )
        .bind(client_id)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.iter().map(DirectTunnelNodeRow::from_row).collect())
    }

    pub async fn count_client_tunnel_refs(&self, client_id: &str) -> Result<i64> {
        let cnt: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM direct_tunnel_nodes WHERE client_id = ?1")
                .bind(client_id)
                .fetch_one(&self.pool)
                .await?;
        Ok(cnt)
    }

    pub async fn set_direct_tunnel_enabled(
        &self,
        id: i64,
        enabled: bool,
        bump_clients: &[String],
    ) -> Result<(bool, Vec<(String, i64)>)> {
        let now = now_ms();
        let mut tx = self.pool.begin().await?;
        let r = sqlx::query(
            "UPDATE direct_tunnels SET enabled=?2, runtime_status=?3, runtime_message='', updated_at=?4 WHERE id=?1",
        )
        .bind(id)
        .bind(enabled as i64)
        .bind(if enabled { "pending" } else { "stopped" })
        .bind(now)
        .execute(&mut *tx)
        .await?;
        if r.rows_affected() == 0 {
            tx.rollback().await?;
            return Ok((false, Vec::new()));
        }
        let revs = Self::bump_clients_in_tx(&mut tx, bump_clients).await?;
        tx.commit().await?;
        Ok((true, revs))
    }

    pub async fn delete_direct_tunnel(
        &self,
        id: i64,
        bump_clients: &[String],
    ) -> Result<(bool, Vec<(String, i64)>)> {
        let mut tx = self.pool.begin().await?;
        let r = sqlx::query("DELETE FROM direct_tunnels WHERE id = ?1")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        let deleted = r.rows_affected() > 0;
        let revs = if deleted {
            Self::bump_clients_in_tx(&mut tx, bump_clients).await?
        } else {
            Vec::new()
        };
        tx.commit().await?;
        Ok((deleted, revs))
    }

    pub async fn update_direct_tunnel_runtime(
        &self,
        id: i64,
        status: &str,
        message: &str,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE direct_tunnels SET runtime_status=?2, runtime_message=?3, updated_at=?4 WHERE id=?1",
        )
        .bind(id)
        .bind(status)
        .bind(message)
        .bind(now_ms())
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// 零中断凭据轮换：将旧 `auth_secret` 移入 `auth_secret_old`，写入新密钥并递增 `auth_version`。
    /// 使用 `UPDATE ... WHERE id = ?1 AND tunnel_id = ?4 RETURNING auth_version`，确保跨隧道 `node_id` 绝不会被误更新或回传版本号。
    pub async fn rotate_direct_tunnel_secrets(
        &self,
        tunnel_id: i64,
        new_secrets: &[(i64, String)],
        bump_clients: &[String],
    ) -> Result<(Vec<(i64, i64)>, Vec<(String, i64)>)> {
        let now = now_ms();
        let mut tx = self.pool.begin().await?;
        let mut versions = Vec::with_capacity(new_secrets.len());
        for (node_id, new_secret) in new_secrets {
            if let Some(ver) = sqlx::query_scalar::<_, i64>(
                "UPDATE direct_tunnel_nodes \
                 SET auth_secret_old = auth_secret, auth_secret = ?2, auth_version = auth_version + 1, updated_at = ?3 \
                 WHERE id = ?1 AND tunnel_id = ?4 \
                 RETURNING auth_version",
            )
            .bind(node_id)
            .bind(new_secret)
            .bind(now)
            .bind(tunnel_id)
            .fetch_optional(&mut *tx)
            .await?
            {
                versions.push((*node_id, ver));
            }
        }
        let revs = if versions.is_empty() {
            Vec::new()
        } else {
            Self::bump_clients_in_tx(&mut tx, bump_clients).await?
        };
        tx.commit().await?;
        Ok((versions, revs))
    }

    /// 条件清空 `auth_secret_old`：仅当 `auth_version == target_auth_version` 时生效，
    /// 防止 60s 内再次轮换被前一次延迟任务误清过渡窗。
    pub async fn clear_node_old_secret_if_version(
        &self,
        node_id: i64,
        target_auth_version: i64,
    ) -> Result<bool> {
        let r = sqlx::query(
            "UPDATE direct_tunnel_nodes SET auth_secret_old = '', updated_at = ?3 \
             WHERE id = ?1 AND auth_version = ?2 AND auth_secret_old != ''",
        )
        .bind(node_id)
        .bind(target_auth_version)
        .bind(now_ms())
        .execute(&self.pool)
        .await?;
        Ok(r.rows_affected() > 0)
    }

    pub async fn create_direct_forward(
        &self,
        f: &NewDirectTunnelForward,
        bump_clients: &[String],
    ) -> Result<(i64, Vec<(String, i64)>)> {
        let now = now_ms();
        let addrs_json = serde_json::to_string(&f.remote_addrs)?;
        let pref_exits_json = serde_json::to_string(&f.preferred_exit_client_ids)?;
        let mut tx = self.pool.begin().await?;
        let r = sqlx::query(
            "INSERT INTO direct_tunnel_forwards (tunnel_id, name, enabled, protocol, listen_ip, listen_port, port_auto, remote_addrs, target_strategy, proxy_proto_in, proxy_proto_out, bandwidth_limit, max_conns, bytes_in, bytes_out, runtime_status, runtime_message, remark, created_at, updated_at, preferred_exit_client_ids) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, 0, 0, \
             CASE WHEN ?3 = 1 AND EXISTS(SELECT 1 FROM direct_tunnels WHERE id = ?1 AND enabled = 1) THEN 'pending' ELSE 'stopped' END, \
             '', ?14, ?15, ?15, ?16)",
        )
        .bind(f.tunnel_id)
        .bind(&f.name)
        .bind(f.enabled as i64)
        .bind(&f.protocol)
        .bind(&f.listen_ip)
        .bind(f.listen_port as i64)
        .bind(f.port_auto as i64)
        .bind(&addrs_json)
        .bind(&f.target_strategy)
        .bind(&f.proxy_proto_in)
        .bind(&f.proxy_proto_out)
        .bind(&f.bandwidth_limit)
        .bind(f.max_conns as i64)
        .bind(&f.remark)
        .bind(now)
        .bind(&pref_exits_json)
        .execute(&mut *tx)
        .await?;
        let fid = r.last_insert_rowid();
        let revs = Self::bump_clients_in_tx(&mut tx, bump_clients).await?;
        tx.commit().await?;
        Ok((fid, revs))
    }

    pub async fn update_direct_forward(
        &self,
        id: i64,
        f: &NewDirectTunnelForward,
        bump_clients: &[String],
    ) -> Result<(bool, Vec<(String, i64)>)> {
        let now = now_ms();
        let addrs_json = serde_json::to_string(&f.remote_addrs)?;
        let pref_exits_json = serde_json::to_string(&f.preferred_exit_client_ids)?;
        let mut tx = self.pool.begin().await?;
        let r = sqlx::query(
            "UPDATE direct_tunnel_forwards SET tunnel_id=?2, name=?3, enabled=?4, protocol=?5, listen_ip=?6, listen_port=?7, port_auto=?8, remote_addrs=?9, target_strategy=?10, proxy_proto_in=?11, proxy_proto_out=?12, bandwidth_limit=?13, max_conns=?14, \
             runtime_status=CASE WHEN ?4 = 1 AND EXISTS(SELECT 1 FROM direct_tunnels WHERE id = ?2 AND enabled = 1) THEN 'pending' ELSE 'stopped' END, \
             runtime_message='', remark=?15, updated_at=?16, preferred_exit_client_ids=?17 WHERE id=?1",
        )
        .bind(id)
        .bind(f.tunnel_id)
        .bind(&f.name)
        .bind(f.enabled as i64)
        .bind(&f.protocol)
        .bind(&f.listen_ip)
        .bind(f.listen_port as i64)
        .bind(f.port_auto as i64)
        .bind(&addrs_json)
        .bind(&f.target_strategy)
        .bind(&f.proxy_proto_in)
        .bind(&f.proxy_proto_out)
        .bind(&f.bandwidth_limit)
        .bind(f.max_conns as i64)
        .bind(&f.remark)
        .bind(now)
        .bind(&pref_exits_json)
        .execute(&mut *tx)
        .await?;
        if r.rows_affected() == 0 {
            tx.rollback().await?;
            return Ok((false, Vec::new()));
        }
        let revs = Self::bump_clients_in_tx(&mut tx, bump_clients).await?;
        tx.commit().await?;
        Ok((true, revs))
    }

    pub async fn get_direct_forward(&self, id: i64) -> Result<Option<DirectTunnelForwardRow>> {
        let row = sqlx::query(
            "SELECT id, tunnel_id, name, enabled, protocol, listen_ip, listen_port, port_auto, remote_addrs, target_strategy, proxy_proto_in, proxy_proto_out, bandwidth_limit, max_conns, bytes_in, bytes_out, runtime_status, runtime_message, remark, created_at, updated_at, preferred_exit_client_ids \
             FROM direct_tunnel_forwards WHERE id = ?1",
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map(|r| DirectTunnelForwardRow::from_row(&r)))
    }

    pub async fn list_direct_forwards(
        &self,
        tunnel_id: Option<i64>,
    ) -> Result<Vec<DirectTunnelForwardRow>> {
        let rows = if let Some(tid) = tunnel_id {
            sqlx::query(
                "SELECT id, tunnel_id, name, enabled, protocol, listen_ip, listen_port, port_auto, remote_addrs, target_strategy, proxy_proto_in, proxy_proto_out, bandwidth_limit, max_conns, bytes_in, bytes_out, runtime_status, runtime_message, remark, created_at, updated_at, preferred_exit_client_ids \
                 FROM direct_tunnel_forwards WHERE tunnel_id = ?1 ORDER BY created_at, id",
            )
            .bind(tid)
            .fetch_all(&self.pool)
            .await?
        } else {
            sqlx::query(
                "SELECT id, tunnel_id, name, enabled, protocol, listen_ip, listen_port, port_auto, remote_addrs, target_strategy, proxy_proto_in, proxy_proto_out, bandwidth_limit, max_conns, bytes_in, bytes_out, runtime_status, runtime_message, remark, created_at, updated_at, preferred_exit_client_ids \
                 FROM direct_tunnel_forwards ORDER BY created_at, id",
            )
            .fetch_all(&self.pool)
            .await?
        };
        Ok(rows.iter().map(DirectTunnelForwardRow::from_row).collect())
    }

    pub async fn set_direct_forward_enabled(
        &self,
        id: i64,
        enabled: bool,
        bump_clients: &[String],
    ) -> Result<(bool, Vec<(String, i64)>)> {
        let now = now_ms();
        let mut tx = self.pool.begin().await?;
        let r = sqlx::query(
            "UPDATE direct_tunnel_forwards SET enabled=?2, \
             runtime_status=CASE WHEN ?2 = 1 AND EXISTS(SELECT 1 FROM direct_tunnels WHERE id = direct_tunnel_forwards.tunnel_id AND enabled = 1) THEN 'pending' ELSE 'stopped' END, \
             runtime_message='', updated_at=?3 WHERE id=?1",
        )
        .bind(id)
        .bind(enabled as i64)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        if r.rows_affected() == 0 {
            tx.rollback().await?;
            return Ok((false, Vec::new()));
        }
        let revs = Self::bump_clients_in_tx(&mut tx, bump_clients).await?;
        tx.commit().await?;
        Ok((true, revs))
    }

    pub async fn update_direct_forward_port(
        &self,
        id: i64,
        listen_port: u16,
        port_auto: bool,
        bump_clients: &[String],
    ) -> Result<(bool, Vec<(String, i64)>)> {
        let now = now_ms();
        let mut tx = self.pool.begin().await?;
        let r = sqlx::query(
            "UPDATE direct_tunnel_forwards SET listen_port=?2, port_auto=?3, \
             runtime_status=CASE WHEN enabled = 1 AND EXISTS(SELECT 1 FROM direct_tunnels WHERE id = direct_tunnel_forwards.tunnel_id AND enabled = 1) THEN 'pending' ELSE 'stopped' END, \
             runtime_message='', updated_at=?4 WHERE id=?1",
        )
        .bind(id)
        .bind(listen_port as i64)
        .bind(port_auto as i64)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        if r.rows_affected() == 0 {
            tx.rollback().await?;
            return Ok((false, Vec::new()));
        }
        let revs = Self::bump_clients_in_tx(&mut tx, bump_clients).await?;
        tx.commit().await?;
        Ok((true, revs))
    }

    pub async fn delete_direct_forward(
        &self,
        id: i64,
        bump_clients: &[String],
    ) -> Result<(bool, Vec<(String, i64)>)> {
        let mut tx = self.pool.begin().await?;
        let r = sqlx::query("DELETE FROM direct_tunnel_forwards WHERE id = ?1")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        let deleted = r.rows_affected() > 0;
        let revs = if deleted {
            Self::bump_clients_in_tx(&mut tx, bump_clients).await?
        } else {
            Vec::new()
        };
        tx.commit().await?;
        Ok((deleted, revs))
    }

    pub async fn update_direct_forward_runtime(
        &self,
        id: i64,
        status: &str,
        message: &str,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE direct_tunnel_forwards SET runtime_status=?2, runtime_message=?3, updated_at=?4 WHERE id=?1",
        )
        .bind(id)
        .bind(status)
        .bind(message)
        .bind(now_ms())
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// 流量增量饱和累加（封顶 `i64::MAX`，杜绝 SQLite 有符号 INTEGER 溢出变负）。
    pub async fn add_direct_forward_traffic_saturated(
        &self,
        id: i64,
        delta_in: u64,
        delta_out: u64,
    ) -> Result<()> {
        let di = delta_in.min(i64::MAX as u64) as i64;
        let do_ = delta_out.min(i64::MAX as u64) as i64;
        if di == 0 && do_ == 0 {
            return Ok(());
        }
        sqlx::query(
            "UPDATE direct_tunnel_forwards SET \
             bytes_in = CASE WHEN bytes_in > 9223372036854775807 - ?2 THEN 9223372036854775807 ELSE bytes_in + ?2 END, \
             bytes_out = CASE WHEN bytes_out > 9223372036854775807 - ?3 THEN 9223372036854775807 ELSE bytes_out + ?3 END \
             WHERE id = ?1",
        )
        .bind(id)
        .bind(di)
        .bind(do_)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn reset_direct_forward_traffic(&self, id: i64) -> Result<bool> {
        let r = sqlx::query(
            "UPDATE direct_tunnel_forwards SET bytes_in = 0, bytes_out = 0, updated_at = ?2 WHERE id = ?1",
        )
        .bind(id)
        .bind(now_ms())
        .execute(&self.pool)
        .await?;
        Ok(r.rows_affected() > 0)
    }

    /// 跨表查询某客户端节点当前已被占用的全部监听端口（在单事务快照内执行，保证 4 表读取一致）：
    /// 1. 该节点作为 `entry` 参与的隧道下的 `direct_tunnel_forwards`（由 `exclude_tunnel_forwards_of` 独立控制，编辑隧道分配 `entry` 反向口时不排除本隧道既有转发）；
    /// 2. 该节点作为正向/反向独享监听方的 `direct_tunnel_nodes.listen_port`（按实际监听协议计算 L4）；
    /// 3. 该节点开启的节点级共享中继口（`clients.relay_enabled = 1 AND relay_port > 0`）；
    /// 4. 该节点上的 `visitors.bind_port`。
    pub async fn list_client_occupied_ports(
        &self,
        client_id: &str,
        exclude_tunnel_nodes_of: Option<i64>,
        exclude_forward_id: Option<i64>,
        exclude_visitor_id: Option<i64>,
    ) -> Result<Vec<OccupiedPort>> {
        self.list_client_occupied_ports_ex(
            client_id,
            exclude_tunnel_nodes_of,
            exclude_tunnel_nodes_of,
            exclude_forward_id,
            exclude_visitor_id,
            false,
        )
        .await
    }

    /// 细粒度跨表端口占用查询（支持独立控制排除隧道节点口、排除隧道转发口、排除本节点共享中继口）。
    pub async fn list_client_occupied_ports_ex(
        &self,
        client_id: &str,
        exclude_tunnel_nodes_of: Option<i64>,
        exclude_tunnel_forwards_of: Option<i64>,
        exclude_forward_id: Option<i64>,
        exclude_visitor_id: Option<i64>,
        exclude_client_relay: bool,
    ) -> Result<Vec<OccupiedPort>> {
        let mut tx = self.pool.begin().await?;
        let out = Self::list_client_occupied_ports_conn(
            &mut tx,
            client_id,
            exclude_tunnel_nodes_of,
            exclude_tunnel_forwards_of,
            exclude_forward_id,
            exclude_visitor_id,
            exclude_client_relay,
        )
        .await?;
        tx.commit().await?;
        Ok(out)
    }

    /// 供写事务内部原子复用的跨表端口占用查询。
    pub async fn list_client_occupied_ports_conn(
        conn: &mut sqlx::SqliteConnection,
        client_id: &str,
        exclude_tunnel_nodes_of: Option<i64>,
        exclude_tunnel_forwards_of: Option<i64>,
        exclude_forward_id: Option<i64>,
        exclude_visitor_id: Option<i64>,
        exclude_client_relay: bool,
    ) -> Result<Vec<OccupiedPort>> {
        let mut out = Vec::new();
        let cli_row = sqlx::query(
            "SELECT listen_ip, relay_enabled, relay_listen_ip, relay_port, relay_protocol FROM clients WHERE id = ?1",
        )
        .bind(client_id)
        .fetch_optional(&mut *conn)
        .await?;
        let (default_listen_ip, relay_enabled, relay_listen_ip, relay_port, relay_protocol) =
            if let Some(r) = cli_row {
                let lip: String = r.get(0);
                let eff_lip = if lip.trim().is_empty() {
                    "0.0.0.0".to_string()
                } else {
                    lip.trim().to_string()
                };
                (
                    eff_lip,
                    r.get::<i64, _>(1) != 0,
                    r.get::<String, _>(2),
                    r.get::<i64, _>(3) as u16,
                    r.get::<String, _>(4),
                )
            } else {
                (
                    "0.0.0.0".to_string(),
                    false,
                    String::new(),
                    0u16,
                    "tls".to_string(),
                )
            };

        // 0. 节点级共享中继口占用（bind_ip 优先 relay_listen_ip，为空回落 clients.listen_ip -> 0.0.0.0）
        if !exclude_client_relay && relay_enabled && relay_port > 0 {
            let bind_ip = if relay_listen_ip.trim().is_empty() {
                default_listen_ip.clone()
            } else {
                relay_listen_ip.trim().to_string()
            };
            let l4 = rh_protocol::TunnelTransport::parse(&relay_protocol)
                .map(|p| p.l4_proto())
                .unwrap_or("tcp");
            out.push(OccupiedPort {
                proto: l4.into(),
                bind_ip,
                port: relay_port,
                source: format!("node_relay:{client_id}"),
            });
        }

        // 1. 入口转发规则占用（DISTINCT 避免重复；由 exclude_tunnel_forwards_of 独立控制）
        let fwd_rows = sqlx::query(
            "SELECT DISTINCT f.id, f.tunnel_id, f.name, f.protocol, f.listen_ip, f.listen_port \
             FROM direct_tunnel_forwards f \
             INNER JOIN direct_tunnel_nodes n ON n.tunnel_id = f.tunnel_id \
             WHERE n.client_id = ?1 AND n.role = 'entry'",
        )
        .bind(client_id)
        .fetch_all(&mut *conn)
        .await?;
        for r in fwd_rows {
            let fid: i64 = r.get(0);
            let tid: i64 = r.get(1);
            if exclude_forward_id == Some(fid) || exclude_tunnel_forwards_of == Some(tid) {
                continue;
            }
            let name: String = r.get(2);
            let proto: String = r.get(3);
            let lip: String = r.get(4);
            let port = r.get::<i64, _>(5) as u16;
            let bind_ip = if lip.trim().is_empty() {
                default_listen_ip.clone()
            } else {
                lip
            };
            if proto == "tcp" || proto == "tcp+udp" {
                out.push(OccupiedPort {
                    proto: "tcp".into(),
                    bind_ip: bind_ip.clone(),
                    port,
                    source: format!("forward:{fid}({name})"),
                });
            }
            if proto == "udp" || proto == "tcp+udp" {
                out.push(OccupiedPort {
                    proto: "udp".into(),
                    bind_ip,
                    port,
                    source: format!("forward:{fid}({name})"),
                });
            }
        }

        // 2. 隧道节点独享中继监听端口占用（正向按本行协议推导 L4；反向按 hop_index+1 反向节点协议推导 L4）
        let node_rows = sqlx::query(
            "SELECT n.id, n.tunnel_id, n.role, n.listen_port, \
                    CASE WHEN n.protocol != '' THEN n.protocol ELSE t.protocol END AS fwd_proto, \
                    n.resolved_connect_mode, n.use_shared_relay, n.reverse_use_shared_relay, \
                    (SELECT CASE WHEN d.protocol != '' THEN d.protocol ELSE t.protocol END \
                     FROM direct_tunnel_nodes d \
                     WHERE d.tunnel_id = n.tunnel_id AND d.hop_index = n.hop_index + 1 AND d.resolved_connect_mode = 'reverse' \
                     LIMIT 1) AS rev_proto \
             FROM direct_tunnel_nodes n \
             INNER JOIN direct_tunnels t ON t.id = n.tunnel_id \
             WHERE n.client_id = ?1 AND n.listen_port > 0",
        )
        .bind(client_id)
        .fetch_all(&mut *conn)
        .await?;
        for r in node_rows {
            let nid: i64 = r.get(0);
            let tid: i64 = r.get(1);
            if exclude_tunnel_nodes_of == Some(tid) {
                continue;
            }
            let role: String = r.get(2);
            let port = r.get::<i64, _>(3) as u16;
            let fwd_proto: String = r.get(4);
            let resolved_mode: String = r.get(5);
            let use_shared: bool = r.get::<i64, _>(6) != 0;
            let rev_use_shared: bool = r.get::<i64, _>(7) != 0;
            let rev_proto: Option<String> = r.get(8);

            let mut pushed_l4: Option<&'static str> = None;
            if (role == "middle" || role == "exit") && resolved_mode == "forward" && !use_shared {
                let l4 = rh_protocol::TunnelTransport::parse(&fwd_proto)
                    .map(|p| p.l4_proto())
                    .unwrap_or("tcp");
                pushed_l4 = Some(l4);
                out.push(OccupiedPort {
                    proto: l4.into(),
                    bind_ip: default_listen_ip.clone(),
                    port,
                    source: format!("relay:{nid}(tunnel={tid},{role})"),
                });
            }
            if let Some(rp) = rev_proto {
                if !rev_use_shared {
                    let l4 = rh_protocol::TunnelTransport::parse(&rp)
                        .map(|p| p.l4_proto())
                        .unwrap_or("tcp");
                    if pushed_l4 != Some(l4) {
                        out.push(OccupiedPort {
                            proto: l4.into(),
                            bind_ip: default_listen_ip.clone(),
                            port,
                            source: format!("reverse_relay:{nid}(tunnel={tid},{role})"),
                        });
                    }
                }
            }
        }

        // 3. Visitor 本地端口占用
        let vis_rows = sqlx::query(
            "SELECT id, name, kind, bind_addr, bind_port FROM visitors WHERE client_id = ?1 AND bind_port > 0",
        )
        .bind(client_id)
        .fetch_all(&mut *conn)
        .await?;
        for r in vis_rows {
            let vid: i64 = r.get(0);
            if exclude_visitor_id == Some(vid) {
                continue;
            }
            let name: String = r.get(1);
            let kind: String = r.get(2);
            let bind_ip: String = r.get(3);
            let port = r.get::<i64, _>(4) as u16;
            let l4 = if kind == "sudp" { "udp" } else { "tcp" };
            out.push(OccupiedPort {
                proto: l4.into(),
                bind_ip,
                port,
                source: format!("visitor:{vid}({name})"),
            });
        }

        Ok(out)
    }
}

#[derive(Debug, Clone)]
pub struct OccupiedPort {
    pub proto: String,
    pub bind_ip: String,
    pub port: u16,
    pub source: String,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct DirectTunnelRow {
    pub id: i64,
    pub name: String,
    pub enabled: bool,
    pub protocol: String,
    pub ip_preference: String,
    pub use_compression: bool,
    pub allow_private_targets: bool,
    pub bandwidth_limit: String,
    pub runtime_status: String,
    pub runtime_message: String,
    pub remark: String,
    pub created_at: i64,
    pub updated_at: i64,
}

impl DirectTunnelRow {
    fn from_row(r: &SqliteRow) -> Self {
        Self {
            id: r.get(0),
            name: r.get(1),
            enabled: r.get::<i64, _>(2) != 0,
            protocol: r.get(3),
            ip_preference: r.get(4),
            use_compression: r.get::<i64, _>(5) != 0,
            allow_private_targets: r.get::<i64, _>(6) != 0,
            bandwidth_limit: r.get(7),
            runtime_status: r.get(8),
            runtime_message: r.get(9),
            remark: r.get(10),
            created_at: r.get(11),
            updated_at: r.get(12),
        }
    }
}

#[derive(Clone)]
pub struct DirectTunnelNodeRow {
    pub id: i64,
    pub tunnel_id: i64,
    pub client_id: String,
    pub role: String,
    pub hop_index: i64,
    pub listen_port: u16,
    pub port_auto: bool,
    pub connect_ip: String,
    pub protocol: String,
    pub strategy: String,
    pub auth_secret: String,
    pub auth_secret_old: String,
    pub auth_version: i64,
    pub priority: i64,
    pub connect_mode: String,
    pub resolved_connect_mode: String,
    pub use_shared_relay: bool,
    pub reverse_use_shared_relay: bool,
    pub created_at: i64,
    pub updated_at: i64,
}

impl std::fmt::Debug for DirectTunnelNodeRow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DirectTunnelNodeRow")
            .field("id", &self.id)
            .field("tunnel_id", &self.tunnel_id)
            .field("client_id", &self.client_id)
            .field("role", &self.role)
            .field("hop_index", &self.hop_index)
            .field("listen_port", &self.listen_port)
            .field("port_auto", &self.port_auto)
            .field("connect_ip", &self.connect_ip)
            .field("protocol", &self.protocol)
            .field("strategy", &self.strategy)
            .field(
                "auth_secret",
                &if self.auth_secret.is_empty() {
                    ""
                } else {
                    "[REDACTED]"
                },
            )
            .field(
                "auth_secret_old",
                &if self.auth_secret_old.is_empty() {
                    ""
                } else {
                    "[REDACTED]"
                },
            )
            .field("auth_version", &self.auth_version)
            .field("priority", &self.priority)
            .field("connect_mode", &self.connect_mode)
            .field("resolved_connect_mode", &self.resolved_connect_mode)
            .field("use_shared_relay", &self.use_shared_relay)
            .field("reverse_use_shared_relay", &self.reverse_use_shared_relay)
            .field("created_at", &self.created_at)
            .field("updated_at", &self.updated_at)
            .finish()
    }
}

impl DirectTunnelNodeRow {
    fn from_row(r: &SqliteRow) -> Self {
        Self {
            id: r.get(0),
            tunnel_id: r.get(1),
            client_id: r.get(2),
            role: r.get(3),
            hop_index: r.get(4),
            listen_port: r.get::<i64, _>(5) as u16,
            port_auto: r.get::<i64, _>(6) != 0,
            connect_ip: r.get(7),
            protocol: r.get(8),
            strategy: r.get(9),
            auth_secret: r.get(10),
            auth_secret_old: r.get(11),
            auth_version: r.get(12),
            priority: r.get(13),
            created_at: r.get(14),
            updated_at: r.get(15),
            connect_mode: r.get(16),
            resolved_connect_mode: r.get(17),
            use_shared_relay: r.get::<i64, _>(18) != 0,
            reverse_use_shared_relay: r.get::<i64, _>(19) != 0,
        }
    }
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct DirectTunnelForwardRow {
    pub id: i64,
    pub tunnel_id: i64,
    pub name: String,
    pub enabled: bool,
    pub protocol: String,
    pub listen_ip: String,
    pub listen_port: u16,
    pub port_auto: bool,
    pub remote_addrs: Vec<String>,
    pub target_strategy: String,
    pub proxy_proto_in: String,
    pub proxy_proto_out: String,
    pub bandwidth_limit: String,
    pub max_conns: u32,
    pub bytes_in: i64,
    pub bytes_out: i64,
    pub runtime_status: String,
    pub runtime_message: String,
    pub remark: String,
    pub created_at: i64,
    pub updated_at: i64,
    pub preferred_exit_client_ids: Vec<String>,
}

impl DirectTunnelForwardRow {
    fn from_row(r: &SqliteRow) -> Self {
        let id: i64 = r.get(0);
        let raw_addrs: String = r.get(8);
        let remote_addrs: Vec<String> = serde_json::from_str(&raw_addrs).unwrap_or_default();
        let raw_pref: String = r.get(21);
        let preferred_exit_client_ids: Vec<String> = serde_json::from_str(&raw_pref)
            .unwrap_or_else(|e| {
                tracing::warn!(
                    forward_id = id,
                    error = %e,
                    "failed to parse preferred_exit_client_ids JSON; defaulting to []"
                );
                Vec::new()
            });
        Self {
            id,
            tunnel_id: r.get(1),
            name: r.get(2),
            enabled: r.get::<i64, _>(3) != 0,
            protocol: r.get(4),
            listen_ip: r.get(5),
            listen_port: r.get::<i64, _>(6) as u16,
            port_auto: r.get::<i64, _>(7) != 0,
            remote_addrs,
            target_strategy: r.get(9),
            proxy_proto_in: r.get(10),
            proxy_proto_out: r.get(11),
            bandwidth_limit: r.get(12),
            max_conns: r.get::<i64, _>(13).clamp(0, u32::MAX as i64) as u32,
            bytes_in: r.get(14),
            bytes_out: r.get(15),
            runtime_status: r.get(16),
            runtime_message: r.get(17),
            remark: r.get(18),
            created_at: r.get(19),
            updated_at: r.get(20),
            preferred_exit_client_ids,
        }
    }
}

#[derive(Debug, Clone)]
pub struct NewDirectTunnel {
    pub name: String,
    pub enabled: bool,
    pub protocol: String,
    pub ip_preference: String,
    pub use_compression: bool,
    pub allow_private_targets: bool,
    pub bandwidth_limit: String,
    pub remark: String,
}

#[derive(Clone)]
pub struct NewDirectTunnelNode {
    pub client_id: String,
    pub role: String,
    pub hop_index: i64,
    pub listen_port: u16,
    pub port_auto: bool,
    pub connect_ip: String,
    pub protocol: String,
    pub strategy: String,
    pub auth_secret: String,
    pub auth_secret_old: String,
    pub auth_version: i64,
    pub priority: i64,
    pub connect_mode: String,
    pub resolved_connect_mode: String,
    pub use_shared_relay: bool,
    pub reverse_use_shared_relay: bool,
}

impl std::fmt::Debug for NewDirectTunnelNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NewDirectTunnelNode")
            .field("client_id", &self.client_id)
            .field("role", &self.role)
            .field("hop_index", &self.hop_index)
            .field("listen_port", &self.listen_port)
            .field("port_auto", &self.port_auto)
            .field("connect_ip", &self.connect_ip)
            .field("protocol", &self.protocol)
            .field("strategy", &self.strategy)
            .field(
                "auth_secret",
                &if self.auth_secret.is_empty() {
                    ""
                } else {
                    "[REDACTED]"
                },
            )
            .field(
                "auth_secret_old",
                &if self.auth_secret_old.is_empty() {
                    ""
                } else {
                    "[REDACTED]"
                },
            )
            .field("auth_version", &self.auth_version)
            .field("priority", &self.priority)
            .field("connect_mode", &self.connect_mode)
            .field("resolved_connect_mode", &self.resolved_connect_mode)
            .field("use_shared_relay", &self.use_shared_relay)
            .field("reverse_use_shared_relay", &self.reverse_use_shared_relay)
            .finish()
    }
}

#[derive(Debug, Clone)]
pub struct NewDirectTunnelForward {
    pub tunnel_id: i64,
    pub name: String,
    pub enabled: bool,
    pub protocol: String,
    pub listen_ip: String,
    pub listen_port: u16,
    pub port_auto: bool,
    pub remote_addrs: Vec<String>,
    pub target_strategy: String,
    pub proxy_proto_in: String,
    pub proxy_proto_out: String,
    pub bandwidth_limit: String,
    pub max_conns: u32,
    pub remark: String,
    pub preferred_exit_client_ids: Vec<String>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct EventRow {
    pub id: i64,
    pub ts: i64,
    pub level: String,
    pub source: String,
    pub message: String,
    pub detail: String,
}

impl EventRow {
    fn from_row(r: &SqliteRow) -> Self {
        Self {
            id: r.get(0),
            ts: r.get(1),
            level: r.get(2),
            source: r.get(3),
            message: r.get(4),
            detail: r.get(5),
        }
    }
}

/// ProxySpec 默认值归一化。max_pool:池深上限(0 = 不限),超出即钳制。
pub fn normalize_spec(spec: &mut ProxySpec, default_pool: u8, max_pool: u8) {
    if spec.pool_size == 0 {
        spec.pool_size = default_pool;
    }
    if max_pool > 0 && spec.pool_size > max_pool {
        spec.pool_size = max_pool;
    }
    if spec.bind_ip.is_empty() {
        spec.bind_ip = "0.0.0.0".into();
    }
    if spec.target_host.is_empty() {
        spec.target_host = "127.0.0.1".into();
    }
    spec.normalize_kind_configs();
}

#[cfg(test)]
mod tests {
    use super::*;
    use rh_protocol::{ProxyKind, ProxyTransport};

    #[tokio::test]
    async fn migrations_and_crud_roundtrip() {
        let db = Db::open("sqlite::memory:").await.unwrap();
        db.create_user("admin", "hash").await.unwrap();
        assert_eq!(db.user_count().await.unwrap(), 1);
        assert!(db.get_user("admin").await.unwrap().is_some());
        assert!(db.get_user("nobody").await.unwrap().is_none());

        db.create_client("cid-1", "c1", &"s".repeat(32), "")
            .await
            .unwrap();
        let mut spec = ProxySpec {
            id: 0,
            client_id: String::new(),
            name: "web".into(),
            kind: ProxyKind::Tcp,
            enabled: true,
            bind_ip: "0.0.0.0".into(),
            bind_port: 5200,
            target_host: "127.0.0.1".into(),
            target_port: 80,
            pool_size: 2,
            transport: ProxyTransport::default(),
            group: None,
            group_key: String::new(),
            health_check: None,
            plugin: None,
            udp: None,
            http: None,
            https: None,
            stcp: None,
            sudp: None,
            xtcp: None,
            tcpmux: None,
        };
        normalize_spec(&mut spec, 2, 0);
        let id = db
            .insert_proxy("cid-1", &spec, false, "console")
            .await
            .unwrap();
        let got = db.get_proxy(id).await.unwrap().unwrap();
        assert_eq!(got.2.name, "web");
        assert_eq!(got.2.kind, ProxyKind::Tcp);

        // UNIQUE(client_id, name) 约束生效
        assert!(db
            .insert_proxy("cid-1", &spec, false, "console")
            .await
            .is_err());

        // 外键级联
        db.delete_client("cid-1").await.unwrap();
        assert!(db.get_proxy(id).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn direct_tunnel_migration_crud_restrict_and_saturation() {
        let db = Db::open("sqlite::memory:").await.unwrap();
        db.create_client("c-entry", "entry", &"a".repeat(64), "")
            .await
            .unwrap();
        db.create_client("c-exit", "exit", &"b".repeat(64), "")
            .await
            .unwrap();
        db.update_client_network(
            "c-exit",
            &ClientNetworkUpdate {
                public_ipv4: Some("203.0.113.10".into()),
                port_range: Some("20000-20100".into()),
                port_alloc_mode: Some("random".into()),
                allow_private_egress: Some(true),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let c_exit = db.get_client("c-exit").await.unwrap().unwrap();
        assert_eq!(c_exit.public_ipv4, "203.0.113.10");
        assert_eq!(c_exit.port_range, "20000-20100");
        assert_eq!(c_exit.port_alloc_mode, "random");
        assert!(c_exit.allow_private_egress);

        let (tid, revs) = db
            .create_direct_tunnel_with_nodes(
                &NewDirectTunnel {
                    name: "t1".into(),
                    enabled: true,
                    protocol: "tls".into(),
                    ip_preference: "auto".into(),
                    use_compression: false,
                    allow_private_targets: false,
                    bandwidth_limit: "100MB".into(),
                    remark: "r".into(),
                },
                &[
                    NewDirectTunnelNode {
                        client_id: "c-entry".into(),
                        role: "entry".into(),
                        hop_index: 0,
                        listen_port: 0,
                        port_auto: false,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        auth_secret: String::new(),
                        auth_secret_old: String::new(),
                        auth_version: 1,
                        priority: 0,
                        connect_mode: "forward".into(),
                        resolved_connect_mode: "forward".into(),
                        use_shared_relay: false,
                        reverse_use_shared_relay: false,
                    },
                    NewDirectTunnelNode {
                        client_id: "c-exit".into(),
                        role: "exit".into(),
                        hop_index: 999,
                        listen_port: 20001,
                        port_auto: true,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        auth_secret: "1".repeat(64),
                        auth_secret_old: String::new(),
                        auth_version: 1,
                        priority: 0,
                        connect_mode: "forward".into(),
                        resolved_connect_mode: "forward".into(),
                        use_shared_relay: false,
                        reverse_use_shared_relay: false,
                    },
                ],
                &["c-entry".into(), "c-exit".into()],
            )
            .await
            .unwrap();
        assert_eq!(revs.len(), 2);
        assert_eq!(db.count_client_tunnel_refs("c-exit").await.unwrap(), 1);
        // ON DELETE RESTRICT：仍被隧道引用的客户端禁止直接删除
        assert!(db.delete_client("c-exit").await.is_err());

        let nodes = db.list_direct_tunnel_nodes(tid).await.unwrap();
        let exit_node = nodes.iter().find(|n| n.role == "exit").unwrap();
        let exit_nid = exit_node.id;
        // Debug 脱敏不回显密钥
        let dbg_str = format!("{exit_node:?}");
        assert!(!dbg_str.contains(&"1".repeat(64)));
        assert!(dbg_str.contains("[REDACTED]"));

        // 原地 diff 更新隧道：保留节点 id 与 auth_secret 稳定不变，同时清空旧 runtime_message
        db.update_direct_tunnel_runtime(tid, "error", "old err")
            .await
            .unwrap();
        let (updated, _) = db
            .update_direct_tunnel_with_nodes(
                tid,
                &NewDirectTunnel {
                    name: "t1".into(),
                    enabled: true,
                    protocol: "tls".into(),
                    ip_preference: "auto".into(),
                    use_compression: false,
                    allow_private_targets: false,
                    bandwidth_limit: "50MB".into(),
                    remark: "updated".into(),
                },
                &[
                    NewDirectTunnelNode {
                        client_id: "c-entry".into(),
                        role: "entry".into(),
                        hop_index: 0,
                        listen_port: 0,
                        port_auto: false,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        auth_secret: String::new(),
                        auth_secret_old: String::new(),
                        auth_version: 1,
                        priority: 0,
                        connect_mode: "forward".into(),
                        resolved_connect_mode: "forward".into(),
                        use_shared_relay: false,
                        reverse_use_shared_relay: false,
                    },
                    NewDirectTunnelNode {
                        client_id: "c-exit".into(),
                        role: "exit".into(),
                        hop_index: 999,
                        listen_port: 20001,
                        port_auto: true,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        auth_secret: "9".repeat(64), // 保留节点不应被覆盖
                        auth_secret_old: String::new(),
                        auth_version: 1,
                        priority: 0,
                        connect_mode: "forward".into(),
                        resolved_connect_mode: "forward".into(),
                        use_shared_relay: false,
                        reverse_use_shared_relay: false,
                    },
                ],
                &["c-entry".into(), "c-exit".into()],
            )
            .await
            .unwrap();
        assert!(updated);
        let t_after = db.get_direct_tunnel(tid).await.unwrap().unwrap();
        assert_eq!(t_after.runtime_message, "");
        let nodes_after = db.list_direct_tunnel_nodes(tid).await.unwrap();
        let exit_after = nodes_after.iter().find(|n| n.role == "exit").unwrap();
        assert_eq!(exit_after.id, exit_nid, "编辑隧道后保留节点 id 必须稳定");
        assert_eq!(
            exit_after.auth_secret,
            "1".repeat(64),
            "保留节点密钥不得漂移"
        );

        // 不存在的隧道更新不得推进 client revision
        let rev_before = db
            .get_client("c-entry")
            .await
            .unwrap()
            .unwrap()
            .config_revision;
        let (hit, revs_miss) = db
            .set_direct_tunnel_enabled(999_999, false, &["c-entry".into()])
            .await
            .unwrap();
        assert!(!hit);
        assert!(revs_miss.is_empty());
        assert_eq!(
            db.get_client("c-entry")
                .await
                .unwrap()
                .unwrap()
                .config_revision,
            rev_before
        );

        // 跨隧道 node_id 轮换不得返回无关节点版本号
        let (cross_vers, cross_revs) = db
            .rotate_direct_tunnel_secrets(
                tid + 999,
                &[(exit_nid, "x".repeat(64))],
                &["c-exit".into()],
            )
            .await
            .unwrap();
        assert!(cross_vers.is_empty());
        assert!(cross_revs.is_empty());

        // 双密钥轮换 + 条件清空 auth_version 守卫
        let (vers, _) = db
            .rotate_direct_tunnel_secrets(
                tid,
                &[(exit_nid, "2".repeat(64))],
                &["c-entry".into(), "c-exit".into()],
            )
            .await
            .unwrap();
        assert_eq!(vers, vec![(exit_nid, 2)]);
        // 旧版本号不清空
        assert!(!db
            .clear_node_old_secret_if_version(exit_nid, 1)
            .await
            .unwrap());
        // 匹配版本号才清空
        assert!(db
            .clear_node_old_secret_if_version(exit_nid, 2)
            .await
            .unwrap());

        let (fid, _) = db
            .create_direct_forward(
                &NewDirectTunnelForward {
                    tunnel_id: tid,
                    name: "fwd-1".into(),
                    enabled: true,
                    protocol: "tcp+udp".into(),
                    listen_ip: String::new(),
                    listen_port: 18080,
                    port_auto: true,
                    remote_addrs: vec!["example.com:443".into()],
                    target_strategy: "fifo".into(),
                    proxy_proto_in: "none".into(),
                    proxy_proto_out: "none".into(),
                    bandwidth_limit: "10MB".into(),
                    max_conns: 100,
                    remark: String::new(),
                    preferred_exit_client_ids: Vec::new(),
                },
                &["c-entry".into()],
            )
            .await
            .unwrap();
        // 流量饱和累加不溢出变负
        db.add_direct_forward_traffic_saturated(fid, u64::MAX, 512)
            .await
            .unwrap();
        let fwd = db.get_direct_forward(fid).await.unwrap().unwrap();
        assert_eq!(fwd.bytes_in, i64::MAX);
        assert_eq!(fwd.bytes_out, 512);
        assert!(db.reset_direct_forward_traffic(fid).await.unwrap());
        let fwd2 = db.get_direct_forward(fid).await.unwrap().unwrap();
        assert_eq!(fwd2.bytes_in, 0);
        assert_eq!(fwd2.bytes_out, 0);

        // 跨表端口占用检查
        let occ = db
            .list_client_occupied_ports("c-entry", None, None, None)
            .await
            .unwrap();
        assert!(occ.iter().any(|o| o.proto == "tcp" && o.port == 18080));
        assert!(occ.iter().any(|o| o.proto == "udp" && o.port == 18080));
        let occ_exit = db
            .list_client_occupied_ports("c-exit", None, None, None)
            .await
            .unwrap();
        assert!(occ_exit.iter().any(|o| o.proto == "tcp" && o.port == 20001));

        // 删隧道后释放引用，客户端方可删除
        let (deleted, _) = db
            .delete_direct_tunnel(tid, &["c-entry".into(), "c-exit".into()])
            .await
            .unwrap();
        assert!(deleted);
        assert!(db.get_direct_forward(fid).await.unwrap().is_none());
        db.delete_client("c-exit").await.unwrap();
    }

    #[tokio::test]
    async fn migration_0007_reverse_shared_relay_and_occupied_ports() {
        let db = Db::open("sqlite::memory:").await.unwrap();
        db.create_client("c-entry", "entry", &"a".repeat(64), "")
            .await
            .unwrap();
        db.create_client("c-exit", "exit", &"b".repeat(64), "")
            .await
            .unwrap();

        // 1. 节点共享中继口配置 + relay_listen_ip 空串回落 clients.listen_ip
        db.update_client_network(
            "c-entry",
            &ClientNetworkUpdate {
                listen_ip: Some("10.0.0.2".into()),
                relay_enabled: Some(true),
                relay_listen_ip: Some(String::new()),
                relay_port: Some(17200),
                relay_port_auto: Some(false),
                relay_protocol: Some("tls".into()),
                relay_external_addr: Some("203.0.113.2:27200".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let ce = db.get_client("c-entry").await.unwrap().unwrap();
        assert!(ce.relay_enabled);
        assert_eq!(ce.relay_port, 17200);
        assert_eq!(ce.relay_protocol, "tls");
        assert_eq!(ce.relay_external_addr, "203.0.113.2:27200");

        let occ_entry = db
            .list_client_occupied_ports_ex("c-entry", None, None, None, None, false)
            .await
            .unwrap();
        assert!(occ_entry
            .iter()
            .any(|o| o.proto == "tcp" && o.bind_ip == "10.0.0.2" && o.port == 17200));
        // exclude_client_relay = true 排除自身共享口
        let occ_excl = db
            .list_client_occupied_ports_ex("c-entry", None, None, None, None, true)
            .await
            .unwrap();
        assert!(!occ_excl.iter().any(|o| o.port == 17200));

        // 2. 反向独享口按 hop+1 协议（quic -> udp）计算 L4，且 exclude_tunnel_forwards_of=None 保留本隧道转发防自冲突
        let (tid, _) = db
            .create_direct_tunnel_with_nodes(
                &NewDirectTunnel {
                    name: "rev-quic".into(),
                    enabled: true,
                    protocol: "tls".into(),
                    ip_preference: "auto".into(),
                    use_compression: false,
                    allow_private_targets: false,
                    bandwidth_limit: String::new(),
                    remark: String::new(),
                },
                &[
                    NewDirectTunnelNode {
                        client_id: "c-entry".into(),
                        role: "entry".into(),
                        hop_index: 0,
                        listen_port: 25500,
                        port_auto: false,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        auth_secret: String::new(),
                        auth_secret_old: String::new(),
                        auth_version: 1,
                        priority: 0,
                        connect_mode: "forward".into(),
                        resolved_connect_mode: "forward".into(),
                        use_shared_relay: false,
                        reverse_use_shared_relay: false,
                    },
                    NewDirectTunnelNode {
                        client_id: "c-exit".into(),
                        role: "exit".into(),
                        hop_index: 1,
                        listen_port: 0,
                        port_auto: false,
                        connect_ip: String::new(),
                        protocol: "quic".into(),
                        strategy: "fifo".into(),
                        auth_secret: "c".repeat(64),
                        auth_secret_old: String::new(),
                        auth_version: 1,
                        priority: 0,
                        connect_mode: "reverse".into(),
                        resolved_connect_mode: "reverse".into(),
                        use_shared_relay: false,
                        reverse_use_shared_relay: false,
                    },
                ],
                &["c-entry".into(), "c-exit".into()],
            )
            .await
            .unwrap();
        let (_fid, _) = db
            .create_direct_forward(
                &NewDirectTunnelForward {
                    tunnel_id: tid,
                    name: "f-udp".into(),
                    enabled: true,
                    protocol: "udp".into(),
                    listen_ip: String::new(),
                    listen_port: 25501,
                    port_auto: false,
                    remote_addrs: vec!["1.1.1.1:53".into()],
                    target_strategy: "fifo".into(),
                    proxy_proto_in: "none".into(),
                    proxy_proto_out: "none".into(),
                    bandwidth_limit: String::new(),
                    max_conns: 0,
                    remark: String::new(),
                    preferred_exit_client_ids: Vec::new(),
                },
                &["c-entry".into()],
            )
            .await
            .unwrap();

        let occ_rev = db
            .list_client_occupied_ports_ex("c-entry", None, None, None, None, false)
            .await
            .unwrap();
        assert!(
            occ_rev.iter().any(|o| o.proto == "udp" && o.port == 25500),
            "entry 独享反向口应按 hop+1 的 quic 协议记录为 UDP: {occ_rev:?}"
        );
        assert!(
            !occ_rev.iter().any(|o| o.proto == "tcp" && o.port == 25500),
            "entry 独享反向口不得按自身 tls 误记为 TCP"
        );
        // 编辑隧道仅排除 nodes、不排除本隧道 forwards：25501 必须仍在占用集内防止反向口与转发口自冲突
        let occ_edit = db
            .list_client_occupied_ports_ex("c-entry", Some(tid), None, None, None, false)
            .await
            .unwrap();
        assert!(!occ_edit.iter().any(|o| o.port == 25500));
        assert!(occ_edit.iter().any(|o| o.proto == "udp" && o.port == 25501));

        // 3. 原地 update_direct_tunnel_with_nodes 同步更新 4 个新列
        let (ok, _) = db
            .update_direct_tunnel_with_nodes(
                tid,
                &NewDirectTunnel {
                    name: "rev-quic".into(),
                    enabled: true,
                    protocol: "tls".into(),
                    ip_preference: "auto".into(),
                    use_compression: false,
                    allow_private_targets: false,
                    bandwidth_limit: String::new(),
                    remark: String::new(),
                },
                &[
                    NewDirectTunnelNode {
                        client_id: "c-entry".into(),
                        role: "entry".into(),
                        hop_index: 0,
                        listen_port: 0,
                        port_auto: false,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        auth_secret: String::new(),
                        auth_secret_old: String::new(),
                        auth_version: 1,
                        priority: 0,
                        connect_mode: "forward".into(),
                        resolved_connect_mode: "forward".into(),
                        use_shared_relay: false,
                        reverse_use_shared_relay: true,
                    },
                    NewDirectTunnelNode {
                        client_id: "c-exit".into(),
                        role: "exit".into(),
                        hop_index: 1,
                        listen_port: 0,
                        port_auto: false,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        auth_secret: "c".repeat(64),
                        auth_secret_old: String::new(),
                        auth_version: 1,
                        priority: 0,
                        connect_mode: "auto".into(),
                        resolved_connect_mode: "reverse".into(),
                        use_shared_relay: false,
                        reverse_use_shared_relay: false,
                    },
                ],
                &["c-entry".into(), "c-exit".into()],
            )
            .await
            .unwrap();
        assert!(ok);
        let updated_nodes = db.list_direct_tunnel_nodes(tid).await.unwrap();
        let entry_u = updated_nodes.iter().find(|n| n.role == "entry").unwrap();
        let exit_u = updated_nodes.iter().find(|n| n.role == "exit").unwrap();
        assert!(entry_u.reverse_use_shared_relay);
        assert_eq!(exit_u.connect_mode, "auto");
        assert_eq!(exit_u.resolved_connect_mode, "reverse");
    }

    #[tokio::test]
    async fn direct_tunnel_preferred_exits_crud_and_tx_pruning() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("pref_exits.db");
        let db = Db::open(db_path.to_str().unwrap()).await.unwrap();
        db.create_client("c-en", "entry", "s-en", "").await.unwrap();
        db.create_client("c-mid", "mid", "s-mid", "").await.unwrap();
        db.create_client("c-ex1", "exit-1", "s-ex1", "")
            .await
            .unwrap();
        db.create_client("c-ex2", "exit-2", "s-ex2", "")
            .await
            .unwrap();

        let mk_node = |cid: &str, role: &str, hop: i64, port: u16| NewDirectTunnelNode {
            client_id: cid.into(),
            role: role.into(),
            hop_index: hop,
            listen_port: port,
            port_auto: false,
            connect_ip: String::new(),
            protocol: String::new(),
            strategy: "fifo".into(),
            auth_secret: if role == "entry" {
                String::new()
            } else {
                "a".repeat(64)
            },
            auth_secret_old: String::new(),
            auth_version: 1,
            priority: 100,
            connect_mode: "forward".into(),
            resolved_connect_mode: "forward".into(),
            use_shared_relay: false,
            reverse_use_shared_relay: false,
        };
        let tun = NewDirectTunnel {
            name: "dt-pref".into(),
            enabled: true,
            protocol: "tls".into(),
            ip_preference: "auto".into(),
            use_compression: false,
            allow_private_targets: false,
            bandwidth_limit: String::new(),
            remark: String::new(),
        };
        let (tid, _) = db
            .create_direct_tunnel_with_nodes(
                &tun,
                &[
                    mk_node("c-en", "entry", 0, 0),
                    mk_node("c-ex1", "exit", 1, 31001),
                    mk_node("c-ex2", "exit", 1, 31002),
                ],
                &["c-en".into(), "c-ex1".into(), "c-ex2".into()],
            )
            .await
            .unwrap();

        let (fid, _) = db
            .create_direct_forward(
                &NewDirectTunnelForward {
                    tunnel_id: tid,
                    name: "f-pref".into(),
                    enabled: true,
                    protocol: "tcp".into(),
                    listen_ip: String::new(),
                    listen_port: 26001,
                    port_auto: false,
                    remote_addrs: vec!["1.1.1.1:443".into()],
                    target_strategy: "fifo".into(),
                    proxy_proto_in: "none".into(),
                    proxy_proto_out: "none".into(),
                    bandwidth_limit: String::new(),
                    max_conns: 0,
                    remark: String::new(),
                    preferred_exit_client_ids: vec!["c-ex2".into(), "c-ex1".into()],
                },
                &["c-en".into()],
            )
            .await
            .unwrap();
        let row = db.get_direct_forward(fid).await.unwrap().unwrap();
        assert_eq!(row.preferred_exit_client_ids, vec!["c-ex2", "c-ex1"]);
        let all_fwds = db.list_direct_forwards(None).await.unwrap();
        assert_eq!(all_fwds.len(), 1);
        assert_eq!(
            all_fwds[0].preferred_exit_client_ids,
            vec!["c-ex2", "c-ex1"]
        );

        // 1. 插入 middle 跳使 exit hop_index 从 1 变 2：出口 client_id 仍在 exit 集合中，preferred_exit_client_ids 完整保留
        let (ok, _) = db
            .update_direct_tunnel_with_nodes(
                tid,
                &tun,
                &[
                    mk_node("c-en", "entry", 0, 0),
                    mk_node("c-mid", "middle", 1, 31000),
                    mk_node("c-ex1", "exit", 2, 31001),
                    mk_node("c-ex2", "exit", 2, 31002),
                ],
                &[
                    "c-en".into(),
                    "c-mid".into(),
                    "c-ex1".into(),
                    "c-ex2".into(),
                ],
            )
            .await
            .unwrap();
        assert!(ok);
        let row_after_mid = db.get_direct_forward(fid).await.unwrap().unwrap();
        assert_eq!(
            row_after_mid.preferred_exit_client_ids,
            vec!["c-ex2", "c-ex1"]
        );

        // 2. 移除 c-ex2 且将 c-ex1 保留为 exit：事务自动裁剪掉 c-ex2，仅剩 c-ex1
        let (ok, _) = db
            .update_direct_tunnel_with_nodes(
                tid,
                &tun,
                &[
                    mk_node("c-en", "entry", 0, 0),
                    mk_node("c-mid", "middle", 1, 31000),
                    mk_node("c-ex1", "exit", 2, 31001),
                ],
                &[
                    "c-en".into(),
                    "c-mid".into(),
                    "c-ex1".into(),
                    "c-ex2".into(),
                ],
            )
            .await
            .unwrap();
        assert!(ok);
        let row_pruned = db.get_direct_forward(fid).await.unwrap().unwrap();
        assert_eq!(row_pruned.preferred_exit_client_ids, vec!["c-ex1"]);

        // 3. 将 c-ex1 改为 middle、c-ex2 重新设为 exit：原 exit c-ex1 不再是 exit，自动裁剪清空
        let (ok, _) = db
            .update_direct_tunnel_with_nodes(
                tid,
                &tun,
                &[
                    mk_node("c-en", "entry", 0, 0),
                    mk_node("c-ex1", "middle", 1, 31001),
                    mk_node("c-ex2", "exit", 2, 31002),
                ],
                &[
                    "c-en".into(),
                    "c-ex1".into(),
                    "c-ex2".into(),
                    "c-mid".into(),
                ],
            )
            .await
            .unwrap();
        assert!(ok);
        let row_role_changed = db.get_direct_forward(fid).await.unwrap().unwrap();
        assert!(row_role_changed.preferred_exit_client_ids.is_empty());

        // 4. 损坏的 preferred_exit_client_ids JSON 在 update_direct_tunnel_with_nodes 事务内原地修复为 []
        sqlx::query(
            "UPDATE direct_tunnel_forwards SET preferred_exit_client_ids = '{bad' WHERE id = ?1",
        )
        .bind(fid)
        .execute(&db.pool)
        .await
        .unwrap();
        let (ok, _) = db
            .update_direct_tunnel_with_nodes(
                tid,
                &tun,
                &[
                    mk_node("c-en", "entry", 0, 0),
                    mk_node("c-ex2", "exit", 1, 31002),
                ],
                &["c-en".into(), "c-ex2".into()],
            )
            .await
            .unwrap();
        assert!(ok);
        let raw_after: String = sqlx::query_scalar(
            "SELECT preferred_exit_client_ids FROM direct_tunnel_forwards WHERE id = ?1",
        )
        .bind(fid)
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(raw_after, "[]");
    }
}
