//! Connecting to the source (old Redis) and the target (Valkey).

use std::time::{Duration, Instant};

use redis::aio::{ConnectionLike, MultiplexedConnection};
use redis::cluster::ClusterClient;
use redis::cluster_async::ClusterConnection;
use redis::{
    AsyncConnectionConfig, Cmd, ConnectionAddr, ConnectionInfo, IntoConnectionInfo, Pipeline,
    RedisConnectionInfo, RedisFuture, RedisResult, Value,
};
use serde::Serialize;

use crate::config::{ClusterMode, Endpoint};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(30);

/// A connection that is either a single node or a cluster.
#[derive(Clone)]
pub enum Conn {
    Single(MultiplexedConnection),
    Cluster(ClusterConnection),
}

impl ConnectionLike for Conn {
    fn req_packed_command<'a>(&'a mut self, cmd: &'a Cmd) -> RedisFuture<'a, Value> {
        match self {
            Conn::Single(c) => c.req_packed_command(cmd),
            Conn::Cluster(c) => c.req_packed_command(cmd),
        }
    }

    fn req_packed_commands<'a>(
        &'a mut self,
        pipeline: &'a Pipeline,
        offset: usize,
        count: usize,
    ) -> RedisFuture<'a, Vec<Value>> {
        match self {
            Conn::Single(c) => c.req_packed_commands(pipeline, offset, count),
            Conn::Cluster(c) => c.req_packed_commands(pipeline, offset, count),
        }
    }

    fn get_db(&self) -> i64 {
        0
    }
}

fn connection_info(ep: &Endpoint, host: &str, port: u16) -> RedisResult<ConnectionInfo> {
    let addr = if ep.tls {
        ConnectionAddr::TcpTls {
            host: host.to_string(),
            port,
            insecure: ep.tls_insecure,
            tls_params: None,
        }
    } else {
        ConnectionAddr::Tcp(host.to_string(), port)
    };
    // Skip CLIENT SETINFO: some hosted Redis versions reject it.
    let mut settings = RedisConnectionInfo::default().set_skip_set_lib_name();
    if let Some(u) = &ep.username {
        settings = settings.set_username(u);
    }
    if let Some(p) = &ep.password {
        settings = settings.set_password(p);
    }
    Ok(addr.into_connection_info()?.set_redis_settings(settings))
}

/// Opens a plain (non-cluster) connection to one node.
pub async fn single(ep: &Endpoint, host: &str, port: u16) -> RedisResult<MultiplexedConnection> {
    let client = redis::Client::open(connection_info(ep, host, port)?)?;
    let cfg = AsyncConnectionConfig::new()
        .set_connection_timeout(Some(CONNECT_TIMEOUT))
        .set_response_timeout(Some(RESPONSE_TIMEOUT));
    client.get_multiplexed_async_connection_with_config(&cfg).await
}

async fn cluster(ep: &Endpoint) -> RedisResult<ClusterConnection> {
    let client = ClusterClient::builder(vec![connection_info(ep, &ep.host, ep.port)?])
        .connection_timeout(CONNECT_TIMEOUT)
        .response_timeout(RESPONSE_TIMEOUT)
        .retries(5)
        .build()?;
    client.get_async_connection().await
}

/// `Some(true)` if `INFO cluster` reports cluster mode, `None` if INFO is unavailable.
async fn reports_cluster(conn: &mut MultiplexedConnection) -> Option<bool> {
    let info: String = redis::cmd("INFO").arg("cluster").query_async(conn).await.ok()?;
    Some(info.lines().any(|l| l.trim() == "cluster_enabled:1"))
}

async fn wants_cluster(ep: &Endpoint, probe: &mut MultiplexedConnection) -> bool {
    match ep.cluster {
        ClusterMode::On => true,
        ClusterMode::Off => false,
        // If INFO is blocked, assume cluster for the target (ElastiCache Serverless)
        // and single for the source (hosted proxies like Redis Cloud).
        ClusterMode::Auto => reports_cluster(probe).await.unwrap_or(ep.label == "valkey"),
    }
}

/// Connects to the Valkey target, as a cluster when needed.
pub async fn connect_target(ep: &Endpoint) -> RedisResult<(Conn, bool)> {
    let mut probe = single(ep, &ep.host, ep.port).await?;
    if wants_cluster(ep, &mut probe).await {
        Ok((Conn::Cluster(cluster(ep).await?), true))
    } else {
        Ok((Conn::Single(probe), false))
    }
}

/// One primary node of the source that has to be scanned.
#[derive(Clone)]
pub struct SourceNode {
    pub addr: String,
    pub conn: MultiplexedConnection,
}

/// Connects to the old Redis. In cluster mode, returns one connection per primary,
/// because SCAN only walks the node it is sent to.
pub async fn connect_source(ep: &Endpoint) -> RedisResult<(Vec<SourceNode>, bool)> {
    let mut probe = single(ep, &ep.host, ep.port).await?;
    if !wants_cluster(ep, &mut probe).await {
        let addr = format!("{}:{}", ep.host, ep.port);
        return Ok((vec![SourceNode { addr, conn: probe }], false));
    }

    let slots: Vec<Value> = redis::cmd("CLUSTER").arg("SLOTS").query_async(&mut probe).await?;
    let mut primaries: Vec<(String, u16)> = Vec::new();
    for range in slots {
        let Value::Array(items) = range else { continue };
        let Some(Value::Array(primary)) = items.get(2) else { continue };
        let host = match primary.first() {
            Some(Value::BulkString(b)) => String::from_utf8_lossy(b).into_owned(),
            _ => String::new(),
        };
        // An empty host means "the node you asked".
        let host = if host.is_empty() || host == "?" { ep.host.clone() } else { host };
        let port = match primary.get(1) {
            Some(Value::Int(p)) => *p as u16,
            _ => ep.port,
        };
        if !primaries.contains(&(host.clone(), port)) {
            primaries.push((host, port));
        }
    }
    primaries.sort();

    let mut nodes = Vec::new();
    for (host, port) in primaries {
        let conn = single(ep, &host, port).await.map_err(|e| {
            redis::RedisError::from((
                redis::ErrorKind::Io,
                "cannot reach cluster node",
                format!("{host}:{port}: {e}"),
            ))
        })?;
        nodes.push(SourceNode { addr: format!("{host}:{port}"), conn });
    }
    Ok((nodes, true))
}

/// What the status panel shows for one endpoint.
#[derive(Clone, Serialize, Default)]
pub struct EndpointStatus {
    pub name: String,
    pub endpoint: String,
    pub ok: bool,
    pub error: Option<String>,
    pub latency_ms: Option<f64>,
    pub version: Option<String>,
    pub cluster: Option<bool>,
    pub nodes: Option<usize>,
    pub keys: Option<u64>,
    pub warnings: Vec<String>,
}

fn info_field(info: &str, field: &str) -> Option<String> {
    info.lines()
        .find_map(|l| l.strip_prefix(field)?.strip_prefix(':'))
        .map(|v| v.trim().to_string())
}

async fn server_version(conn: &mut MultiplexedConnection) -> Option<String> {
    let info: String = redis::cmd("INFO").arg("server").query_async(conn).await.ok()?;
    if let Some(v) = info_field(&info, "valkey_version") {
        return Some(format!("Valkey {v}"));
    }
    info_field(&info, "redis_version").map(|v| format!("Redis {v}"))
}

/// Keys in databases other than db0, which this tool does not copy.
async fn other_db_keys(conn: &mut MultiplexedConnection) -> Vec<String> {
    let Ok(info) = redis::cmd("INFO").arg("keyspace").query_async::<String>(conn).await else {
        return vec![];
    };
    info.lines()
        .filter(|l| l.starts_with("db") && !l.starts_with("db0:"))
        .map(|l| format!("{l} is not copied (only db0 is)"))
        .collect()
}

async fn ping_ms<C: ConnectionLike>(conn: &mut C) -> RedisResult<f64> {
    let t = Instant::now();
    redis::cmd("PING").query_async::<String>(conn).await?;
    Ok(t.elapsed().as_secs_f64() * 1000.0)
}

pub async fn source_status(ep: &Endpoint) -> EndpointStatus {
    let mut st = EndpointStatus {
        name: "Old Redis (source)".into(),
        endpoint: ep.describe(),
        ..Default::default()
    };
    let result: RedisResult<()> = async {
        let (mut nodes, is_cluster) = connect_source(ep).await?;
        st.cluster = Some(is_cluster);
        st.nodes = Some(nodes.len());
        st.latency_ms = Some(ping_ms(&mut nodes[0].conn).await?);
        st.version = server_version(&mut nodes[0].conn).await;
        let mut keys = 0u64;
        for n in nodes.iter_mut() {
            keys += redis::cmd("DBSIZE").query_async::<u64>(&mut n.conn).await?;
            st.warnings.extend(other_db_keys(&mut n.conn).await);
        }
        st.keys = Some(keys);
        Ok(())
    }
    .await;
    match result {
        Ok(()) => st.ok = true,
        Err(e) => st.error = Some(e.to_string()),
    }
    st
}

pub async fn target_status(ep: &Endpoint) -> EndpointStatus {
    let mut st = EndpointStatus {
        name: "Valkey (target)".into(),
        endpoint: ep.describe(),
        ..Default::default()
    };
    let result: RedisResult<()> = async {
        let (mut conn, is_cluster) = connect_target(ep).await?;
        st.cluster = Some(is_cluster);
        st.latency_ms = Some(ping_ms(&mut conn).await?);
        if let Ok(mut probe) = single(ep, &ep.host, ep.port).await {
            st.version = server_version(&mut probe).await;
        }
        st.keys = redis::cmd("DBSIZE").query_async::<u64>(&mut conn).await.ok();
        // Prove we can write, not just read.
        let key = "__migrator:probe";
        redis::cmd("SET").arg(key).arg("ok").arg("PX").arg(10_000).query_async::<()>(&mut conn).await?;
        let back: String = redis::cmd("GET").arg(key).query_async(&mut conn).await?;
        if back != "ok" {
            st.warnings.push("write probe read back a different value".into());
        }
        Ok(())
    }
    .await;
    match result {
        Ok(()) => st.ok = true,
        Err(e) => st.error = Some(e.to_string()),
    }
    st
}

pub async fn source_ping(node: &mut SourceNode) -> RedisResult<f64> {
    ping_ms(&mut node.conn).await
}
