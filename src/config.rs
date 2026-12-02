use std::env;

/// How to decide whether an endpoint is a Redis Cluster.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClusterMode {
    Auto,
    On,
    Off,
}

impl ClusterMode {
    fn parse(name: &str, default: ClusterMode) -> ClusterMode {
        match env::var(name).unwrap_or_default().trim().to_ascii_lowercase().as_str() {
            "" => default,
            "auto" => ClusterMode::Auto,
            "1" | "true" | "yes" | "on" => ClusterMode::On,
            "0" | "false" | "no" | "off" => ClusterMode::Off,
            other => panic!("{name}: expected auto|true|false, got {other:?}"),
        }
    }
}

/// One Redis/Valkey endpoint.
#[derive(Clone, Debug)]
pub struct Endpoint {
    pub label: &'static str,
    pub host: String,
    pub port: u16,
    pub username: Option<String>,
    pub password: Option<String>,
    pub tls: bool,
    pub tls_insecure: bool,
    pub cluster: ClusterMode,
}

impl Endpoint {
    pub fn describe(&self) -> String {
        format!(
            "{}:{}{}{}",
            self.host,
            self.port,
            if self.tls { " (tls" } else { " (plain" },
            if self.tls && self.tls_insecure { ", no cert check)" } else { ")" }
        )
    }
}

#[derive(Clone, Debug)]
pub struct Config {
    pub port: u16,
    pub admin_password: Option<String>,
    pub source: Endpoint,
    pub target: Endpoint,
    /// Max bytes of key data held in memory at once.
    pub batch_bytes: u64,
    /// Max bytes copied per second (keeps the source quiet).
    pub max_bytes_per_sec: u64,
    /// Keys requested per SCAN call.
    pub scan_count: u64,
    /// Keys copied in parallel.
    pub concurrency: usize,
    /// Keys bigger than this are copied in chunks instead of DUMP/RESTORE.
    pub big_key_bytes: u64,
}

fn var(name: &str) -> Option<String> {
    env::var(name).ok().map(|v| v.trim().to_string()).filter(|v| !v.is_empty())
}

fn flag(name: &str, default: bool) -> bool {
    match var(name).map(|v| v.to_ascii_lowercase()) {
        None => default,
        Some(v) => matches!(v.as_str(), "1" | "true" | "yes" | "on"),
    }
}

fn num<T: std::str::FromStr>(name: &str, default: T) -> T {
    match var(name) {
        None => default,
        Some(v) => v.parse().unwrap_or_else(|_| panic!("{name}: not a number: {v:?}")),
    }
}

fn parse_port(name: &str, raw: &str) -> u16 {
    raw.parse().unwrap_or_else(|_| panic!("{name}: invalid port {raw:?}"))
}

/// Parses the single Valkey connection string.
///
/// Accepts `host:port`, `host` or a URL such as `rediss://user:pass@host:port`.
/// Without a scheme, TLS is on (ElastiCache Serverless requires it).
fn parse_target(raw: &str) -> Endpoint {
    let (tls, rest) = if let Some(r) = raw.strip_prefix("rediss://") {
        (true, r)
    } else if let Some(r) = raw.strip_prefix("redis://") {
        (false, r)
    } else {
        (flag("VALKEY_TLS_ENABLED", true), raw)
    };
    let rest = rest.trim_end_matches('/');
    let (auth, hostport) = match rest.rsplit_once('@') {
        Some((a, h)) => (Some(a), h),
        None => (None, rest),
    };
    let (username, mut password) = match auth {
        None => (None, None),
        Some(a) => match a.split_once(':') {
            Some((u, p)) => (
                Some(u.to_string()).filter(|u| !u.is_empty()),
                Some(p.to_string()).filter(|p| !p.is_empty()),
            ),
            None => (None, Some(a.to_string())),
        },
    };
    if password.is_none() {
        password = var("VALKEY_PASSWORD");
    }
    let (host, port) = match hostport.rsplit_once(':') {
        Some((h, p)) => (h.to_string(), parse_port("VALLKEY", p)),
        None => (hostport.to_string(), 6379),
    };
    Endpoint {
        label: "valkey",
        host,
        port,
        username: username.or_else(|| var("VALKEY_USERNAME")),
        password,
        tls,
        tls_insecure: flag("VALKEY_TLS_INSECURE", false),
        cluster: ClusterMode::parse("VALKEY_CLUSTER", ClusterMode::Auto),
    }
}

impl Config {
    pub fn from_env() -> Config {
        let source = Endpoint {
            label: "redis",
            host: var("REDIS_HOST").expect("REDIS_HOST is required"),
            port: var("REDIS_PORT").map(|p| parse_port("REDIS_PORT", &p)).unwrap_or(6379),
            username: var("REDIS_USERNAME"),
            password: var("REDIS_PASSWORD"),
            tls: flag("REDIS_TLS_ENABLED", false),
            tls_insecure: flag("REDIS_TLS_INSECURE", false),
            cluster: ClusterMode::parse("REDIS_CLUSTER", ClusterMode::Auto),
        };
        // The user's env uses VALLKEY; accept VALKEY too.
        let raw_target = var("VALLKEY")
            .or_else(|| var("VALKEY"))
            .expect("VALLKEY is required (e.g. my-cache.serverless.apse1.cache.amazonaws.com:6379)");

        const MB: u64 = 1024 * 1024;
        Config {
            port: num("PORT", 8080),
            admin_password: var("ADMIN_PASSWORD"),
            source,
            target: parse_target(&raw_target),
            batch_bytes: num::<u64>("BATCH_MB", 50).max(1) * MB,
            max_bytes_per_sec: num::<u64>("MAX_MB_PER_SEC", 10) * MB,
            scan_count: num::<u64>("SCAN_COUNT", 100).max(1),
            concurrency: num::<usize>("CONCURRENCY", 4).max(1),
            big_key_bytes: num::<u64>("BIG_KEY_MB", 8).max(1) * MB,
        }
    }
}
