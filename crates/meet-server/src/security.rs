//! Security + limits for the one-server self-hosted build.
//!
//! Everything here is deliberately dependency-free (std only):
//! - OS-entropy tokens (`/dev/urandom`, xorshift fallback) and
//!   constant-time token comparison for host/admin auth.
//! - Per-IP fixed-window rate limiting for HTTP routes.
//! - Security response headers (CSP, framing, sniffing, referrer,
//!   permissions, HSTS) applied to every HTTP response.
//! - Env-driven limits (participant/room caps, prod mode) so a
//!   self-hoster can harden the same binary without recompiling.

use axum::{
    extract::{ConnectInfo, Request, State},
    http::{HeaderValue, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
    Json,
};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Runtime limits, all env-tunable. Defaults (Jana): at most 10
/// meetings on the server, up to 1024 participants per room
/// (webinar tier caps what each viewer receives — see CAPACITY.md).
#[derive(Clone, Debug)]
pub struct Limits {
    /// Max admitted members per room (host included). `MEET_MAX_PARTICIPANTS`
    pub max_participants: usize,
    /// Max waiting guests (knock queue) per room. `MEET_MAX_GUESTS`
    pub max_guests: usize,
    /// Max rooms held in memory at once. `MEET_MAX_ROOMS`
    pub max_rooms: usize,
    /// HTTP requests per IP per minute (all routes). `MEET_RATE_LIMIT_PER_MIN`
    pub http_per_min: u32,
    /// Room creations per IP per minute. `MEET_CREATE_PER_MIN`
    pub create_per_min: u32,
    /// Signaling messages per connection per second (burst = 2x).
    /// `MEET_WS_MSG_PER_SEC`
    pub ws_msg_per_sec: u32,
    /// Production hardening switch. `MEET_PROD=1`
    pub prod: bool,
    /// Optional admin token: may delete any room. `MEET_ADMIN_TOKEN`
    pub admin_token: Option<String>,
    /// Optional metrics token. `MEET_METRICS_TOKEN`
    pub metrics_token: Option<String>,
    /// Signaling WebSocket ping interval secs. `MEET_WS_PING_SECS`
    pub ws_ping_secs: u32,
    /// Drop a signaling connection silent (no pong/message) this
    /// long: an internet cut with no FIN/RST (half-open) otherwise
    /// leaves a ghost participant forever. `MEET_WS_TIMEOUT_SECS`
    pub ws_timeout_secs: u32,
    /// Low-RAM profile for a 4 GB box. `MEET_LOW_RAM=1`: smaller
    /// default caps (512 participants/room, 512 waiting guests),
    /// shallower signaling/chat queues, 2 tokio workers, smaller
    /// UDP socket buffers. Explicit env caps still win.
    pub low_ram: bool,
    /// Bounded per-connection signaling queue depth (frames).
    /// `MEET_SIG_QUEUE`
    pub sig_queue: usize,
    /// Bounded per-room chat queue (messages, drop-oldest: chat is
    /// a simple share channel, best-effort, no history/retry).
    /// `MEET_CHAT_QUEUE`
    pub chat_queue: usize,
    /// Tokio worker threads (signaling/HTTP only; the SFU media
    /// loop is its own thread). `MEET_WORKER_THREADS`
    pub worker_threads: usize,
}

fn env_usize(key: &str, default: usize, min: usize, max: usize) -> usize {
    std::env::var(key)
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .map(|v| v.clamp(min, max))
        .unwrap_or(default)
}
fn env_u32(key: &str, default: u32, min: u32, max: u32) -> u32 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.trim().parse::<u32>().ok())
        .map(|v| v.clamp(min, max))
        .unwrap_or(default)
}
fn env_secret(key: &str) -> Option<String> {
    std::env::var(key).ok().filter(|v| !v.trim().is_empty())
}

impl Limits {
    pub fn from_env() -> Self {
        let low_ram = crate::env_flag("MEET_LOW_RAM");
        Self {
            max_participants: env_usize(
                "MEET_MAX_PARTICIPANTS",
                if low_ram { 512 } else { 1024 },
                2,
                8192,
            ),
            max_guests: env_usize(
                "MEET_MAX_GUESTS",
                if low_ram { 512 } else { 2048 },
                1,
                8192,
            ),
            max_rooms: env_usize("MEET_MAX_ROOMS", 10, 1, 1000),
            http_per_min: env_u32("MEET_RATE_LIMIT_PER_MIN", 10_000, 10, 100_000),
            create_per_min: env_u32("MEET_CREATE_PER_MIN", 60, 1, 10_000),
            ws_msg_per_sec: env_u32("MEET_WS_MSG_PER_SEC", 300, 5, 10_000),
            prod: crate::env_flag("MEET_PROD"),
            admin_token: env_secret("MEET_ADMIN_TOKEN"),
            metrics_token: env_secret("MEET_METRICS_TOKEN"),
            ws_ping_secs: env_u32("MEET_WS_PING_SECS", 20, 1, 120),
            ws_timeout_secs: env_u32("MEET_WS_TIMEOUT_SECS", 45, 2, 600),
            low_ram,
            sig_queue: env_usize("MEET_SIG_QUEUE", if low_ram { 64 } else { 128 }, 8, 4096),
            chat_queue: env_usize("MEET_CHAT_QUEUE", if low_ram { 128 } else { 256 }, 8, 8192),
            worker_threads: env_usize(
                "MEET_WORKER_THREADS",
                if low_ram {
                    2
                } else {
                    // Signaling is light; more workers than this only
                    // adds thread stacks + malloc arenas (RSS).
                    std::thread::available_parallelism()
                        .map(|n| n.get())
                        .unwrap_or(4)
                        .clamp(2, 4)
                },
                1,
                64,
            ),
        }
    }

    /// Fail fast on known-dev secrets in production mode, so a public
    /// deployment cannot silently ship the documented dev password.
    pub fn check_prod_secrets(&self) -> Result<(), String> {
        if !self.prod {
            return Ok(());
        }
        let turn_cred = std::env::var("TURN_CREDENTIAL").unwrap_or_default();
        if turn_cred == "meet-dev-password" {
            return Err(
                "MEET_PROD=1 but TURN_CREDENTIAL is the documented dev password. \
                 Set a strong TURN_CREDENTIAL (and matching coturn user), or unset it \
                 to let the server auto-launch coturn with a generated credential."
                    .into(),
            );
        }
        if let Some(t) = &self.admin_token {
            if t.len() < 24 {
                return Err("MEET_PROD=1 but MEET_ADMIN_TOKEN is shorter than 24 chars.".into());
            }
        }
        Ok(())
    }
}

/// Random bytes from the OS. Falls back to a time/pid-seeded xorshift
/// only if `/dev/urandom` is unavailable (never on normal Linux/macOS).
/// The urandom handle is cached per thread: token() is called twice
/// per admitted guest, so a decide_all of 1023 guests previously did
/// ~2046 open/read/close cycles inside the lobby lock.
pub fn rand_bytes(n: usize) -> Vec<u8> {
    #[cfg(unix)]
    {
        use std::cell::RefCell;
        use std::io::Read;
        thread_local! {
            static URANDOM: RefCell<Option<std::fs::File>> = const { RefCell::new(None) };
        }
        let mut buf = vec![0u8; n];
        let ok = URANDOM.with(|cell| {
            let mut slot = cell.borrow_mut();
            if slot.is_none() {
                *slot = std::fs::File::open("/dev/urandom").ok();
            }
            match slot.as_mut() {
                Some(f) => f.read_exact(&mut buf).is_ok(),
                None => false,
            }
        });
        if ok {
            return buf;
        }
    }
    let mut v = Vec::with_capacity(n);
    let mut x = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
        ^ (std::process::id() as u64) << 32
        ^ 0x9e37_79b9_7f4a_7c15;
    for _ in 0..n {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        v.push((x >> 32) as u8);
    }
    v
}

/// 128-bit hex token (host / join / guest ids). Table-driven hex:
/// the old per-byte format!() allocated 16 Strings per token.
pub fn token() -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let raw = rand_bytes(16);
    let mut out = String::with_capacity(32);
    for b in raw {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0xf) as usize] as char);
    }
    out
}

/// Constant-time equality for token checks (length leak is fine: all
/// our tokens are fixed-length hex; admin token length is not secret).
pub fn token_eq(a: &str, b: &str) -> bool {
    if a.is_empty() || b.is_empty() || a.len() != b.len() {
        return false;
    }
    a.bytes()
        .zip(b.bytes())
        .fold(0u8, |acc, (x, y)| acc | (x ^ y))
        == 0
}

/// Strip control characters and cap length for display names / chat.
pub fn clean_text(raw: &str, max_chars: usize) -> String {
    raw.chars()
        .filter(|c| !c.is_control() || *c == '\n')
        .take(max_chars)
        .collect::<String>()
        .trim()
        .to_string()
}

/// Per-IP fixed-window rate limiter. Entries are pruned lazily so the
/// map cannot grow without bound under IP-spoofed churn.
/// Key is (IpAddr, class) — both Copy — so the per-request hot path
/// allocates nothing (previously ip.to_string() + a String key hash
/// on every HTTP request, under one global mutex).
pub const RATE_HTTP: u8 = 0;
pub const RATE_CREATE: u8 = 1;
type Buckets = HashMap<(std::net::IpAddr, u8), (Instant, u32)>;

#[derive(Default)]
pub struct RateLimiter {
    buckets: Mutex<Buckets>,
}

impl RateLimiter {
    /// Returns true if the request is allowed.
    pub fn allow(&self, ip: std::net::IpAddr, class: u8, limit: u32, window: Duration) -> bool {
        let now = Instant::now();
        let mut map = self.buckets.lock().unwrap_or_else(|e| e.into_inner());
        if map.len() > 10_000 {
            map.retain(|_, (start, _)| now.duration_since(*start) < window);
        }
        let entry = map.entry((ip, class)).or_insert((now, 0));
        if now.duration_since(entry.0) >= window {
            *entry = (now, 0);
        }
        entry.1 += 1;
        entry.1 <= limit
    }
}

/// Shared state the middleware needs (kept separate from `App` so the
/// middleware signature stays simple).
#[derive(Clone)]
pub struct Guard {
    pub limiter: std::sync::Arc<RateLimiter>,
    pub limits: Limits,
}

/// Middleware: per-IP rate limit (stricter for room creation) +
/// security headers on every response, including errors.
pub async fn guard(
    State(guard): State<Guard>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    req: Request,
    next: Next,
) -> Response {
    // Borrowed path + Copy IP: zero allocation before the handler.
    let is_create = req.method() == axum::http::Method::POST && req.uri().path() == "/rooms";
    let allowed = guard
        .limiter
        .allow(addr.ip(), RATE_HTTP, guard.limits.http_per_min, Duration::from_secs(60))
        && (!is_create
            || guard.limiter.allow(
                addr.ip(),
                RATE_CREATE,
                guard.limits.create_per_min,
                Duration::from_secs(60),
            ));
    let mut resp = if allowed {
        next.run(req).await
    } else {
        (
            StatusCode::TOO_MANY_REQUESTS,
            Json(serde_json::json!({
                "error": "rate_limited",
                "message": "Too many requests. Wait a minute and try again."
            })),
        )
            .into_response()
    };
    let h = resp.headers_mut();
    let mut set = |name: &'static str, value: &'static str| {
        h.insert(
            axum::http::HeaderName::from_static(name),
            HeaderValue::from_static(value),
        );
    };
    // The Vue app is same-origin; WebRTC media is UDP, not HTTP, so a
    // strict CSP costs nothing. 'unsafe-inline' is only for style
    // attributes Vue sets (tile mirror transform, reaction position).
    set(
        "content-security-policy",
        "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; \
         img-src 'self' data: blob:; media-src 'self' blob:; \
         connect-src 'self' ws: wss:; font-src 'self'; object-src 'none'; \
         base-uri 'self'; frame-ancestors 'none'; form-action 'self'",
    );
    set("x-content-type-options", "nosniff");
    set("x-frame-options", "DENY");
    set("referrer-policy", "no-referrer");
    set(
        "permissions-policy",
        "camera=(self), microphone=(self), display-capture=(self), \
         geolocation=(), payment=(), usb=()",
    );
    set("cross-origin-opener-policy", "same-origin");
    // Ignored over plain HTTP; takes effect behind HTTPS / a proxy.
    set(
        "strict-transport-security",
        "max-age=31536000; includeSubDomains",
    );
    resp
}

/// Per-connection signaling message budget (token bucket).
/// Prevents one client flooding broadcasts to a 1024-person room.
/// The general budget allows a host accept-all burst; chat/reaction/
/// caption additionally pass tighter per-connection budgets in main.rs
/// because each one fans out to every member.
pub struct MsgBudget {
    tokens: f64,
    rate: f64,
    last: Instant,
}

impl MsgBudget {
    pub fn new(per_sec: u32) -> Self {
        Self {
            tokens: (per_sec * 2) as f64,
            rate: per_sec as f64,
            last: Instant::now(),
        }
    }
    pub fn allow(&mut self) -> bool {
        let now = Instant::now();
        self.tokens = (self.tokens + now.duration_since(self.last).as_secs_f64() * self.rate)
            .min(self.rate * 2.0);
        self.last = now;
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokens_are_unique_and_fixed_length() {
        let (a, b) = (token(), token());
        assert_eq!(a.len(), 32);
        assert_ne!(a, b);
        assert!(token_eq(&a, &a));
        assert!(!token_eq(&a, &b));
        assert!(!token_eq("", ""));
        assert!(!token_eq(&a, ""));
    }

    #[test]
    fn rate_limiter_windows() {
        let rl = RateLimiter::default();
        let a: std::net::IpAddr = "1.2.3.4".parse().unwrap();
        let b: std::net::IpAddr = "5.6.7.8".parse().unwrap();
        for _ in 0..3 {
            assert!(rl.allow(a, RATE_HTTP, 3, Duration::from_secs(60)));
        }
        assert!(!rl.allow(a, RATE_HTTP, 3, Duration::from_secs(60)));
        assert!(rl.allow(b, RATE_HTTP, 3, Duration::from_secs(60)));
        assert!(rl.allow(a, RATE_CREATE, 3, Duration::from_secs(60)));
    }

    #[test]
    fn clean_text_strips_controls_and_caps() {
        assert_eq!(clean_text("  a\u{7}b  ", 10), "ab");
        assert_eq!(clean_text("abcdef", 3), "abc");
    }

    #[test]
    fn msg_budget_bursts_then_limits() {
        let mut b = MsgBudget::new(10);
        for _ in 0..20 {
            assert!(b.allow());
        }
        assert!(!b.allow());
    }
}
