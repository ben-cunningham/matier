//! `matier-pool`: per-origin connection pooling for Matier (PLAN §6).
//!
//! * **Origin map**: a [`papaya`] lock-free hash map `OriginKey -> Arc<OriginPool>`. Lookups are
//!   read-mostly (one insert per origin, and one removal if `origin_idle_timeout` forgets it), papaya reads
//!   take no lock and never write shared cache lines beyond the epoch guard, and the lookup is
//!   allocation-free (borrowed key, FxHash).
//! * **HTTP/1**: LIFO idle stack behind a short `parking_lot::Mutex` (push/pop only, never held
//!   across an await), a connection count, and a FIFO waiter queue (slab-backed linked list, O(1)
//!   cancel) with direct handoff of released connections (or of a freed dial slot) to the oldest
//!   waiter. The liveness probe runs at checkout; the idle timeout is checked lazily.
//! * **HTTP/2**: an `arc_swap` snapshot of handles, power-of-two-choices on `in_flight`,
//!   `try_reserve`, coalesced background dials, and zero-config load-based autoscaling ([`scale`]).
//!
//! The protocol of an origin is learned from the first connection (ALPN / prior knowledge) and
//! cached; concurrent first requests wait for that one connection instead of dialing in parallel.

mod origin;
pub mod scale;
mod waiters;

use std::borrow::Borrow;
use std::future::Future;
use std::hash::{BuildHasherDefault, Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures_util::future::Either;
use matier_core::{Body, Error, ErrorKind, Observer, OriginKey, Protocol, Result, Scheme};
use matier_transport::h1::{H1Config, Release};
use matier_transport::h2::H2Config;
use matier_transport::{ConnectConfig, Incoming};
use rustc_hash::FxHasher;

use origin::{Lease, OriginPool};

/// Pool limits and timeouts.
#[derive(Clone, Debug)]
pub struct PoolConfig {
    /// Idle HTTP/1 connections kept per origin (default 256, the same as `max_conns_per_origin`, so a burst
    /// does not close connections it will want again; `idle_timeout` closes the unused ones). Each idle
    /// connection holds a file descriptor: lower this for clients that talk to many origins.
    pub max_idle_per_origin: usize,
    /// Idle HTTP/1 connections older than this are discarded at checkout, and HTTP/2 connections without
    /// streams for this long are closed (default 90 s).
    pub idle_timeout: Duration,
    /// Connections are retired once they are this old, so traffic follows DNS and load-balancer changes
    /// (default `None`: no limit). HTTP/1 connections are closed when they are next returned or checked out;
    /// an HTTP/2 connection stops taking new streams after its replacement is up and closes once its
    /// in-flight requests finish.
    pub max_connection_lifetime: Option<Duration>,
    /// HTTP/1: maximum connections (in use + idle + dialing) per origin (default 256).
    pub max_conns_per_origin: usize,
    /// Streams per HTTP/2 connection (default 128, or less when the server's `MAX_CONCURRENT_STREAMS` is lower).
    /// Requests beyond it go to another connection, which the pool dials if needed.
    pub h2_target_streams_per_conn: usize,
    /// HTTP/2 connections kept per origin: dialed eagerly once the origin is known to speak h2 and never
    /// scaled below while the pool keeps the origin (default 1; `origin_idle_timeout` closes them along with
    /// the origin). Leave it alone: the pool adds connections under load by itself.
    pub h2_min_conns_per_origin: usize,
    /// HTTP/2 autoscaling ceiling per origin (default: `std::thread::available_parallelism()`; one
    /// connection is one actor task, so more connections than cores cannot add parallelism). Autoscaling
    /// also stays within the tokio runtime's worker count (unless `h2_min_conns_per_origin` is higher). Set equal to
    /// `h2_min_conns_per_origin` to pin the connection count. Replacing a connection past
    /// `max_connection_lifetime` may exceed it by one for a moment. See [`scale`] for the policy.
    pub h2_max_conns_per_origin: usize,
    /// HTTP/2 scale-up thresholds (defaults: the constants in [`scale`]).
    pub h2_scale: scale::ScaleThresholds,
    /// Maximum time a request waits for a connection or stream slot (default 30 s; `None` waits forever).
    /// Failure is `PoolTimeout` with `Recovery::Unprocessed`.
    pub checkout_timeout: Option<Duration>,
    /// An HTTP/2 connection whose peer advertises `SETTINGS_MAX_CONCURRENT_STREAMS = 0` is retired after
    /// this long (default 10 s). Such a connection never counts as capacity and never triggers scale-up.
    pub h2_zero_capacity_drain: Duration,
    /// Forget an origin that has had no request for this long: close its connections, including the
    /// `h2_min_conns_per_origin` ones, and drop its entry, so a client that reaches a new origin per tenant or
    /// per site does not keep a connection and its tasks for every origin it ever used (default `None`: origins
    /// are kept for the client's lifetime). The next request to a forgotten origin dials it again. Checked
    /// every quarter of the timeout (at most every 30 s), so an origin goes up to that much later.
    pub origin_idle_timeout: Option<Duration>,
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            max_idle_per_origin: 256,
            idle_timeout: Duration::from_secs(90),
            max_connection_lifetime: None,
            max_conns_per_origin: 256,
            h2_target_streams_per_conn: 128,
            h2_min_conns_per_origin: 1,
            h2_max_conns_per_origin: scale::default_h2_max_conns(),
            h2_scale: scale::ScaleThresholds::default(),
            checkout_timeout: Some(Duration::from_secs(30)),
            h2_zero_capacity_drain: Duration::from_secs(10),
            origin_idle_timeout: None,
        }
    }
}

pub(crate) struct Shared {
    pub(crate) cfg: PoolConfig,
    pub(crate) connect: ConnectConfig,
    pub(crate) h1: Arc<H1Config>,
    pub(crate) h2: H2Config,
    pub(crate) obs: Arc<dyn Observer>,
    /// The pool, for the `origin_idle_timeout` sweeper.
    pool: std::sync::Weak<PoolInner>,
    /// The sweeper is running (it stops while the map is empty).
    sweeping: AtomicBool,
}

impl Shared {
    /// Starts the `origin_idle_timeout` sweeper unless the timeout is unset or it is running (then this is one
    /// relaxed load). Called when an origin is added and when a request takes the slow path, which always
    /// runs inside the runtime even if the request was built outside it.
    pub(crate) fn ensure_sweeper(&self) {
        let Some(timeout) = self.cfg.origin_idle_timeout else {
            return;
        };
        if self.sweeping.load(Ordering::Relaxed) || self.sweeping.swap(true, Ordering::AcqRel) {
            return;
        }
        let Ok(rt) = tokio::runtime::Handle::try_current() else {
            self.sweeping.store(false, Ordering::Release);
            return;
        };
        let me = self.pool.clone();
        let tick = sweep_tick(timeout);
        drop(rt.spawn(async move {
            loop {
                tokio::time::sleep(tick).await;
                let Some(pool) = me.upgrade() else { return };
                if !pool.sweep(timeout) {
                    pool.shared.sweeping.store(false, Ordering::Release);
                    // An origin may have been added between the sweep and the store.
                    if pool.map.pin().is_empty()
                        || pool.shared.sweeping.swap(true, Ordering::AcqRel)
                    {
                        return;
                    }
                }
            }
        }));
    }
}

/// Snapshot of one origin's pool, for diagnostics and tests.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OriginStats {
    /// Learned protocol (`None` until the first connection).
    pub protocol: Option<Protocol>,
    /// HTTP/1: connections in use + idle + dialing.
    pub h1_total: usize,
    /// HTTP/1: idle connections.
    pub h1_idle: usize,
    /// HTTP/1: queued waiters.
    pub h1_waiters: usize,
    /// HTTP/2: live connections (including draining ones).
    pub h2_conns: usize,
    /// HTTP/2: connections marked draining (not selectable; closing once idle).
    pub h2_draining: usize,
}

// --- allocation-free map lookup ---------------------------------------------------------------

trait KeyParts {
    fn parts(&self) -> (Scheme, &str, u16);
}
struct Key(OriginKey);
impl KeyParts for Key {
    fn parts(&self) -> (Scheme, &str, u16) {
        (self.0.scheme, &self.0.host, self.0.port)
    }
}
struct Probe<'a>(Scheme, &'a str, u16);
impl KeyParts for Probe<'_> {
    fn parts(&self) -> (Scheme, &str, u16) {
        (self.0, self.1, self.2)
    }
}
impl<'a> Borrow<dyn KeyParts + 'a> for Key {
    fn borrow(&self) -> &(dyn KeyParts + 'a) {
        self
    }
}
impl Hash for dyn KeyParts + '_ {
    fn hash<H: Hasher>(&self, state: &mut H) {
        let (s, h, p) = self.parts();
        (s as u8).hash(state);
        h.hash(state);
        p.hash(state);
    }
}
impl PartialEq for dyn KeyParts + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.parts() == other.parts()
    }
}
impl Eq for dyn KeyParts + '_ {}
impl Hash for Key {
    fn hash<H: Hasher>(&self, state: &mut H) {
        <dyn KeyParts as Hash>::hash(self, state);
    }
}
impl PartialEq for Key {
    fn eq(&self, other: &Self) -> bool {
        self.parts() == other.parts()
    }
}
impl Eq for Key {}

struct PoolInner {
    map: papaya::HashMap<Key, Arc<OriginPool>, BuildHasherDefault<FxHasher>>,
    shared: Arc<Shared>,
}

/// Longest wait between two `origin_idle_timeout` sweeps.
const SWEEP_TICK_MAX: Duration = Duration::from_secs(30);

fn sweep_tick(origin_idle_timeout: Duration) -> Duration {
    (origin_idle_timeout / 4).clamp(scale::REAP_TICK_MIN, SWEEP_TICK_MAX)
}

type MapGuard<'g> = papaya::HashMapRef<
    'g,
    Key,
    Arc<OriginPool>,
    BuildHasherDefault<FxHasher>,
    papaya::LocalGuard<'g>,
>;

impl PoolInner {
    /// Allocation-free lookup of an existing origin; `None` for anything unusual or unknown.
    fn lookup<'g>(&self, map: &'g MapGuard<'g>, uri: &http::Uri) -> Option<&'g Arc<OriginPool>> {
        let (scheme, host) = (uri.scheme_str()?, uri.host()?);
        let sch = if scheme.eq_ignore_ascii_case("http") {
            Scheme::Http
        } else if scheme.eq_ignore_ascii_case("https") {
            Scheme::Https
        } else {
            return None;
        };
        if host.bytes().any(|b| b.is_ascii_uppercase()) {
            return None;
        }
        let port = uri.port_u16().unwrap_or_else(|| sch.default_port());
        let probe = Probe(sch, host, port);
        map.get(&probe as &dyn KeyParts)
    }

    fn origin_pool(&self, uri: &http::Uri) -> Result<Arc<OriginPool>> {
        let map = self.map.pin();
        // Fast path: no allocation. Falls back to the full (allocating) parse for anything unusual.
        if let Some(p) = self.lookup(&map, uri) {
            return Ok(Arc::clone(p));
        }
        let key = Key(OriginKey::from_uri(uri)?);
        if let Some(p) = map.get(&key as &dyn KeyParts) {
            return Ok(Arc::clone(p));
        }
        let created = OriginPool::new(key.0.clone(), Arc::clone(&self.shared));
        let p = Arc::clone(map.get_or_insert(key, Arc::clone(&created)));
        drop(map);
        if Arc::ptr_eq(&p, &created) {
            self.shared.ensure_sweeper();
        }
        Ok(p)
    }

    /// The existing pool for the origin of `uri`, without creating one.
    fn existing(&self, uri: &http::Uri) -> Option<Arc<OriginPool>> {
        let map = self.map.pin();
        if let Some(p) = self.lookup(&map, uri) {
            return Some(Arc::clone(p));
        }
        let key = Key(OriginKey::from_uri(uri).ok()?);
        map.get(&key as &dyn KeyParts).map(Arc::clone)
    }

    /// Forgets the origins without a request for `timeout`. False when no origin is left.
    fn sweep(&self, timeout: Duration) -> bool {
        let now = std::time::Instant::now();
        let map = self.map.pin();
        let idle: Vec<Arc<OriginPool>> = map
            .iter()
            .filter(|(_, op)| op.idle_for(now) >= timeout)
            .map(|(_, op)| Arc::clone(op))
            .collect();
        let mut forgotten = Vec::new();
        for op in idle {
            let key = Key(op.key().clone());
            // Checked again at removal: a request that started meanwhile keeps its origin. Only an origin this
            // call removed is forgotten (papaya may evaluate the predicate more than once).
            let removed = map.remove_if(&key, |_, v| {
                Arc::ptr_eq(v, &op) && op.idle_for(now) >= timeout
            });
            if matches!(removed, Ok(Some(_))) {
                forgotten.push(op);
            }
        }
        let left = !map.is_empty();
        drop(map);
        for op in forgotten {
            op.forget();
        }
        left
    }
}

/// The connection pool. Cheap to clone.
#[derive(Clone)]
pub struct Pool {
    inner: Arc<PoolInner>,
}

impl std::fmt::Debug for Pool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Pool").finish_non_exhaustive()
    }
}

impl Pool {
    /// Creates an empty pool.
    #[must_use]
    pub fn new(
        cfg: PoolConfig,
        connect: ConnectConfig,
        h1: H1Config,
        h2: H2Config,
        obs: Arc<dyn Observer>,
    ) -> Self {
        Self {
            inner: Arc::new_cyclic(|pool| PoolInner {
                map: papaya::HashMap::with_hasher(BuildHasherDefault::default()),
                shared: Arc::new(Shared {
                    cfg,
                    connect,
                    h1: Arc::new(h1),
                    h2,
                    obs,
                    pool: pool.clone(),
                    sweeping: AtomicBool::new(false),
                }),
            }),
        }
    }

    /// Sends `req` on a pooled connection (dialing if needed) and returns the response once its
    /// head is available. The returned body returns the connection to the pool when it completes.
    ///
    /// A request that fails on a reused HTTP/1 connection before any response byte (stale
    /// keep-alive race) or with `Recovery::Unprocessed` is retried once on a fresh connection if
    /// its body is replayable (`Empty`/`Full`) and the method is idempotent (or the error is
    /// `Unprocessed`).
    ///
    /// # Errors
    /// Any transport/protocol error, `PoolTimeout` after `checkout_timeout`, `InvalidRequest` for
    /// an unusable URI.
    pub fn send(
        &self,
        req: http::Request<Body>,
    ) -> impl Future<Output = Result<http::Response<Incoming>>> + Send + use<> {
        // HTTP/2 fastest path: borrow the origin and the connection from the map/snapshot guards (no
        // `Arc<OriginPool>` or handle clone) and hand the request straight to the actor.
        {
            let map = self.inner.map.pin();
            if let Some(op) = self.inner.lookup(&map, req.uri())
                && op.is_h2()
            {
                let snap = op.h2_snapshot();
                if let Some((handle, slot)) = op.h2_pick_in(&snap) {
                    return Either::Right(Either::Left(handle.send(slot, req)));
                }
            }
        }
        let op = match self.inner.origin_pool(req.uri()) {
            Ok(op) => op,
            Err(e) => return Either::Left(std::future::ready(Err(e))),
        };
        // HTTP/2 hot path: the lease is taken synchronously and the request is moved into the actor's
        // inbox immediately; the returned `ResponseFuture` is a small `'static` future (no Box).
        match op.try_fast(false) {
            Some(Lease::H2(handle, slot)) => Either::Right(Either::Left(handle.send(slot, req))),
            lease => Either::Right(Either::Right(send_on(op, req, lease))),
        }
    }

    /// Diagnostics for the origin of `uri`: `None` when the pool has no entry for it (never used, or
    /// forgotten after `origin_idle_timeout`). Never creates one.
    #[must_use]
    pub fn stats(&self, uri: &http::Uri) -> Option<OriginStats> {
        self.inner.existing(uri).map(|p| p.stats())
    }

    /// Origins the pool currently keeps an entry (and possibly connections) for.
    #[must_use]
    pub fn origin_count(&self) -> usize {
        self.inner.map.len()
    }
}

#[allow(
    clippy::manual_async_fn,
    reason = "async fn would store `req` twice (future size budget)"
)]
/// General path (HTTP/1, slow acquisition, retries). An `async move` block rather than an
/// `async fn` so `req` is stored once in the future (async-fn parameters are copied into locals).
fn send_on(
    op: Arc<OriginPool>,
    mut req: http::Request<Body>,
    mut lease: Option<Lease>,
) -> impl Future<Output = Result<http::Response<Incoming>>> + Send {
    async move {
        let replayable = !matches!(req.body(), Body::Stream(_));
        let idempotent = matier_transport::h1::is_idempotent(req.method());
        let mut fresh = false;
        let mut retried = false;
        loop {
            let l = match lease.take() {
                Some(l) => l,
                None => match op.try_fast(fresh) {
                    Some(l) => l,
                    None => op.acquire_slow(fresh).await?,
                },
            };
            let result = match l {
                Lease::H1(conn) => {
                    conn.send_mut(&mut req, Arc::clone(&op) as Arc<dyn Release>)
                        .await
                }
                // HTTP/2 consumes the request, so it cannot be retried here (needs a clone).
                Lease::H2(handle, slot) => {
                    return handle.send(slot, req).await;
                }
            };
            match result {
                Ok(resp) => return Ok(resp),
                Err(e) if !retried && replayable => {
                    let stale = matier_transport::h1::is_stale_keepalive(&e);
                    let unprocessed = e.recovery() == matier_core::Recovery::Unprocessed;
                    if unprocessed || (stale && idempotent) {
                        retried = true;
                        fresh = stale;
                        continue;
                    }
                    return Err(e);
                }
                Err(e) => return Err(e),
            }
        }
    }
}

pub(crate) fn dial_error(kind: ErrorKind, msg: String) -> Error {
    Error::with_source(kind, matier_core::Recovery::Unprocessed, msg)
}
