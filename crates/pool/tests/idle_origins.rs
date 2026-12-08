//! `origin_idle_timeout` forgets origins without requests and closes their connections; `H1Config::memory` and
//! `H2Config::memory` decide where connections reserve their read buffers.

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming as HyperIncoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use matier_core::buf::{BytesBuf, GlobalPool, Memory, OpaqueMemory};
use matier_core::{Body, ConnMemory, Observer, OriginKey, ScaleReason};
use matier_pool::{Pool, PoolConfig};
use matier_transport::ConnectConfig;
use matier_transport::h1::H1Config;
use matier_transport::h2::H2Config;
use thread_aware::{Thread, ThreadAware};
use tokio::net::TcpListener;

#[derive(Default)]
struct Server {
    accepted: AtomicUsize,
    open: AtomicUsize,
}

/// An HTTP/2 (h2c) or HTTP/1.1 server whose responses take `delay`.
async fn server(h2: bool, delay: Duration) -> (u16, Arc<Server>) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    let st = Arc::new(Server::default());
    let st2 = Arc::clone(&st);
    tokio::spawn(async move {
        loop {
            let Ok((s, _)) = l.accept().await else { return };
            st2.accepted.fetch_add(1, Ordering::SeqCst);
            st2.open.fetch_add(1, Ordering::SeqCst);
            let st = Arc::clone(&st2);
            tokio::spawn(async move {
                let svc = service_fn(move |_req: hyper::Request<HyperIncoming>| async move {
                    if !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }
                    Ok::<_, Infallible>(hyper::Response::new(Full::new(Bytes::from_static(
                        &[b'x'; 2048],
                    ))))
                });
                let io = TokioIo::new(s);
                if h2 {
                    let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                        .serve_connection(io, svc)
                        .await;
                } else {
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(io, svc)
                        .await;
                }
                st.open.fetch_sub(1, Ordering::SeqCst);
            });
        }
    });
    (port, st)
}

#[derive(Default)]
struct Events(std::sync::Mutex<Vec<(usize, ScaleReason)>>);

impl Observer for Events {
    fn pool_scaled(&self, _o: &OriginKey, conns: usize, reason: ScaleReason) {
        self.0.lock().unwrap().push((conns, reason));
    }
}

fn pool(h2: bool, cfg: PoolConfig, memory: ConnMemory, obs: Arc<dyn Observer>) -> Pool {
    Pool::new(
        cfg,
        ConnectConfig {
            http2_prior_knowledge: h2,
            ..ConnectConfig::default()
        },
        H1Config {
            memory: memory.clone(),
            ..H1Config::default()
        },
        H2Config {
            memory,
            ..H2Config::default()
        },
        obs,
    )
}

fn forgetting(h2: bool, timeout: Duration, min: usize, obs: Arc<dyn Observer>) -> Pool {
    pool(
        h2,
        PoolConfig {
            origin_idle_timeout: Some(timeout),
            h2_min_conns_per_origin: min,
            ..PoolConfig::default()
        },
        ConnMemory::default(),
        obs,
    )
}

fn uri(port: u16) -> http::Uri {
    format!("http://127.0.0.1:{port}/x").parse().unwrap()
}

async fn one(p: &Pool, u: &http::Uri) {
    let req = http::Request::get(u.clone()).body(Body::empty()).unwrap();
    let resp = p.send(req).await.unwrap();
    assert_eq!(resp.status(), 200);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(body.len(), 2048);
}

async fn wait_for(what: &str, mut f: impl FnMut() -> bool) {
    let t = Instant::now();
    while !f() {
        assert!(
            t.elapsed() < Duration::from_secs(10),
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_h2_origin_is_forgotten_with_its_minimum_connections() {
    let (port, srv) = server(true, Duration::ZERO).await;
    let u = uri(port);
    let events = Arc::new(Events::default());
    let p = forgetting(true, Duration::from_millis(200), 2, events.clone());

    one(&p, &u).await;
    wait_for("the minimum connections", || {
        p.stats(&u).is_some_and(|s| s.h2_conns == 2)
    })
    .await;

    wait_for("the idle origin to be forgotten", || {
        p.stats(&u).is_none() && srv.open.load(Ordering::SeqCst) == 0
    })
    .await;
    assert_eq!(p.origin_count(), 0);
    assert!(
        events
            .0
            .lock()
            .unwrap()
            .contains(&(0, ScaleReason::Evicted))
    );
    // Not redialed for the minimum once forgotten.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(srv.accepted.load(Ordering::SeqCst), 2);

    // The next request dials the origin again.
    one(&p, &u).await;
    assert!(p.stats(&u).is_some());
    assert!(srv.accepted.load(Ordering::SeqCst) > 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn origin_is_kept_while_a_request_is_in_flight() {
    let (port, srv) = server(true, Duration::from_millis(1000)).await;
    let u = uri(port);
    let p = forgetting(
        true,
        Duration::from_millis(100),
        1,
        Arc::new(Events::default()),
    );

    let request = tokio::spawn({
        let (p, u) = (p.clone(), u.clone());
        async move { one(&p, &u).await }
    });
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(p.stats(&u).is_some(), "forgotten with a request in flight");
    assert_eq!(srv.open.load(Ordering::SeqCst), 1);
    request.await.unwrap();

    wait_for("the origin to be forgotten after the request", || {
        p.stats(&u).is_none() && srv.open.load(Ordering::SeqCst) == 0
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_h1_origin_is_forgotten_and_its_idle_connection_closed() {
    let (port, srv) = server(false, Duration::ZERO).await;
    let u = uri(port);
    let p = forgetting(
        false,
        Duration::from_millis(200),
        1,
        Arc::new(Events::default()),
    );

    one(&p, &u).await;
    assert_eq!(p.stats(&u).unwrap().h1_idle, 1);
    wait_for("the idle origin to be forgotten", || {
        p.stats(&u).is_none() && srv.open.load(Ordering::SeqCst) == 0
    })
    .await;

    one(&p, &u).await;
    assert_eq!(srv.accepted.load(Ordering::SeqCst), 2);
}

#[test]
fn origin_is_forgotten_when_its_first_request_was_built_outside_the_runtime() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let (port, srv) = rt.block_on(server(true, Duration::ZERO));
    let u = uri(port);
    let p = forgetting(
        true,
        Duration::from_millis(200),
        1,
        Arc::new(Events::default()),
    );

    // Adds the origin while no runtime is current, so the sweeper cannot start yet.
    let send = p.send(http::Request::get(u.clone()).body(Body::empty()).unwrap());
    rt.block_on(async {
        let resp = send.await.unwrap();
        let _ = resp.into_body().collect().await.unwrap();
        wait_for("the idle origin to be forgotten", || {
            p.stats(&u).is_none() && srv.open.load(Ordering::SeqCst) == 0
        })
        .await;
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn origins_are_kept_without_origin_idle_timeout() {
    let (port, srv) = server(true, Duration::ZERO).await;
    let u = uri(port);
    let p = pool(
        true,
        PoolConfig::default(),
        ConnMemory::default(),
        Arc::new(Events::default()),
    );

    one(&p, &u).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(p.stats(&u).unwrap().h2_conns, 1);
    assert_eq!(srv.open.load(Ordering::SeqCst), 1);
}

/// Counts reservations and delegates them to a `GlobalPool`.
#[derive(Clone, Debug)]
struct Counting {
    pool: GlobalPool,
    reserved: Arc<AtomicUsize>,
}

impl Memory for Counting {
    fn reserve(&self, min_bytes: usize) -> BytesBuf {
        self.reserved.fetch_add(1, Ordering::SeqCst);
        self.pool.reserve(min_bytes)
    }
}

impl ThreadAware for Counting {
    fn relocate(&mut self, _source: Option<&Thread>, _destination: &Thread) {}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn connections_read_into_the_supplied_memory() {
    for h2 in [false, true] {
        let (port, _srv) = server(h2, Duration::ZERO).await;
        let u = uri(port);
        let reserved = Arc::new(AtomicUsize::new(0));
        let memory = ConnMemory::shared(OpaqueMemory::new(Counting {
            pool: GlobalPool::new(),
            reserved: Arc::clone(&reserved),
        }));
        let p = pool(
            h2,
            PoolConfig::default(),
            memory,
            Arc::new(Events::default()),
        );

        for _ in 0..4 {
            one(&p, &u).await;
        }
        assert!(
            reserved.load(Ordering::SeqCst) > 0,
            "h2={h2}: no read buffer came from the supplied memory"
        );
    }
}
