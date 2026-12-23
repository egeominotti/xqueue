//! Linux thread-per-core `io_uring` TCP server (`SO_REUSEPORT`, CPU pinning, `eventfd` bridge).
//! Pure-Rust `io-uring` crate (zero `liburing` C dependency; static `musl` compatible).

mod bridge;
mod bridge_durable;
mod buf_ring;
mod conn;
mod conn_fast;
mod conn_flush;
mod conn_frames;
mod conn_reply;
mod mesh;
mod mesh_encode;
mod mesh_squash;
mod spsc;
mod worker;
mod worker_arm;
mod worker_io;

use crate::security::{AuthValidator, ProtocolRateLimiter};
use crate::tcp::server::TcpServerConfig;
use crate::tcp_dispatch::ConnectionCounters;
use bridge::{BridgeEvent, EventFdNotifier};
use bridge_durable::DurableWriter;
use io_uring::IoUring;
use mesh::CoreMesh;
use parking_lot::Mutex;
use socket2::{Domain, Protocol, Socket, Type};
use std::collections::VecDeque;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener as StdTcpListener, ToSocketAddrs};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::thread::JoinHandle;
use xqueue_core::error::XQueueError;
use xqueue_engine::backend::{BrokerBackend, PrometheusBackupMetrics};

const RING_ENTRIES: u32 = 1024;

pub(crate) static URING_NEXT_CONN_ID: AtomicU64 = AtomicU64::new(1);

pub(crate) struct UringShared {
    pub(crate) backend: Arc<dyn BrokerBackend>,
    pub(crate) counters: Arc<ConnectionCounters>,
    pub(crate) draining: Arc<AtomicBool>,
    pub(crate) backup_metrics: Arc<Mutex<PrometheusBackupMetrics>>,
    pub(crate) auth: Arc<AuthValidator>,
    pub(crate) rate_limiter: Arc<ProtocolRateLimiter>,
    pub(crate) auth_timeout_ms: u64,
    pub(crate) max_connections: usize,
    pub(crate) active_conns: Arc<AtomicUsize>,
    pub(crate) stop_flag: Arc<AtomicBool>,
    pub(crate) tokio_handle: tokio::runtime::Handle,
    pub(crate) teardown_tasks: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>,
    durable_writer: Arc<DurableWriter>,
}

pub(crate) struct UringServerHandle {
    pub(crate) local_addr: Option<SocketAddr>,
    pub(crate) worker_count: usize,
    pub(crate) pbuf_enabled: bool,
    stop_flag: Arc<AtomicBool>,
    notifiers: Vec<Arc<EventFdNotifier>>,
    threads: Vec<JoinHandle<()>>,
    teardown_tasks: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>,
    durable_writer: Arc<DurableWriter>,
}

impl UringServerHandle {
    pub(crate) async fn stop(self) {
        self.stop_flag.store(true, Ordering::Release);
        for n in &self.notifiers {
            n.force_wake();
        }
        let threads = self.threads;
        let dw = self.durable_writer;
        let _ = tokio::task::spawn_blocking(move || {
            for h in threads {
                let _ = h.join();
            }
            dw.stop();
        })
        .await;
        let tasks: Vec<_> = self.teardown_tasks.lock().drain(..).collect();
        for t in tasks {
            let _ = tokio::time::timeout(std::time::Duration::from_secs(2), t).await;
        }
    }
}

/// Attempt to build a single per-core `IoUring` on the owning worker thread using
/// Seastar/Dragonfly optimal flags (`SINGLE_ISSUER` + `DEFER_TASKRUN` + `SUBMIT_ALL` on Linux 6.1+,
/// falling back to `COOP_TASKRUN` on 6.0 and `IoUring::new` on 5.10-5.19).
pub(super) fn create_worker_ring() -> std::io::Result<IoUring> {
    IoUring::builder()
        .setup_single_issuer()
        .setup_defer_taskrun()
        .setup_submit_all()
        .build(RING_ENTRIES)
        .or_else(|_| {
            IoUring::builder()
                .setup_single_issuer()
                .setup_coop_taskrun()
                .build(RING_ENTRIES)
        })
        .or_else(|_| IoUring::new(RING_ENTRIES))
}

fn create_eventfd() -> std::io::Result<OwnedFd> {
    let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC) };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

fn bind_reuseport_listener(addr: SocketAddr) -> std::io::Result<StdTcpListener> {
    let domain = if addr.is_ipv6() { Domain::IPV6 } else { Domain::IPV4 };
    let sock = Socket::new(domain, Type::STREAM, Some(Protocol::TCP))?;
    sock.set_reuse_address(true)?;
    let one: libc::c_int = 1;
    let rc = unsafe {
        libc::setsockopt(
            sock.as_raw_fd(), libc::SOL_SOCKET, libc::SO_REUSEPORT,
            (&one as *const libc::c_int).cast::<libc::c_void>(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    if rc != 0 { return Err(std::io::Error::last_os_error()); }
    if addr.is_ipv6() { let _ = sock.set_only_v6(false); }
    sock.bind(&addr.into())?;
    sock.listen(4096)?;
    Ok(StdTcpListener::from(sock))
}

fn pin_thread_to_core(core_idx: usize) {
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_ZERO(&mut set);
        libc::CPU_SET(core_idx, &mut set);
        let _ = libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set);
    }
}

/// Start the Linux thread-per-core `io_uring` TCP server.
/// Pre-allocates ALL per-core `IoUring` rings and `SO_REUSEPORT` listeners before spawning
/// any worker threads so `Auto` mode can cleanly fall back to Tokio if any ring fails (`ENOMEM`/`EPERM`).
pub(crate) fn start_uring_tcp_server(
    cfg: &TcpServerConfig,
    backend: Arc<dyn BrokerBackend>,
    counters: Arc<ConnectionCounters>,
    draining: Arc<AtomicBool>,
    backup_metrics: Arc<Mutex<PrometheusBackupMetrics>>,
) -> Result<UringServerHandle, XQueueError> {
    let cpus = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    // Cap default workers to 8 so high-core servers stay within one L3 CCD and keep idle RSS low.
    let worker_count = cfg.tcp_workers.unwrap_or_else(|| cpus.clamp(1, 8));

    let bind_spec = format!("{}:{}", cfg.host, cfg.port);
    let initial_addr = bind_spec
        .to_socket_addrs()
        .map_err(|e| XQueueError::Internal(format!("Resolve {bind_spec} failed: {e}")))?
        .next()
        .ok_or_else(|| XQueueError::Internal(format!("No socket address for {bind_spec}")))?;

    // 1. Quick probe to fail fast before binding sockets if kernel/seccomp disables io_uring.
    drop(
        create_worker_ring()
            .map_err(|e| XQueueError::Internal(format!("io_uring probe failed: {e}")))?,
    );

    // 2. Bind first SO_REUSEPORT listener (resolving port 0 ephemeral port) then remaining N-1.
    let first_listener = bind_reuseport_listener(initial_addr)
        .map_err(|e| XQueueError::Internal(format!("SO_REUSEPORT bind {initial_addr} failed: {e}")))?;
    let local_addr = first_listener.local_addr().ok();
    let bound_addr = local_addr.unwrap_or(initial_addr);

    let mut listeners = Vec::with_capacity(worker_count);
    listeners.push(first_listener);
    for _ in 1..worker_count {
        listeners.push(bind_reuseport_listener(bound_addr).map_err(|e| {
            XQueueError::Internal(format!("SO_REUSEPORT bind {bound_addr} failed: {e}"))
        })?);
    }

    // 3. Create per-core eventfds and inboxes.
    let mut eventfds = Vec::with_capacity(worker_count);
    let mut notifiers = Vec::with_capacity(worker_count);
    let mut inboxes = Vec::with_capacity(worker_count);
    for _ in 0..worker_count {
        let efd = create_eventfd()
            .map_err(|e| XQueueError::Internal(format!("eventfd create failed: {e}")))?;
        let raw_efd = efd.as_raw_fd();
        eventfds.push(efd);
        notifiers.push(Arc::new(EventFdNotifier::new(raw_efd)));
        inboxes.push(Arc::new(Mutex::new(VecDeque::<BridgeEvent>::new())));
    }

    let stop_flag = Arc::new(AtomicBool::new(false));
    let teardown_tasks = Arc::new(Mutex::new(Vec::new()));
    let durable_writer = Arc::new(DurableWriter::new(Arc::clone(&backend)));
    let shared = Arc::new(UringShared {
        backend,
        counters,
        draining,
        backup_metrics,
        auth: Arc::clone(&cfg.auth),
        rate_limiter: Arc::clone(&cfg.rate_limiter),
        auth_timeout_ms: cfg.auth_timeout_ms,
        max_connections: cfg.max_connections.max(1),
        active_conns: Arc::new(AtomicUsize::new(0)),
        stop_flag: Arc::clone(&stop_flag),
        tokio_handle: tokio::runtime::Handle::current(),
        teardown_tasks: Arc::clone(&teardown_tasks),
        durable_writer: Arc::clone(&durable_writer),
    });

    // 4. Spawn pinned worker threads with lock-free N x N SPSC core mesh and optional
    //    `IORING_REGISTER_PBUF_RING` multishot receive buffer rings.
    let mesh = Arc::new(CoreMesh::new(notifiers.clone()));
    let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel::<Result<bool, String>>(worker_count);
    let mut threads = Vec::with_capacity(worker_count);
    for (idx, (listener, (efd, inbox))) in listeners
        .into_iter()
        .zip(eventfds.into_iter().zip(inboxes))
        .enumerate()
    {
        let shared_c = Arc::clone(&shared);
        let notifier_c = Arc::clone(&notifiers[idx]);
        let mesh_c = Arc::clone(&mesh);
        let rtx = ready_tx.clone();
        let core_id = idx % cpus;
        let handle = std::thread::Builder::new()
            .name(format!("xq-uring-{idx}"))
            .spawn(move || {
                pin_thread_to_core(core_id);
                worker::run_worker(idx, listener, efd, inbox, notifier_c, mesh_c, shared_c, rtx);
            })
            .map_err(|e| XQueueError::Internal(format!("spawn uring worker failed: {e}")))?;
        threads.push(handle);
    }
    drop(ready_tx);

    let mut init_err: Option<String> = None;
    let mut pbuf_all = true;
    for _ in 0..worker_count {
        match ready_rx.recv() {
            Ok(Ok(pbuf)) => {
                pbuf_all &= pbuf;
            }
            Ok(Err(e)) => {
                if init_err.is_none() {
                    init_err = Some(e);
                }
            }
            Err(_) => {
                if init_err.is_none() {
                    init_err = Some("io_uring worker exited before reporting ready".into());
                }
            }
        }
    }
    if let Some(err) = init_err {
        stop_flag.store(true, Ordering::Release);
        for n in &notifiers {
            n.force_wake();
        }
        for h in threads {
            let _ = h.join();
        }
        return Err(XQueueError::Internal(err));
    }

    Ok(UringServerHandle {
        local_addr,
        worker_count,
        pbuf_enabled: pbuf_all,
        stop_flag,
        notifiers,
        threads,
        teardown_tasks,
        durable_writer,
    })
}

pub(super) fn extract_peer_ip(storage: &libc::sockaddr_storage) -> String {
    unsafe {
        if storage.ss_family as i32 == libc::AF_INET {
            let s: &libc::sockaddr_in = &*(storage as *const _ as *const libc::sockaddr_in);
            return IpAddr::V4(Ipv4Addr::from(u32::from_be(s.sin_addr.s_addr))).to_string();
        }
        if storage.ss_family as i32 == libc::AF_INET6 {
            let s: &libc::sockaddr_in6 = &*(storage as *const _ as *const libc::sockaddr_in6);
            return IpAddr::V6(Ipv6Addr::from(s.sin6_addr.s6_addr)).to_string();
        }
    }
    "127.0.0.1".to_string()
}
