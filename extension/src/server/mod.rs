//! The broker event loop.

use std::collections::{HashMap, HashSet};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use pgrx::bgworkers::BackgroundWorker;
use pgrx::prelude::*;

use kafgres_codec::framing::{take_frame, FrameError};
use kafgres_codec::generated::fetch_request::FetchRequest;
use kafgres_codec::prelude::*;

use crate::storage::Claim;
use crate::handlers::{self, metadata::ClusterConfig, HandlerError};

mod dispatch;
mod readiness;
pub mod transport;
use transport::Transport;

const READ_CHUNK_BYTES: usize = 65_536;

const MAX_CONN_BUFFER_BYTES: usize = 8 * 1024 * 1024;

/// Bytes, across all connections, that may sit *above* the per-connection free tier: keeps
const MAX_OVERSIZE_TOTAL_BYTES: usize = 256 * 1024 * 1024;

/// Bytes of inbound buffer across all connections, free tiers included. The oversize budget
/// alone bounds only what sits above the tiers; the tiers themselves add up to
/// `MAX_CONNECTIONS × MAX_CONN_BUFFER_BYTES` = 4 GiB, pinnable by opening every connection
/// and leaving a frame one byte short on each. A failed allocation aborts the process, so
/// the aggregate is capped too.
const MAX_INBOUND_TOTAL_BYTES: usize = 512 * 1024 * 1024;

/// How long a connection may wait for inbound budget before it is closed: a client's default
/// `request.timeout.ms`. Also breaks a standoff where every holder is waiting for more.
const MAX_MUTED: Duration = Duration::from_secs(30);

/// Connection ceiling, Kafka's `max.connections`: without it the per-connection buffer cap
const MAX_CONNECTIONS: usize = 512;

/// Requests answered per connection per tick: a pipelining peer must not monopolise the
const MAX_REQUESTS_PER_TICK: usize = 64;

/// Ceiling on simultaneously parked requests, of every kind. Past the cap a Fetch is
const MAX_PARKED: usize = 4096;

/// Longest we will hold a Fetch, whatever the client asked for: `fetch.max.wait.ms` is
const MAX_FETCH_WAIT: Duration = Duration::from_millis(5_000);

/// How long a request may find a table lock held before its connection is closed. Outlasts
/// a vacuum truncation; a `VACUUM FULL` or an operator's `LOCK` may never end.
const MAX_LOCK_RETRY: Duration = Duration::from_secs(10);

/// Retries behind a held table lock back off from one tick to this, so a long hold costs about
/// 20 failed transactions a second rather than one per pass, and a release is seen within it.
const MIN_RETRY_BACKOFF: Duration = Duration::from_millis(5);
const MAX_RETRY_BACKOFF: Duration = Duration::from_millis(50);

/// Failed SASL steps a connection may make before it is dropped.
const MAX_SASL_FAILURES: u32 = 3;

/// How long a connection may stay unauthenticated: what stops silent sockets holding every
const AUTH_DEADLINE: Duration = Duration::from_secs(30);

struct Conn {
    stream: Transport,
    peer: String,
    inbuf: BytesMut,
    /// Ceiling this connection was granted for the current pass. Set by the read pass and
    frame_cap: usize,
    /// Since when reads have been paused for lack of inbound budget.
    muted_since: Option<Instant>,
    /// Bytes admitted from the front of `inbuf`: whole frames, then possibly one bare prefix.
    /// Nothing past it is read, so a partial frame can always complete.
    reserved: usize,
    /// The last admitted step is a 4-byte prefix whose body is not admitted yet.
    prefix_pending: bool,
    /// When bytes last arrived: an admitted frame that stops arriving still holds budget.
    last_read: Instant,
    outbuf: BytesMut,

    next_seq: u64,
    flush_seq: u64,
    /// Completed responses that cannot go out yet because an earlier one is parked: Kafka
    ready: HashMap<u64, BytesMut>,
    /// A produce response is queued whose bytes are not yet on the platter. Only such a
    /// connection holds its acks back; a consumer that never produces keeps its mid-pass flush.
    awaiting_sync: bool,
    /// A request is parked behind a held table lock; later ones wait (Kafka runs them in order).
    retrying: bool,
    /// The peer closed: its buffered requests are still served and their responses discarded.
    peer_closed: bool,
    /// The frame parked to retry, no longer in `reserved`, so counted against budgets here.
    parked_bytes: usize,

    sasl: crate::sasl::SaslState,
    /// Failed SASL steps on this connection: a failed proof leaves the state at
    sasl_failures: u32,
    /// The handshake was v0, so SASL tokens arrive as bare length-prefixed blobs rather
    sasl_raw: bool,
    /// Subject DN of a verified client certificate, once the TLS handshake completes.
    tls_principal: Option<String>,
    /// Whether the certificate has already been looked at; without it an unparseable
    tls_checked: bool,
    opened_at: Instant,
}

impl Conn {
    /// Drain `outbuf` unless a durability barrier holds it; returns false on a fatal write
    /// error. The transport is pumped either way so a TLS handshake keeps moving.
    fn flush_unless_held(&mut self) -> bool {
        if self.peer_closed {
            self.outbuf.clear();
            return true;
        }
        if self.awaiting_sync {
            return self.stream.pump();
        }
        self.flush()
    }

    /// Drain `outbuf`; returns false on a fatal write error. Pumps the transport first,
    fn flush(&mut self) -> bool {
        if !self.stream.pump() {
            return false;
        }
        let mut pos = 0;
        while pos < self.outbuf.len() {
            match self.stream.write(&self.outbuf[pos..]) {
                Ok(0) => return false,
                Ok(n) => pos += n,
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(ref e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => return false,
            }
        }
        let _ = self.outbuf.split_to(pos);
        true
    }

    fn reserve(&mut self) -> u64 {
        let seq = self.next_seq;
        self.next_seq += 1;
        seq
    }

    /// Bytes owed to the peer: written but unflushed, plus completed-but-blocked. `outbuf`
    fn queued_bytes(&self) -> usize {
        self.outbuf.len() + self.ready.values().map(|b| b.len()).sum::<usize>()
    }

    fn complete(&mut self, seq: u64, bytes: BytesMut) {
        self.ready.insert(seq, bytes);
        while let Some(b) = self.ready.remove(&self.flush_seq) {
            self.outbuf.extend_from_slice(&b);
            self.flush_seq += 1;
        }
    }
}

/// What a parked request is waiting for. Fetch, JoinGroup and SyncGroup block by design;
enum Waiting {
    Fetch {
        /// Kept decoded so completion re-runs the same read rather than re-parsing.
        request: FetchRequest,
        /// Partitions this fetch watches, for the append doorbell.
        watching: Vec<(u32, i32)>,
        min_bytes: usize,
    },
    Join { group_id: String, member_id: String },
    Sync { group_id: String, member_id: String },
    /// A request behind a held table lock, dispatched again each pass up to [`MAX_LOCK_RETRY`].
    Retry { request: handlers::Request },
}

struct Parked {
    conn_id: i32,
    seq: u64,
    correlation_id: i32,
    api_key: i16,
    api_version: i16,
    /// The `client.id` from the request header, carried because the response is built long
    client_id: String,
    deadline: Instant,
    waiting: Waiting,
}

struct Server {
    conns: HashMap<i32, Conn>,
    next_id: i32,
    parked: Vec<Parked>,
    /// Partitions appended to since the last completion pass — the doorbell. Without it,
    appended: HashSet<(u32, i32)>,
    /// Groups changed since the last completion pass, keyed like `appended`: a single bool
    groups_changed: HashSet<String>,
    tick: u64,
    /// The last producer sweep filled its batch, so there is more to drop. Drains at a
    producer_backlog: bool,
    /// Partitions the log held at startup still wait for their window rebuild.
    windows_waiting: bool,
    /// Where the round-robin retention sweep resumes. Without it the sweep would only
    retention_cursor: u32,
    /// Client-quota rate windows. A plain map rather than shared memory: the broker is a
    quotas: crate::quota::Meter,
    /// Configured quotas, cached and refreshed on a timer; the hot path must not query
    quota_config: crate::quota::QuotaCache,
    /// TLS, if configured. Built once at startup: a certificate change needs a worker
    tls: Option<crate::tls::TlsSetup>,
    /// ACLs, cached. Refreshed on a timer rather than queried per request.
    acls: crate::acl::AclCache,
    /// Partitions appended to whose bytes are not yet on the platter (distinct from `appended`).
    unsynced: HashSet<(u32, i32)>,
    /// Consecutive passes on which `sync_before_ack` left something unsynced.
    sync_failed_passes: u64,
    /// Frames served since the worker started, read as a "did this pass do anything" edge.
    served: u64,
    /// Whether `tick` advanced on this pass; under the spin loop many passes share one value.
    ticked: bool,
    /// Held so that accept can still drain a client when descriptors run out.
    spare_fd: Option<std::fs::File>,
    /// Connections refused for want of a descriptor since the last log line.
    refused: u64,
    refused_logged: Option<Instant>,
    /// No parked request retries a held table lock before this.
    retry_at: Instant,
    /// The wait before `retry_at`: doubles while the lock stays held, cleared once one gets through.
    retry_backoff: Duration,
}

impl Server {
    /// A retry found a table lock held: wait longer before the next.
    fn back_off(&mut self, now: Instant) {
        self.retry_backoff = (self.retry_backoff * 2).clamp(MIN_RETRY_BACKOFF, MAX_RETRY_BACKOFF);
        self.retry_at = now + self.retry_backoff;
    }
    /// Whether a sweep with this period in ticks is due: once per matching tick, not per pass.
    fn due(&self, every_n_ticks: u64) -> bool {
        self.ticked && self.tick % every_n_ticks == 0
    }
}

/// Set once the broker has raised the leader epochs since shared memory was created, which
/// a crash restart does again: appends from SQL and CDC wait on it rather than land before
/// the torn tail is recovered, under the epoch before the crash.
pub static EPOCHS_RAISED: pgrx::PgAtomic<AtomicBool> =
    unsafe { pgrx::PgAtomic::new(c"kafgres_epochs_raised") };

/// This server start's number, from `kafgres_boot_seq`; valid once `EPOCHS_RAISED` is set.
pub static BOOT_ID: pgrx::PgAtomic<std::sync::atomic::AtomicI64> =
    unsafe { pgrx::PgAtomic::new(c"kafgres_boot_id") };

pub fn sql_boot() -> i64 {
    BOOT_ID.get().load(Ordering::Acquire)
}

/// Wait up to 30 s for the broker to raise the leader epochs, then raise an ERROR.
pub fn wait_for_epochs() {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !EPOCHS_RAISED.get().load(Ordering::Acquire) {
        if Instant::now() >= deadline {
            error!("kafgres: the broker has not taken leader epochs since the server started");
        }
        unsafe {
            pg_sys::pg_usleep(50_000);
            pg_sys::check_for_interrupts!();
        }
    }
}

pub fn run(cfg: ClusterConfig, bind_host: &str, port: u16, tick: Duration) {
    let mut cfg = cfg;
    raise_fd_limit();
    crate::storage::bound_compaction_passes();
    if crate::storage_engine_guc() == "segment" {
        match crate::storage::segment::migrate_time_indexes() {
            Ok(0) => {}
            Ok(n) => log!(
                "kafgres: removed {n} pre-0.3.0 .timeindex file(s); timestamp lookups scan \
                 those segments"
            ),
            // Old-format files would answer timestamp lookups wrongly.
            Err(e) => error!("kafgres: could not remove pre-0.3.0 .timeindex files: {e}"),
        }
        let stale = crate::storage::segment::remove_stale_compactions();
        if stale > 0 {
            log!("kafgres: removed {stale} unfinished compaction file(s) of exited processes");
        }
    }
    // Before anything that can end `run()` early: SQL produce and CDC wait on it.
    let mut epochs_ready = raise_leader_epochs();

    // Before the listener: a broker that was told to serve TLS and cannot must not come
    let tls = match crate::tls_setup() {
        Ok(Some(setup)) => {
            log!(
                "kafgres: TLS enabled, client certificates {:?}",
                setup.client_auth
            );
            Some(setup)
        }
        Ok(None) => None,
        Err(e) => {
            log!("kafgres: TLS is configured but unusable, refusing to start: {e}");
            return;
        }
    };

    let addr = format!("{bind_host}:{port}");
    let listener = match TcpListener::bind(&addr) {
        Ok(l) => {
            if let Err(e) = l.set_nonblocking(true) {
                log!("kafgres: set_nonblocking on listener failed: {e}");
                return;
            }
            log!("kafgres: listening on {addr}");
            l
        }
        Err(e) => {
            log!("kafgres: cannot bind {addr}: {e}");
            return;
        }
    };
    let listener_fd = {
        use std::os::fd::AsRawFd;
        listener.as_raw_fd()
    };

    let mut srv = Server {
        conns: HashMap::new(),
        next_id: 0,
        parked: Vec::new(),
        appended: HashSet::new(),
        groups_changed: HashSet::new(),
        tick: 0,
        producer_backlog: true,
        windows_waiting: true,
        retention_cursor: 0,
        quotas: crate::quota::Meter::default(),
        quota_config: crate::quota::QuotaCache::default(),
        tls,
        acls: crate::acl::AclCache::default(),
        unsynced: HashSet::new(),
        sync_failed_passes: 0,
        served: 0,
        ticked: false,
        spare_fd: std::fs::File::open("/dev/null").ok(),
        refused: 0,
        refused_logged: None,
        retry_at: Instant::now(),
        retry_backoff: Duration::ZERO,
    };

    // Load once before the loop, not just on the first tick: the default snapshot is
    refresh_acls(&mut srv);

    // After recovery has truncated any torn tail, and before serving: a marker pointing
    let mut reconcile_blocked = None;
    let mut markers_reconciled = reconcile_markers(&mut reconcile_blocked);

    // The wait returns as soon as any socket has bytes; `tick` only bounds the sweeps.
    // A pass that served a frame polls again immediately: a pipelining client's next
    // request may already be decrypted into a transport buffer, which readiness cannot
    // see, and complete frames may be waiting in `inbuf` past the per-tick cap.
    let mut readiness = readiness::Readiness::new();
    let mut watched: Vec<(i32, i32, bool, bool)> = Vec::new();
    let mut spin = false;
    let mut next_tick_at = Instant::now();
    loop {
        watched.clear();
        // Write interest only for bytes that may actually go out: a connection held
        // behind the durability barrier would otherwise wake the loop every pass while
        // a failing fsync is retried. Read interest is off while a connection waits for budget,
        // and once the peer closed: a socket at EOF is always readable.
        watched.extend(srv.conns.iter().map(|(id, c)| {
            (
                c.stream.raw_fd(),
                *id,
                c.muted_since.is_none() && !c.peer_closed,
                !c.outbuf.is_empty() && !c.awaiting_sync,
            )
        }));
        watched.sort_unstable_by_key(|w| w.1);
        readiness.sync(listener_fd, &watched);
        if !readiness.wait(if spin { Duration::ZERO } else { tick }) {
            break;
        }
        if BackgroundWorker::sighup_received() {
            crate::reload_config();
            log!("kafgres: SIGHUP, configuration reloaded");
            reload_tls(&mut srv);
            // The advertised address is declared `GucContext::Sighup` but was captured
            cfg = crate::cluster_config();
        }

        // Advanced on the wall clock, never on pass count: counting every pass fires the
        // maintenance sweeps thousands of times a second under the spin loop, and counting
        // only sleeping passes would freeze `tick`, stopping retention and member expiry.
        let now = Instant::now();
        srv.ticked = now >= next_tick_at;
        if srv.ticked {
            srv.tick = srv.tick.wrapping_add(1);
            next_tick_at = now + tick;
            // Here, not per pass: the loop can spin with a zero wait, and this is the one
            // point each tick reliably between transactions.
            crate::dbtx::report_stats();
        }
        // Before anything is served: an unloaded snapshot has `enabled = false`, which
        if !epochs_ready {
            // This branch serves nothing, so stop spinning; the retry below is gated on it.
            spin = false;
            if srv.due(200) {
                epochs_ready = raise_leader_epochs();
            }
            continue;
        }
        // Serving past a stale marker lets a rolled-back batch at its offset read as committed.
        if !markers_reconciled {
            spin = false;
            if srv.due(200) {
                markers_reconciled = reconcile_markers(&mut reconcile_blocked);
            }
            continue;
        }

        let served_before = srv.served;

        refresh_acls(&mut srv);
        accept_new(&listener, &mut srv);
        retry_parked(&mut srv, &cfg);
        poll_connections(&mut srv, &cfg, None);
        drop_unauthenticated(&mut srv);
        expire_group_members(&mut srv);
        expire_producer_state(&mut srv);
        checkpoint_producer_windows(&mut srv);
        expire_consumer_group_members(&srv);
        expire_share_group_state(&srv);
        expire_stale_transactions_tick(&srv);
        retry_fenced(&srv);
        expire_quota_windows(&mut srv);
        refresh_quotas(&mut srv);
        enforce_retention(&mut srv);
        complete_parked(&mut srv, &cfg);
        // The durability barrier: one fsync per partition per pass, amortised across a
        // client's requests in flight. Acks are released only if every owed partition synced;
        // a partial failure leaves the producing connections held and retries next pass.
        if sync_before_ack(&mut srv) {
            for c in srv.conns.values_mut() {
                c.awaiting_sync = false;
            }
        }
        flush_all(&mut srv);

        spin = srv.served != served_before;
    }

    log!(
        "kafgres: SIGTERM received, closing {} connection(s)",
        srv.conns.len()
    );
}

fn accept_new(listener: &TcpListener, srv: &mut Server) {
    loop {
        if srv.conns.len() >= MAX_CONNECTIONS {
            return;
        }
        match listener.accept() {
            Ok((stream, addr)) => {
                if let Err(e) = stream.set_nonblocking(true) {
                    log!("kafgres: set_nonblocking failed for {addr}: {e}");
                    continue;
                }
                let stream = match &srv.tls {
                    Some(setup) => match Transport::tls(stream, setup.config.clone()) {
                        Ok(t) => t,
                        Err(e) => {
                            log!("kafgres: tls setup failed for {addr}: {e}");
                            continue;
                        }
                    },
                    None => Transport::plain(stream),
                };
                // Kafka clients are request/response and latency-sensitive; Nagle
                let _ = stream.set_nodelay(true);
                srv.next_id += 1;
                srv.conns.insert(
                    srv.next_id,
                    Conn {
                        stream,
                        peer: addr.to_string(),
                        inbuf: BytesMut::with_capacity(READ_CHUNK_BYTES),
                        frame_cap: MAX_CONN_BUFFER_BYTES,
                        muted_since: None,
                        reserved: 0,
                        prefix_pending: false,
                        last_read: Instant::now(),
                        awaiting_sync: false,
                        retrying: false,
                        peer_closed: false,
                        parked_bytes: 0,
                        outbuf: BytesMut::new(),
                        next_seq: 0,
                        flush_seq: 0,
                        ready: HashMap::new(),
                        sasl: crate::sasl::SaslState::AwaitingHandshake,
                        sasl_failures: 0,
                        sasl_raw: false,
                        tls_principal: None,
                        tls_checked: false,
                        opened_at: Instant::now(),
                    },
                );
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
            Err(ref e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(ref e) if matches!(e.raw_os_error(), Some(libc::EMFILE) | Some(libc::ENFILE)) => {
                // The listener stays readable while a client waits: free the spare, accept, close.
                srv.spare_fd = None;
                if let Ok((stream, _)) = listener.accept() {
                    drop(stream);
                }
                srv.spare_fd = std::fs::File::open("/dev/null").ok();
                srv.refused += 1;
                if srv.refused_logged.is_none_or(|t| t.elapsed() >= Duration::from_secs(10)) {
                    log!(
                        "kafgres: out of file descriptors; refused {} connection(s)",
                        srv.refused
                    );
                    srv.refused = 0;
                    srv.refused_logged = Some(Instant::now());
                }
                break;
            }
            Err(e) => {
                log!("kafgres: accept error: {e}");
                break;
            }
        }
    }
}

fn poll_connections(srv: &mut Server, cfg: &ClusterConfig, ready: Option<&HashSet<i32>>) {
    let ids: Vec<i32> = srv.conns.keys().copied().collect();
    let mut closed: Vec<i32> = Vec::new();

    // Read the GUC once per pass so reader and framer cannot disagree on the ceiling.
    let requested_cap = crate::max_request_bytes();
    let tier = MAX_CONN_BUFFER_BYTES.min(requested_cap.max(1));
    // Summed once; maintained incrementally below rather than O(connections^2) per pass.
    let mut oversize_total: usize = srv
        .conns
        .values()
        .map(|c| c.claim().saturating_sub(tier))
        .sum();
    let mut inbound_total: usize = srv.conns.values().map(|c| c.claim()).sum();

    for id in ids {
        if let Some(r) = ready {
            let idle = srv
                .conns
                .get(&id)
                .map(|c| c.outbuf.is_empty())
                .unwrap_or(true);
            if !r.contains(&id) && idle {
                continue;
            }
        }

        if srv.conns.get(&id).is_some_and(|c| c.peer_closed) {
            if drain_closed(srv, id, cfg) {
                closed.push(id);
            }
            continue;
        }

        let read_outcome = {
            let conn = match srv.conns.get_mut(&id) {
                Some(c) => c,
                None => continue,
            };
            // Held here as well as at the end of the pass: when an fsync fails,
            // `sync_before_ack` leaves the barrier up to retry, and a flush here would
            // release the acks before that retry.
            if !conn.flush_unless_held() {
                closed.push(id);
                continue;
            }
            // Free tier plus what is left of the shared budgets, own claim excluded.
            let mine = conn.claim();
            let others = oversize_total.saturating_sub(mine.saturating_sub(tier));
            let others_total = inbound_total.saturating_sub(mine);
            // The request limit plus the 4-byte length prefix.
            // Admission checks `reserved`, which a frame parked to retry has already left.
            let budget = tier
                .saturating_add(MAX_OVERSIZE_TOTAL_BYTES.saturating_sub(others))
                .min(requested_cap.max(tier).saturating_add(4))
                .min(MAX_INBOUND_TOTAL_BYTES.saturating_sub(others_total))
                .saturating_sub(conn.parked_bytes);
            // Only a frame over the request limit is refused; others wait for budget.
            conn.frame_cap = requested_cap.max(tier);
            let outcome = read_admitted(conn, budget);
            let outcome = match outcome {
                ReadResult::Ok if conn.muted_since.is_some_and(|t| t.elapsed() > MAX_MUTED) => {
                    ReadResult::Fatal(format!(
                        "waited {}s for inbound budget (kafgres.max_request_bytes, or too many \
                         connections holding partial frames)",
                        MAX_MUTED.as_secs()
                    ))
                }
                ReadResult::Ok if conn.stalled_in_body() && conn.last_read.elapsed() > MAX_MUTED => {
                    ReadResult::Fatal(format!(
                        "no bytes for {}s in the middle of a frame",
                        MAX_MUTED.as_secs()
                    ))
                }
                other => other,
            };
            let mine = conn.claim();
            oversize_total = others + mine.saturating_sub(tier);
            inbound_total = others_total + mine;
            // The certificate does not exist until the handshake finishes; read once and cached.
            if !conn.tls_checked && conn.stream.handshake_done() {
                conn.tls_checked = true;
                if let Some(der) = conn.stream.peer_certificate() {
                    match crate::tls::principal_from_cert(&der) {
                        Some(dn) => {
                            log!("kafgres: {} presented certificate '{dn}'", conn.peer);
                            conn.tls_principal = Some(dn);
                        }
                        // Verified by rustls but unparseable here: refusing beats an authorization decision with nothing to key on.
                        None => log!(
                            "kafgres: {} presented a certificate whose subject could not be parsed",
                            conn.peer
                        ),
                    }
                }
            }
            outcome
        };

        match read_outcome {
            ReadResult::Closed => {
                if let Some(c) = srv.conns.get_mut(&id) {
                    c.peer_closed = true;
                }
                if drain_closed(srv, id, cfg) {
                    closed.push(id);
                }
                continue;
            }
            ReadResult::Fatal(why) => {
                let peer = srv.conns.get(&id).map(|c| c.peer.clone()).unwrap_or_default();
                log!("kafgres: closing {peer}: {why}");
                closed.push(id);
                continue;
            }
            ReadResult::Ok => {}
        }

        if !serve_frames(srv, id, cfg) {
            closed.push(id);
        }
    }

    for id in closed {
        drop_conn(srv, id);
    }
}

/// Serve a closed peer's buffered requests; true once none is complete or awaiting a retry.
fn drain_closed(srv: &mut Server, id: i32, cfg: &ClusterConfig) -> bool {
    if !serve_frames(srv, id, cfg) {
        return true;
    }
    let Some(c) = srv.conns.get(&id) else {
        return true;
    };
    let complete_frame = c.inbuf.len() >= 4 && {
        let len = i32::from_be_bytes([c.inbuf[0], c.inbuf[1], c.inbuf[2], c.inbuf[3]]);
        len >= 0 && c.inbuf.len() >= 4 + len as usize
    };
    !c.retrying && !complete_frame
}

/// Remove a connection and every parked fetch that belonged to it: a parked entry outliving its connection would complete into a closed socket — or, connection ids being reused, another peer's socket.
fn drop_conn(srv: &mut Server, id: i32) {
    srv.conns.remove(&id);
    srv.parked.retain(|p| p.conn_id != id);
}

enum ReadResult {
    Ok,
    Closed,
    Fatal(String),
}

impl Conn {
    /// Bytes counted against the shared inbound budgets.
    fn claim(&self) -> usize {
        self.inbuf.len().max(self.reserved) + self.parked_bytes
    }

    /// Bytes of an admitted body have yet to arrive. Missing bytes that are only the next
    /// prefix mean the connection is idle between requests.
    fn stalled_in_body(&self) -> bool {
        self.inbuf.len() < self.reserved && !(self.prefix_pending && self.inbuf.len() + 4 >= self.reserved)
    }
}

/// Read only admitted bytes. A frame is admitted in two steps, its prefix and then its body
/// once the prefix gives the size, each only within `budget`. A step that does not fit mutes
/// the connection, which then holds only admitted frames and at most one prefix.
fn read_admitted(conn: &mut Conn, budget: usize) -> ReadResult {
    loop {
        if conn.inbuf.len() < conn.reserved {
            let before = conn.inbuf.len();
            match read_available(conn, conn.reserved) {
                ReadResult::Ok if conn.inbuf.len() == before => return ReadResult::Ok,
                ReadResult::Ok => continue,
                other => return other,
            }
        }
        let step = if conn.prefix_pending {
            let p = &conn.inbuf[conn.reserved - 4..conn.reserved];
            i32::from_be_bytes([p[0], p[1], p[2], p[3]]).max(0) as usize
        } else {
            4
        };
        if !admits(conn.reserved, step, budget) {
            conn.muted_since.get_or_insert_with(Instant::now);
            return ReadResult::Ok;
        }
        conn.muted_since = None;
        conn.reserved += step;
        conn.prefix_pending = !conn.prefix_pending;
    }
}

/// Whether a step fits `budget`. An oversized declaration never does; the framer refuses
/// it. An empty body always does: its frame is complete at the prefix, and the framer would
/// take it while still marked pending.
fn admits(reserved: usize, step: usize, budget: usize) -> bool {
    step == 0 || reserved + step <= budget
}

/// Read until the socket would block or `cap` is reached; the rest stays in the socket.
fn read_available(conn: &mut Conn, cap: usize) -> ReadResult {
    let mut chunk = [0u8; READ_CHUNK_BYTES];
    loop {
        if conn.inbuf.len() >= cap {
            return ReadResult::Ok;
        }
        let want = (cap - conn.inbuf.len()).min(READ_CHUNK_BYTES);
        match conn.stream.read(&mut chunk[..want]) {
            Ok(0) => return ReadResult::Closed,
            // rustls, on a TCP close without close_notify: the plaintext before it is whole.
            Err(ref e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                return ReadResult::Closed
            }
            Ok(n) => {
                conn.inbuf.extend_from_slice(&chunk[..n]);
                conn.last_read = Instant::now();
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => return ReadResult::Ok,
            Err(ref e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return ReadResult::Fatal(e.to_string()),
        }
    }
}

fn serve_frames(srv: &mut Server, id: i32, cfg: &ClusterConfig) -> bool {
    for _ in 0..MAX_REQUESTS_PER_TICK {
        let frame = {
            let conn = match srv.conns.get_mut(&id) {
                Some(c) => c,
                None => return false,
            };
            // Held back only for a connection waiting on a durability barrier; this flush lets
            // a pipelining client refill mid-pass and keeps `outbuf` drained between requests.
            if !conn.flush_unless_held() {
                return false;
            }
            if conn.retrying {
                return true;
            }
            if conn.queued_bytes() > MAX_CONN_BUFFER_BYTES {
                // Behind a barrier nothing could have drained, so the backlog was built by
                // this pass: a produce ack with a full-size Fetch behind it. Stop serving
                // the connection until the barrier lifts rather than close it for
                // responses it was not allowed to receive.
                if conn.awaiting_sync {
                    return true;
                }
                log!(
                    "kafgres: {} has {} bytes of undelivered responses; closing",
                    conn.peer,
                    conn.queued_bytes()
                );
                return false;
            }
            // The same cap the reader used: if they disagree, the reader kills mid-frame a connection the framer would have served.
            match take_frame(&mut conn.inbuf, conn.frame_cap.max(1)) {
                Ok(Some(f)) => {
                    conn.reserved -= 4 + f.len();
                    f
                }
                Ok(None) => return true,
                Err(FrameError::Oversized { declared, max }) => {
                    log!(
                        "kafgres: {} declared a {declared}-byte frame (max {max}); closing",
                        conn.peer
                    );
                    return false;
                }
            }
        };

        if !serve_one(srv, id, frame, cfg) {
            return false;
        }
    }
    true
}

fn serve_one(srv: &mut Server, id: i32, frame: Bytes, cfg: &ClusterConfig) -> bool {
    // A v0 handshake switches the connection to unwrapped SASL: same length prefix, but the contents are tokens, not requests.
    if srv
        .conns
        .get(&id)
        .map(|c| c.sasl_raw && !matches!(c.sasl, crate::sasl::SaslState::Authenticated { .. }))
        .unwrap_or(false)
    {
        return serve_raw_sasl(srv, id, &frame);
    }

    let frame_len = frame.len();
    let (req, outcome) = match handlers::parse(frame) {
        Ok(v) => v,
        Err(e) => {
            let peer = srv.conns.get(&id).map(|c| c.peer.clone()).unwrap_or_default();
            log!("kafgres: {peer} sent an unparseable request: {e}");
            return false;
        }
    };

    srv.served = srv.served.wrapping_add(1);

    let seq = match srv.conns.get_mut(&id) {
        Some(c) => c.reserve(),
        None => return false,
    };

    // The gate. Before authentication, only the three APIs that get there are answerable.
    if crate::sasl_required() && !authenticated(srv, id) && !is_pre_auth_api(req.api_key) {
        if let Some(c) = srv.conns.get_mut(&id) {
            log!(
                "kafgres: {} sent api {} before authenticating; closing",
                c.peer,
                req.api_key
            );
            // Flush first: a pipelined SaslAuthenticate error is already queued; dropping it turns a diagnosable rejection into a bare reset.
            c.flush();
        }
        return false;
    }

    static TRACE: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    // Not `is_ok()`: `std::env::var` returns `Ok("")` for a variable that is set but
    if *TRACE.get_or_init(|| {
        std::env::var("KAFGRES_TRACE_API").is_ok_and(|v| !v.is_empty())
    }) {
        log!("kafgres: TRACE api={} v{}", req.api_key, req.api_version);
    }
    let mut out = BytesMut::new();
    let result = if outcome != kafgres_codec::framing::Negotiation::Supported {
        let peer = srv.conns.get(&id).map(|c| c.peer.clone()).unwrap_or_default();
        log!(
            "kafgres: {peer} requested api {} v{} which we do not serve ({outcome:?})",
            req.api_key,
            req.api_version
        );
        handlers::write_unsupported(&mut out, &req, outcome).map(|()| Disposition::Reply)
    } else {
        crate::dbtx::begin_request();
        dispatch::dispatch(&mut out, &req, cfg, srv, id, seq)
    };

    match result {
        Ok(Disposition::Reply) => {
            let over_limit = match srv.conns.get_mut(&id) {
                Some(c) => {
                    c.complete(seq, out);
                    c.sasl_failures >= MAX_SASL_FAILURES
                }
                None => false,
            };
            if over_limit {
                // The response carrying the error code is already queued; flush it so
                if let Some(c) = srv.conns.get_mut(&id) {
                    log!("kafgres: {} failed authentication too often; closing", c.peer);
                    c.flush();
                }
                return false;
            }
            true
        }
        // acks=0 Produce: nobody will read the reply, but the slot must be released or every later response queues behind it.
        Ok(Disposition::NoReply) => {
            if let Some(c) = srv.conns.get_mut(&id) {
                c.complete(seq, BytesMut::new());
            }
            true
        }
        Ok(Disposition::Parked) => true,
        Err(HandlerError::Busy(why)) => park_retry(srv, id, seq, req, frame_len, &why),
        Err(e) => {
            let peer = srv.conns.get(&id).map(|c| c.peer.clone()).unwrap_or_default();
            log!(
                "kafgres: {peer} api {} v{}: {e}",
                req.api_key,
                req.api_version
            );
            false
        }
    }
}

enum Disposition {
    Reply,
    NoReply,
    Parked,
}

/// Park a request behind a held table lock, holding its connection's later ones. False closes.
fn park_retry(
    srv: &mut Server,
    conn_id: i32,
    seq: u64,
    request: handlers::Request,
    frame_len: usize,
    why: &str,
) -> bool {
    let Some(c) = srv.conns.get_mut(&conn_id) else {
        return false;
    };
    let (key, version) = (request.api_key, request.api_version);
    if srv.parked.len() >= MAX_PARKED {
        log!("kafgres: {} api {key} v{version}: {why}, and the parking cap is reached; closing", c.peer);
        return false;
    }
    // Once per request: retries run every pass.
    log!("kafgres: {} api {key} v{version}: {why}; retrying", c.peer);
    c.retrying = true;
    // The whole frame: the body is a slice of its allocation.
    c.parked_bytes = frame_len;
    srv.parked.push(Parked {
        conn_id,
        seq,
        correlation_id: request.correlation_id,
        api_key: request.api_key,
        api_version: request.api_version,
        client_id: request.client_id.clone().unwrap_or_default(),
        deadline: Instant::now() + MAX_LOCK_RETRY,
        waiting: Waiting::Retry { request },
    });
    true
}

/// One unwrapped SASL token, for a connection that handshook at v0: no correlation id and no response header, so a failure closes the connection.
fn serve_raw_sasl(srv: &mut Server, id: i32, token: &[u8]) -> bool {
    let state = conn_sasl(srv, id);
    let stepped = BackgroundWorker::transaction(|| {
        crate::dbtx::contained(|| Ok(crate::sasl::step(&state, token)))
    });

    let (reply, next) = match stepped {
        Ok(Ok((bytes, next))) => (bytes, Some(next)),
        Ok(Err(e)) => {
            let peer = srv.conns.get(&id).map(|c| c.peer.clone()).unwrap_or_default();
            log!("kafgres: {peer} sasl (v0 framing) failed: {e}");
            return false;
        }
        Err(e) => {
            log!("kafgres: sasl transaction failed: {e}");
            return false;
        }
    };

    let c = match srv.conns.get_mut(&id) {
        Some(c) => c,
        None => return false,
    };
    if let Some(next) = next {
        if let crate::sasl::SaslState::Authenticated { principal } = &next {
            log!("kafgres: {} authenticated as '{principal}' (v0 framing)", c.peer);
        }
        c.sasl = next;
    }
    if c.queued_bytes() + reply.len() + 4 > MAX_CONN_BUFFER_BYTES {
        return false;
    }
    c.outbuf.extend_from_slice(&(reply.len() as i32).to_be_bytes());
    c.outbuf.extend_from_slice(&reply);
    true
}

/// APIs answerable before authentication. ApiVersions is on the list because the client must
fn is_pre_auth_api(api_key: i16) -> bool {
    matches!(
        api_key,
        kafgres_codec::header::API_VERSIONS_KEY | SASL_HANDSHAKE_KEY | SASL_AUTHENTICATE_KEY
    )
}

/// Charge a request against its client quota and return the delay to ask for; zero when no quota matches. This reports a delay, it does not enforce one.
fn charge(
    srv: &mut Server,
    rate: crate::quota::Rate,
    conn_id: i32,
    client_id: &str,
    bytes: i64,
) -> i32 {
    if bytes <= 0 {
        return 0;
    }
    if srv.quota_config.is_empty() {
        return 0;
    }
    let principal = principal_of(srv, conn_id).name;
    let Some((entity, quota)) = srv.quota_config.applicable(rate, &principal, client_id) else {
        return 0;
    };
    let now = crate::clock::now_millis();
    srv.quotas.record(rate, &entity, bytes, quota, now)
}

/// Drop quota windows nothing has touched, so a broker that has seen many distinct
fn expire_quota_windows(srv: &mut Server) {
    const EVERY_N_TICKS: u64 = 12_000; // ~60s at the default 5ms tick
    if !srv.due(EVERY_N_TICKS) {
        return;
    }
    let now = crate::clock::now_millis();
    srv.quotas.expire(now);
}

/// Reload the quota table when the cache goes stale, on the tick rather than on a
fn refresh_quotas(srv: &mut Server) {
    if !srv.quota_config.is_stale() {
        return;
    }
    match BackgroundWorker::transaction(|| {
        crate::dbtx::guarded(|| {
            crate::quota::QuotaCache::load().map_err(handlers::HandlerError::Internal)
        })
    }) {
        Ok(fresh) => srv.quota_config = fresh,
        // Keep the previous snapshot: a briefly failing reload should go on limiting.
        Err(e) => {
            srv.quota_config.mark_attempted();
            log!("kafgres: could not reload client quotas: {e}");
        }
    }
}

fn principal_of(srv: &Server, id: i32) -> crate::acl::Principal {
    let conn = match srv.conns.get(&id) {
        Some(c) => c,
        None => return crate::acl::Principal::anonymous(""),
    };
    // Host without the port: an ACL is written against an address, not an ephemeral
    let host = conn
        .peer
        .rsplit_once(':')
        .map(|(h, _)| h.to_string())
        .unwrap_or_else(|| conn.peer.clone());
    // Stripping the port from `[::1]:54321` leaves brackets, and a host-scoped ACL written `::1` never matches.
    let host = host
        .strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .map(|h| h.to_string())
        .unwrap_or(host);
    if let Some(dn) = &conn.tls_principal {
        return crate::acl::Principal::certificate(dn, &host);
    }
    if let crate::sasl::SaslState::Authenticated { principal } = &conn.sasl {
        return crate::acl::Principal::user(principal, &host);
    }
    crate::acl::Principal::anonymous(&host)
}

fn authenticated(srv: &Server, id: i32) -> bool {
    srv.conns
        .get(&id)
        .map(|c| {
            // A verified client certificate authenticates on its own — that is what `SSL` means; no Kafka client offers mTLS and SASL together.
            c.tls_principal.is_some()
                || matches!(c.sasl, crate::sasl::SaslState::Authenticated { .. })
        })
        .unwrap_or(false)
}

const SASL_HANDSHAKE_KEY: i16 = 17;
const SASL_AUTHENTICATE_KEY: i16 = 36;

/// The connection's SASL state, cloned so the handler is not holding a borrow of `srv`
fn conn_sasl(srv: &Server, id: i32) -> crate::sasl::SaslState {
    srv.conns
        .get(&id)
        .map(|c| c.sasl.clone())
        .unwrap_or(crate::sasl::SaslState::AwaitingHandshake)
}

type FetchOutcome = (
    kafgres_codec::generated::fetch_response::FetchResponse,
    Vec<(u32, i32)>,
);

/// Read, and optionally resolve the partitions a park would watch — in one
fn run_fetch(
    request: &FetchRequest,
    authz: &crate::acl::Authz,
    want_watching: bool,
) -> Result<FetchOutcome, HandlerError> {
    BackgroundWorker::transaction(|| {
        crate::dbtx::guarded(|| {
            let store = crate::storage::open();
            let body = handlers::fetch::handle(request, &*store, authz)?;
            let watching = if want_watching {
                handlers::fetch::watched_partitions(request)?
            } else {
                Vec::new()
            };
            Ok((body, watching))
        })
    })
}

/// How long to hold a Fetch, clamped. Zero means answer immediately.
fn fetch_wait(max_wait_ms: i32) -> Duration {
    if max_wait_ms <= 0 {
        Duration::ZERO
    } else {
        Duration::from_millis(max_wait_ms as u64).min(MAX_FETCH_WAIT)
    }
}

/// Evict members that stopped heartbeating, and cut join windows whose deadline passed.
#[derive(Clone, Copy, PartialEq)]
enum GroupKind {
    Classic,
    Consumer,
    Share,
}

/// The member behind a group request parked to retry: alive, only blocked on a table lock.
fn retried_member(req: &handlers::Request) -> Option<(GroupKind, String, String)> {
    use kafgres_codec::generated::heartbeat_request::HeartbeatRequest;
    use kafgres_codec::generated::join_group_request::JoinGroupRequest;
    use kafgres_codec::generated::consumer_group_heartbeat_request::ConsumerGroupHeartbeatRequest;
    use kafgres_codec::generated::share_group_heartbeat_request::ShareGroupHeartbeatRequest;
    use kafgres_codec::generated::sync_group_request::SyncGroupRequest;

    let mut body = req.body.clone();
    let v = req.api_version;
    let (kind, group_id, member_id) = match req.api_key {
        11 => JoinGroupRequest::decode(&mut body, v)
            .ok()
            .map(|r| (GroupKind::Classic, r.group_id, r.member_id))?,
        12 => HeartbeatRequest::decode(&mut body, v)
            .ok()
            .map(|r| (GroupKind::Classic, r.group_id, r.member_id))?,
        14 => SyncGroupRequest::decode(&mut body, v)
            .ok()
            .map(|r| (GroupKind::Classic, r.group_id, r.member_id))?,
        68 => ConsumerGroupHeartbeatRequest::decode(&mut body, v)
            .ok()
            .map(|r| (GroupKind::Consumer, r.group_id, r.member_id))?,
        76 => ShareGroupHeartbeatRequest::decode(&mut body, v)
            .ok()
            .map(|r| (GroupKind::Share, r.group_id, r.member_id))?,
        _ => return None,
    };
    // A first join may not carry a member id yet.
    (!member_id.is_empty()).then_some((kind, group_id, member_id))
}

fn retried_members(srv: &Server, kind: GroupKind) -> Vec<(String, String)> {
    srv.parked
        .iter()
        .filter_map(|p| match &p.waiting {
            Waiting::Retry { request } => retried_member(request),
            _ => None,
        })
        .filter(|(k, _, _)| *k == kind)
        .map(|(_, g, m)| (g, m))
        .collect()
}

fn expire_group_members(srv: &mut Server) {
    const EVERY_N_TICKS: u64 = 100; // ~500ms at the default 5ms tick
    if !srv.due(EVERY_N_TICKS) {
        return;
    }
    let mut awaiting: Vec<(String, String)> = srv
        .parked
        .iter()
        .filter_map(|p| match &p.waiting {
            Waiting::Join {
                group_id,
                member_id,
            }
            | Waiting::Sync {
                group_id,
                member_id,
            } => Some((group_id.clone(), member_id.clone())),
            Waiting::Fetch { .. } | Waiting::Retry { .. } => None,
        })
        .collect();
    awaiting.extend(retried_members(srv, GroupKind::Classic));

    let changed = BackgroundWorker::transaction(|| {
        crate::dbtx::guarded(|| {
            crate::group::touch_parked(&awaiting)?;
            let swept = crate::group::sweep()?;
            let due = crate::group::groups_past_deadline()?;
            Ok((swept, due))
        })
    });
    match changed {
        Ok((swept, due)) => {
            srv.groups_changed.extend(swept);
            srv.groups_changed.extend(due);
        }
        Err(e) => log!("kafgres: group sweep failed: {e}"),
    }
}

/// Drop idempotent-producer state that is idle or over the retained-id ceiling.
fn expire_producer_state(srv: &mut Server) {
    const EVERY_N_TICKS: u64 = 12_000; // ~60s at the default 5ms tick
    const WHILE_DRAINING: u64 = 100; //  ~500ms, same cadence as the group sweep

    // A backlog is drained a batch at a time across many ticks, never in one statement.
    let every = if srv.producer_backlog {
        WHILE_DRAINING
    } else {
        EVERY_N_TICKS
    };
    if !srv.due(every) {
        return;
    }

    let policy = crate::producer_retention();
    let swept = BackgroundWorker::transaction(|| {
        crate::dbtx::guarded(|| crate::producer::sweep(policy).map_err(Into::into))
    });
    match swept {
        Ok(n) => {
            srv.producer_backlog = n >= crate::producer::SWEEP_BATCH as u64;
            if n > 0 {
                log!("kafgres: dropped state for {n} idle or surplus producer(s)");
            }
        }
        Err(e) => {
            // Do not keep retrying at the draining cadence against a statement that just
            srv.producer_backlog = false;
            log!("kafgres: producer sweep failed: {e}");
        }
    }
}

/// Record how far each partition's idempotence window is known complete, and rebuild the
/// windows no produce has needed yet, so a rebuild after the next crash has little to scan.
fn checkpoint_producer_windows(srv: &mut Server) {
    const EVERY_N_TICKS: u64 = 2_000; // ~10s at the default 5ms tick
    const WHILE_REBUILDING: u64 = 100; // ~500ms while startup partitions wait their turn

    let every = if srv.windows_waiting { WHILE_REBUILDING } else { EVERY_N_TICKS };
    if !srv.due(every) {
        return;
    }
    let pass = BackgroundWorker::transaction(|| {
        crate::dbtx::guarded(|| {
            crate::producer::checkpoint_windows(&*crate::storage::open())
                .map_err(HandlerError::Internal)
        })
    });
    match pass {
        Ok(pass) => srv.windows_waiting = pass.waiting > 0,
        Err(e) => {
            // Back to the slow cadence, as the producer sweep does after a failure.
            srv.windows_waiting = false;
            log!("kafgres: window checkpoint failed: {e}");
        }
    }
}

/// Sockets are outside the VFD pool, so a 1024 soft limit runs out near a thousand partitions.
/// Not `ReserveExternalFD` per socket: the wait set's `AcquireExternalFD` would then fail near
/// 325 clients.
fn raise_fd_limit() {
    let mut lim = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
    // SAFETY: plain syscalls on a local struct.
    unsafe {
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) == 0 && lim.rlim_cur < lim.rlim_max {
            let raised = libc::rlimit { rlim_cur: lim.rlim_max, rlim_max: lim.rlim_max };
            if libc::setrlimit(libc::RLIMIT_NOFILE, &raised) != 0 {
                log!("kafgres: could not raise the open file limit from {}", lim.rlim_cur);
            }
        }
    }
}

/// Drop markers past the recovered log end. False only on a held table lock; other failures
/// are logged and serving proceeds.
///
/// Not under `guarded`: its statements lock only the marker and log tables they read, waiting
/// up to `lock_timeout`, so an operator's lock on an unrelated table does not hold serving off.
/// Nothing is being served yet, so the wait stalls no client. `blocked` tracks how long it has
/// been held up, for the log.
fn reconcile_markers(blocked: &mut Option<(Instant, Instant)>) -> bool {
    let outcome = BackgroundWorker::transaction(|| {
        crate::dbtx::atomically_coded(
            || {
                let spi = |e: pgrx::spi::Error| (e.to_string(), false);
                Spi::run("SET LOCAL lock_timeout = '2s'").map_err(spi)?;
                Spi::run("SET LOCAL statement_timeout = '5s'").map_err(spi)?;
                Ok(crate::produce_sql::reconcile_markers(&mut *crate::storage::open()))
            },
            |message, code| {
                (message.to_string(), code == pgrx::PgSqlErrorCode::ERRCODE_LOCK_NOT_AVAILABLE)
            },
        )
    });
    match outcome {
        Ok(n) => {
            if n > 0 {
                log!("kafgres: marker reconciliation dropped {n} orphaned marker(s)");
            }
            if let Some((since, _)) = blocked.take() {
                log!("kafgres: marker reconciliation done after {}s; serving", since.elapsed().as_secs());
            }
            true
        }
        Err((why, true)) => {
            let now = Instant::now();
            let (since, logged) = blocked.get_or_insert((now, now - RECONCILE_LOG_EVERY));
            if now.duration_since(*logged) >= RECONCILE_LOG_EVERY {
                *logged = now;
                log!(
                    "kafgres: not serving yet: marker reconciliation blocked for {}s ({why}); \
                     ACCESS EXCLUSIVE held on: {}",
                    since.elapsed().as_secs(),
                    exclusive_holders()
                );
            }
            false
        }
        Err((why, false)) => {
            log!("kafgres: marker reconciliation failed: {why}");
            true
        }
    }
}

/// How often a blocked startup says so.
const RECONCILE_LOG_EVERY: Duration = Duration::from_secs(10);

/// Every kafgres table someone holds ACCESS EXCLUSIVE on, and who, for an operator to act on.
fn exclusive_holders() -> String {
    let holders = crate::dbtx::contained_tx(|| {
        Ok(Spi::get_one::<String>(
            "SELECT string_agg(DISTINCT format('%s (%s)', c.relname,
                                COALESCE('pid ' || l.pid, 'prepared transaction')), ', ')
               FROM pg_locks l JOIN pg_class c ON c.oid = l.relation
              WHERE l.granted AND l.mode = 'AccessExclusiveLock' AND c.relname LIKE 'kafgres%'",
        )?)
    });
    match holders {
        Ok(Some(h)) => h,
        Ok(None) => "none now".into(),
        Err(e) => format!("unknown ({e})"),
    }
}

/// Every start takes a new leader epoch for every partition (I5). A restart can lose
/// unsynced records whose offsets new produces then reuse; the epoch starts at the recovered
/// log end, so a client that read past it truncates there.
///
/// The timeline is the high half: a diverged primary restarting on its old timeline never
/// reaches the epochs a promotion takes.
fn raise_leader_epochs() -> bool {
    // Once committed, a retry only reconciles: raising again would spend another epoch.
    static RAISED: AtomicBool = AtomicBool::new(false);
    if RAISED.load(Ordering::Relaxed) {
        return reconcile_recovered_tails();
    }
    let result = BackgroundWorker::transaction(|| {
        crate::dbtx::guarded(|| {
            // Once per process: a retried raise must not spend another number.
            static PROCESS_BOOT: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);
            let mut boot = PROCESS_BOOT.load(Ordering::Relaxed);
            // Flushed at commit even with asynchronous commit, or a crash could hand the next
            // start this number along with the xids it reissues. Every attempt: a failed one
            // took the number but flushed nothing.
            pgrx::Spi::run("SET LOCAL synchronous_commit = on")?;
            // Postgres flushes at commit only for a transaction that holds an xid. `nextval` takes
            // one only when it logs ahead, and a retry reuses the number without calling it.
            pgrx::Spi::run("SELECT pg_current_xact_id()")?;
            if boot == 0 {
                boot = pgrx::Spi::get_one("SELECT nextval('kafgres_boot_seq')")?.unwrap_or(0);
                PROCESS_BOOT.store(boot, Ordering::Relaxed);
            }
            // The timeline increments on `pg_promote`.
            let wal_timeline: i32 = pgrx::Spi::get_one(
                "SELECT (('x' || substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8))::bit(32)::int)",
            )?
            .unwrap_or(1);
            let timeline = epoch_timeline(wal_timeline)?;

            let partitions = crate::meta::all_partitions()?;
            let mut store = crate::storage::open();
            let mut raised = 0usize;
            let mut taken = 0usize;
            let mut highest = 0;
            for (topic_id, partition) in partitions {
                // The catalog of a copied database lists the original's partitions too.
                match crate::storage::LogStore::claim_partition(&mut *store, topic_id, partition)
                    .map_err(|e| HandlerError::Internal(e.to_string()))?
                {
                    Claim::Held => {}
                    Claim::Taken => taken += 1,
                    Claim::Another => {
                        log!(
                            "kafgres: WARNING: topic {topic_id} partition {partition} belongs \
                             to another database of this cluster and cannot be written from \
                             this one"
                        );
                        continue;
                    }
                }
                // No per-partition error arm: a lock or statement timeout in here is a
                // failure of the whole raise, retried before anything is served.
                let current = crate::storage::LogStore::leader_epoch(&*store, topic_id, partition)
                    .map_err(|e| HandlerError::Internal(e.to_string()))?;
                let epoch = next_leader_epoch(current, timeline);
                if epoch == current {
                    log!(
                        "kafgres: topic {topic_id} partition {partition} has used every epoch \
                         of timeline {timeline}; its epoch stays {current} until a promotion"
                    );
                }
                highest = highest.max(epoch);
                if crate::storage::LogStore::set_leader_epoch(
                    &mut *store, topic_id, partition, epoch,
                )
                .map_err(|e| HandlerError::Internal(e.to_string()))?
                {
                    raised += 1;
                }
                // A crash can leave window rows for batches the recovered log lost.
                let end = crate::storage::LogStore::high_watermark(&*store, topic_id, partition)
                    .map_err(|e| HandlerError::Internal(e.to_string()))?;
                crate::producer::forget_past(topic_id, partition, end)
                    .map_err(|e| HandlerError::Internal(e.to_string()))?;
                crate::producer::note_startup_end(topic_id, partition, end);
            }
            if taken > 0 {
                log!(
                    "kafgres: recorded {taken} partition directories with no current owner as \
                     this database's; no other database can write them now"
                );
            }
            Ok((highest, raised, boot))
        })
    });

    match result {
        Ok((epoch, 0, boot)) => {
            // Published once committed: a raise that rolls back never exposes its number.
            BOOT_ID.get().store(boot, Ordering::Release);
            log!("kafgres: leader epoch {epoch} already current for every partition");
        }
        Ok((epoch, n, boot)) => {
            BOOT_ID.get().store(boot, Ordering::Release);
            log!("kafgres: took a new leader epoch (up to {epoch}) for {n} partition(s)");
        }
        Err(e) => {
            log!("kafgres: could not raise leader epochs, not serving yet: {e}");
            return false;
        }
    }
    RAISED.store(true, Ordering::Relaxed);
    reconcile_recovered_tails()
}

/// Bring transaction and share-group state in line with the recovered log ends. After the
/// raise has committed, since it appends markers: a rolled-back raise would leave them stamped
/// with an epoch whose recorded start is past them. Appends from SQL and CDC wait on it.
///
/// Each partition in its own subtransaction: one that fails is fenced, so its reads and
/// appends fail, rather than keep the whole node from serving. `retry_fenced` tries again.
fn reconcile_recovered_tails() -> bool {
    // On the table engine, records, abort ranges, and share-group state share Postgres WAL
    // and transactions and cannot diverge (and window_checkpoint stays 0 there).
    if crate::storage_engine_guc() != "segment" {
        EPOCHS_RAISED.get().store(true, Ordering::Release);
        return true;
    }
    use crate::storage::fence;
    let result = BackgroundWorker::transaction(|| {
        crate::dbtx::guarded(|| {
            let mut store = crate::storage::open();
            let mut reconciled = Vec::new();
            for (topic_id, partition) in crate::meta::all_partitions()? {
                if crate::storage::LogStore::claim_partition(&mut *store, topic_id, partition)
                    .map_err(|e| HandlerError::Internal(e.to_string()))?
                    == Claim::Another
                {
                    continue;
                }
                match reconcile_partition(&mut *store, topic_id, partition) {
                    Ok(()) => reconciled.push((topic_id, partition)),
                    Err(e) if fence::fence(topic_id, partition) => log!(
                        "kafgres: could not reconcile topic {topic_id} partition {partition} \
                         with the recovered log, so it is not served until a retry succeeds: {e}"
                    ),
                    Err(e) => {
                        return Err(HandlerError::Internal(format!(
                            "more than {} partitions could not be reconciled; topic {topic_id} \
                             partition {partition}: {e}",
                            fence::MAX_FENCED
                        )));
                    }
                }
            }
            // Not fatal: a leftover directory costs disk, not correctness, as ids are never reused.
            if let Err(e) = crate::storage::LogStore::sweep_orphans(&mut *store) {
                log!("kafgres: could not remove files of dropped partitions: {e}");
            }
            Ok(reconciled)
        })
    });
    match result {
        Ok(reconciled) => {
            // After the commit: a partition is served only once its repair is durable.
            for (topic_id, partition) in reconciled {
                fence::lift(topic_id, partition);
            }
            EPOCHS_RAISED.get().store(true, Ordering::Release);
            true
        }
        Err(e) => {
            log!("kafgres: could not reconcile transactions with the recovered log, not serving yet: {e}");
            false
        }
    }
}

/// Reconcile one partition in a subtransaction, with its fence lifted for the purpose. Its
/// markers are re-appended last, after everything that can fail but the abort-index update,
/// so a rollback rarely leaves one behind; a retry re-appends and records it.
fn reconcile_partition(
    store: &mut dyn crate::storage::LogStore,
    topic_id: u32,
    partition: i32,
) -> Result<(), HandlerError> {
    crate::dbtx::atomically(
        || {
            crate::storage::fence::reconciling(|| {
                let end = crate::storage::LogStore::high_watermark(&*store, topic_id, partition)
                    .map_err(|e| HandlerError::Internal(e.to_string()))?;
                // A share group's position past the recovered end would skip what refills it.
                pgrx::Spi::run_with_args(
                    "UPDATE kafgres_share_offsets
                        SET start_offset = $3
                      WHERE topic_id = $1::oid AND partition = $2 AND start_offset > $3",
                    &[(topic_id as i32).into(), partition.into(), end.into()],
                )?;
                pgrx::Spi::run_with_args(
                    "DELETE FROM kafgres_share_inflight
                      WHERE topic_id = $1::oid AND partition = $2 AND record_offset >= $3",
                    &[(topic_id as i32).into(), partition.into(), end.into()],
                )?;
                crate::handlers::txn::reconcile_transactions(store, topic_id, partition, end)
            })
        },
        |message| HandlerError::Internal(message.to_string()),
    )
}

/// Retry a fenced partition, serving it again once its reconcile commits; a dropped one is
/// simply unfenced. One per pass, the one due soonest, and each backs off to 10 minutes: a
/// retry scans the partition's tail on the worker, and a damaged segment fails it every time.
fn retry_fenced(srv: &Server) {
    use crate::storage::fence;
    use std::cell::RefCell;
    use std::collections::HashMap;
    const EVERY_N_TICKS: u64 = 2_000; // ~10s at the default 5ms tick
    const FIRST: Duration = Duration::from_secs(10);
    const MOST: Duration = Duration::from_secs(600);
    thread_local! {
        static BACKOFF: RefCell<HashMap<(u32, i32), (Instant, Duration)>> =
            RefCell::new(HashMap::new());
    }
    if !srv.due(EVERY_N_TICKS) {
        return;
    }
    let now = Instant::now();
    let fenced = fence::fenced();
    let next = BACKOFF.with(|b| {
        let mut b = b.borrow_mut();
        b.retain(|k, _| fenced.contains(k));
        fenced
            .iter()
            .map(|&k| (k, b.get(&k).map_or(now, |&(at, _)| at)))
            .filter(|&(_, at)| at <= now)
            .min_by_key(|&(_, at)| at)
            .map(|(k, _)| k)
    });
    if let Some((topic_id, partition)) = next {
        let result = BackgroundWorker::transaction(|| {
            crate::dbtx::guarded(|| {
                let exists = crate::meta::all_partitions()?.contains(&(topic_id, partition));
                if exists {
                    reconcile_partition(&mut *crate::storage::open(), topic_id, partition)?;
                }
                Ok(exists)
            })
        });
        match result {
            Ok(true) => {
                fence::lift(topic_id, partition);
                log!("kafgres: reconciled topic {topic_id} partition {partition}; serving it");
            }
            Ok(false) => fence::lift(topic_id, partition),
            Err(e) => {
                let delay = BACKOFF.with(|b| {
                    let mut b = b.borrow_mut();
                    let delay = b.get(&(topic_id, partition)).map_or(FIRST, |&(_, d)| (d * 2).min(MOST));
                    b.insert((topic_id, partition), (now + delay, delay));
                    delay
                });
                log!(
                    "kafgres: topic {topic_id} partition {partition} is still not served, \
                     retrying in {}s: {e}",
                    delay.as_secs()
                );
            }
        }
    }
}

/// The timeline epochs are taken from: the WAL's plus a bias. When the WAL's goes backwards
/// (pg_upgrade, pg_resetwal) the bias moves it one past the last, since the old cluster may
/// still start. With no row yet this may be such a start, so the bias moves past the highest
/// epoch's timeline; on an ordinary start that costs one skipped timeline, once.
fn epoch_timeline(wal_timeline: i32) -> Result<i32, HandlerError> {
    let row: Option<(i32, i32)> = pgrx::Spi::connect(|client| {
        let mut found = None;
        for row in client.select("SELECT last_timeline, bias FROM kafgres_timeline", None, &[])? {
            found = Some((row.get::<i32>(1)?.unwrap_or(1), row.get::<i32>(2)?.unwrap_or(0)));
        }
        Ok::<_, pgrx::spi::Error>(found)
    })?;
    let bias = match row {
        Some((last, bias)) if wal_timeline < last => bias + (last - wal_timeline) + 1,
        Some((_, bias)) => bias,
        None => {
            let highest: i32 =
                pgrx::Spi::get_one("SELECT COALESCE(max(leader_epoch), 0) FROM kafgres_partitions")?
                    .unwrap_or(0);
            if highest == 0 {
                0
            } else {
                (highest / EPOCHS_PER_TIMELINE + 2 - wal_timeline).max(0)
            }
        }
    };
    if row != Some((wal_timeline, bias)) {
        pgrx::Spi::run_with_args(
            "INSERT INTO kafgres_timeline (last_timeline, bias) VALUES ($1, $2)
             ON CONFLICT (only_row) DO UPDATE SET last_timeline = $1, bias = $2",
            &[wal_timeline.into(), bias.into()],
        )?;
    }
    Ok(wal_timeline.saturating_add(bias))
}

/// Epochs a timeline can mint: the low half counts starts, the high half is the timeline.
const EPOCHS_PER_TIMELINE: i32 = 1 << 16;

/// The epoch a start takes after `current`: the next within `timeline`, that timeline's
/// first if `current` is from an earlier one, or `current` when the timeline is used up.
fn next_leader_epoch(current: i32, timeline: i32) -> i32 {
    let base = (timeline - 1).clamp(0, i32::MAX / EPOCHS_PER_TIMELINE) * EPOCHS_PER_TIMELINE;
    if current < base {
        return base;
    }
    if current % EPOCHS_PER_TIMELINE == EPOCHS_PER_TIMELINE - 1 {
        return current;
    }
    current + 1
}

/// Reload the ACL table when the cached snapshot has aged out.
fn refresh_acls(srv: &mut Server) {
    if !srv.acls.is_stale() {
        return;
    }
    let enabled = crate::acls_enabled();
    let supers = crate::superusers();
    let loaded = BackgroundWorker::transaction(|| {
        crate::dbtx::contained(|| crate::acl::AclCache::load(enabled, &supers).map_err(Into::into))
    });
    match loaded {
        Ok(fresh) => srv.acls = fresh,
        // Keep the previous snapshot. Failing open would drop every rule the moment the
        Err(e) => {
            srv.acls.mark_attempted();
            log!("kafgres: acl reload failed, keeping the previous snapshot: {e}");
        }
    }
}

/// Rebuild the TLS configuration after a SIGHUP.
fn reload_tls(srv: &mut Server) {
    match crate::tls_setup() {
        Ok(Some(setup)) => {
            let was = srv.tls.as_ref().map(|t| t.client_auth);
            if was != Some(setup.client_auth) {
                log!(
                    "kafgres: TLS reloaded, client certificates {:?}",
                    setup.client_auth
                );
            }
            srv.tls = Some(setup);
        }
        Ok(None) => {
            if srv.tls.is_some() {
                log!("kafgres: TLS configuration removed; new connections are plaintext");
            }
            srv.tls = None;
        }
        Err(e) => log!("kafgres: TLS reload failed, keeping the previous configuration: {e}"),
    }
}

/// Close connections that have not authenticated within `AUTH_DEADLINE`.
fn drop_unauthenticated(srv: &mut Server) {
    const EVERY_N_TICKS: u64 = 200; // ~1s at the default 5ms tick
    if !srv.due(EVERY_N_TICKS) || !crate::sasl_required() {
        return;
    }
    let now = Instant::now();
    // The same predicate the gate uses, or this reaps exactly the connections mTLS was
    let stale: Vec<i32> = srv
        .conns
        .iter()
        .filter(|(id, c)| {
            !authenticated(srv, **id)
                && !matches!(c.sasl, crate::sasl::SaslState::Authenticated { .. })
                && now.duration_since(c.opened_at) > AUTH_DEADLINE
        })
        .map(|(id, _)| *id)
        .collect();
    for id in stale {
        if let Some(c) = srv.conns.get(&id) {
            log!("kafgres: {} did not authenticate in time; closing", c.peer);
        }
        drop_conn(srv, id);
    }
}

fn expire_share_group_state(srv: &Server) {
    const EVERY_N_TICKS: u64 = 1_000; // ~5s at the default 5ms tick
    if !srv.due(EVERY_N_TICKS) {
        return;
    }
    let alive = retried_members(srv, GroupKind::Share);
    if let Err(e) = BackgroundWorker::transaction(|| {
        crate::dbtx::guarded(|| crate::handlers::share_group::expire(&alive))
    }) {
        log!("kafgres: could not expire share group state: {e}");
    }
}

fn expire_consumer_group_members(srv: &Server) {
    const EVERY_N_TICKS: u64 = 1_000; // ~5s at the default 5ms tick
    if !srv.due(EVERY_N_TICKS) {
        return;
    }
    let alive = retried_members(srv, GroupKind::Consumer);
    if let Err(e) = BackgroundWorker::transaction(|| {
        crate::dbtx::guarded(|| crate::handlers::consumer_group::expire_members(&alive))
    }) {
        log!("kafgres: could not expire consumer group members: {e}");
    }
}

fn expire_stale_transactions_tick(srv: &Server) {
    const EVERY_N_TICKS: u64 = 2_000; // ~10s at the default 5ms tick, matching Kafka
    if !srv.due(EVERY_N_TICKS) {
        return;
    }
    if let Err(e) = BackgroundWorker::transaction(|| {
        crate::dbtx::guarded(crate::handlers::txn::expire_stale_transactions)
    }) {
        log!("kafgres: could not expire stale transactions: {e}");
    }
}

fn enforce_retention(srv: &mut Server) {
    if !srv.due(crate::retention_check_ticks()) {
        return;
    }

    if crate::storage_engine_guc() == "segment" {
        match BackgroundWorker::transaction(|| {
            crate::dbtx::guarded(|| {
                crate::storage::segment::forget_dropped()
                    .map_err(|e| HandlerError::Internal(e.to_string()))
            })
        }) {
            Ok(0) => {}
            Ok(n) => log!("kafgres: closed the files of {n} partition(s) dropped elsewhere"),
            Err(e) => log!("kafgres: could not check for dropped partitions: {e}"),
        }
    }

    let cursor = srv.retention_cursor;
    crate::storage::reset_compaction_budget();
    match BackgroundWorker::transaction(|| {
        crate::dbtx::guarded(|| crate::retention::sweep(cursor).map_err(Into::into))
    }) {
        Ok(batch) => srv.retention_cursor = batch.next,
        Err(e) => {
            srv.retention_cursor = cursor.saturating_add(1);
            log!("kafgres: retention sweep failed past topic {cursor}: {e}");
        }
    }
}

/// Dispatch again each request parked behind a held table lock. Runs before the member
/// sweeps, so a Heartbeat that waited out the lock lands before the member is judged silent.
fn retry_parked(srv: &mut Server, cfg: &ClusterConfig) {
    if !srv.parked.iter().any(|p| matches!(p.waiting, Waiting::Retry { .. })) {
        return;
    }
    let now = Instant::now();
    let (retries, rest): (Vec<Parked>, Vec<Parked>) = std::mem::take(&mut srv.parked)
        .into_iter()
        .partition(|p| matches!(p.waiting, Waiting::Retry { .. }));
    srv.parked = rest;
    let mut still_waiting = Vec::new();
    // Every request takes the same locks, so once one finds them held the rest would too.
    let mut locks_held = now < srv.retry_at;

    for p in retries {
        if !srv.conns.contains_key(&p.conn_id) {
            continue;
        }
        let expired = now >= p.deadline;
        if locks_held && !expired {
            still_waiting.push(p);
            continue;
        }
        let Waiting::Retry { request } = &p.waiting else {
            continue;
        };
        crate::dbtx::begin_request();
        let mut out = BytesMut::new();
        match dispatch::dispatch(&mut out, request, cfg, srv, p.conn_id, p.seq) {
            Err(HandlerError::Busy(_)) if !expired => {
                locks_held = true;
                srv.back_off(now);
                still_waiting.push(p);
                continue;
            }
            Err(e) => {
                let peer = srv.conns.get(&p.conn_id).map(|c| c.peer.clone());
                log!(
                    "kafgres: {} api {} v{}: {e}",
                    peer.unwrap_or_default(),
                    p.api_key,
                    p.api_version
                );
                drop_conn(srv, p.conn_id);
                continue;
            }
            // Parked again (Fetch, Join) under the same `seq`, replacing this entry.
            Ok(Disposition::Parked) => {}
            Ok(Disposition::Reply) | Ok(Disposition::NoReply) => {
                if let Some(c) = srv.conns.get_mut(&p.conn_id) {
                    c.complete(p.seq, out);
                }
            }
        }
        srv.retry_backoff = Duration::ZERO;
        if let Some(c) = srv.conns.get_mut(&p.conn_id) {
            c.retrying = false;
            c.parked_bytes = 0;
        }
    }
    srv.parked.extend(still_waiting);
}

fn complete_parked(srv: &mut Server, _cfg: &ClusterConfig) {
    if srv.parked.is_empty() {
        srv.appended.clear();
        srv.groups_changed.clear();
        return;
    }

    let now = Instant::now();
    let appended = std::mem::take(&mut srv.appended);
    let groups_changed = std::mem::take(&mut srv.groups_changed);

    let pending = std::mem::take(&mut srv.parked);
    let mut still_parked = Vec::with_capacity(pending.len());
    let mut locks_held = false;

    for p in pending {
        if !srv.conns.contains_key(&p.conn_id) {
            continue;
        }
        let expired = now >= p.deadline;
        let may_retry = now < p.deadline + MAX_LOCK_RETRY;
        crate::dbtx::begin_request();

        let encoded = match &p.waiting {
            // Dispatched again by `retry_parked`, earlier in the pass.
            Waiting::Retry { .. } => {
                still_parked.push(p);
                continue;
            }
            Waiting::Fetch {
                request,
                watching,
                min_bytes,
            } => {
                let woken = watching.iter().any(|k| appended.contains(k));
                if !expired && !woken {
                    still_parked.push(p);
                    continue;
                }
                // Stay woken, or the retry waits for the deadline.
                if (locks_held || now < srv.retry_at) && may_retry {
                    srv.appended.extend(watching.iter().copied());
                    still_parked.push(p);
                    continue;
                }
                let authz = crate::acl::Authz {
                    acls: &srv.acls,
                    principal: principal_of(srv, p.conn_id),
                };
                let fetched = run_fetch(request, &authz, false);
                drop(authz);
                match fetched {
                    Ok((mut body, _)) => {
                        if !expired && handlers::fetch::records_bytes(&body) < *min_bytes {
                            still_parked.push(p);
                            continue;
                        }
                        let served = handlers::fetch::records_bytes(&body) as i64;
                        body.throttle_time_ms = charge(
                            srv,
                            crate::quota::Rate::Consumer,
                            p.conn_id,
                            &p.client_id,
                            served,
                        );
                        encode_parked(&p, &body)
                    }
                    Err(HandlerError::Busy(_)) if may_retry => {
                        locks_held = true;
                        srv.back_off(now);
                        srv.appended.extend(watching.iter().copied());
                        still_parked.push(p);
                        continue;
                    }
                    Err(e) => {
                        log!("kafgres: parked fetch failed: {e}");
                        drop_conn(srv, p.conn_id);
                        continue;
                    }
                }
            }

            Waiting::Join {
                group_id,
                member_id,
            } => {
                if !expired && !groups_changed.contains(group_id) {
                    still_parked.push(p);
                    continue;
                }
                let group_id = group_id.clone();
                let member_id = member_id.clone();
                if (locks_held || now < srv.retry_at) && may_retry {
                    srv.groups_changed.insert(group_id);
                    still_parked.push(p);
                    continue;
                }
                let ready = BackgroundWorker::transaction(|| {
                    crate::dbtx::guarded(|| {
                        let g = crate::group::load(&group_id)?;
                        let state = g.as_ref().map(|g| g.state);
                        if state == Some(crate::group::GroupState::PreparingRebalance)
                            && (expired || crate::group::join_window_closed(&group_id)?)
                        {
                            if crate::group::complete_join(&group_id)?.is_err() {
                                return Ok(Some(handlers::join_sync::error_join(
                                    kafgres_codec::ErrorCode::InconsistentGroupProtocol,
                                    member_id.clone(),
                                )));
                            }
                        }
                        let g = crate::group::load(&group_id)?;
                        match g.map(|g| g.state) {
                            Some(crate::group::GroupState::PreparingRebalance) | None => Ok(None),
                            _ => Ok(Some(handlers::join_sync::join_response(
                                &group_id,
                                &member_id,
                            )?)),
                        }
                    })
                });
                match ready {
                    Ok(Some(body)) => encode_parked(&p, &body),
                    Ok(None) => {
                        still_parked.push(p);
                        continue;
                    }
                    Err(HandlerError::Busy(_)) if may_retry => {
                        locks_held = true;
                        srv.back_off(now);
                        srv.groups_changed.insert(group_id);
                        still_parked.push(p);
                        continue;
                    }
                    Err(e) => {
                        log!("kafgres: parked join failed: {e}");
                        drop_conn(srv, p.conn_id);
                        continue;
                    }
                }
            }

            Waiting::Sync {
                group_id,
                member_id,
            } => {
                if !expired && !groups_changed.contains(group_id) {
                    still_parked.push(p);
                    continue;
                }
                let group_id = group_id.clone();
                let member_id = member_id.clone();
                if (locks_held || now < srv.retry_at) && may_retry {
                    srv.groups_changed.insert(group_id);
                    still_parked.push(p);
                    continue;
                }
                let ready = BackgroundWorker::transaction(|| {
                    crate::dbtx::guarded(|| {
                        handlers::join_sync::sync_response(&group_id, &member_id)
                    })
                });
                match ready {
                    Ok(Some(body)) => encode_parked(&p, &body),
                    Ok(None) if !expired => {
                        still_parked.push(p);
                        continue;
                    }
                    Ok(None) => encode_parked(
                        &p,
                        &handlers::join_sync::error_sync(
                            kafgres_codec::ErrorCode::RebalanceInProgress,
                        ),
                    ),
                    Err(HandlerError::Busy(_)) if may_retry => {
                        locks_held = true;
                        srv.back_off(now);
                        srv.groups_changed.insert(group_id);
                        still_parked.push(p);
                        continue;
                    }
                    Err(e) => {
                        log!("kafgres: parked sync failed: {e}");
                        drop_conn(srv, p.conn_id);
                        continue;
                    }
                }
            }
        };

        match encoded {
            Ok(out) => {
                if let Some(c) = srv.conns.get_mut(&p.conn_id) {
                    c.complete(p.seq, out);
                }
            }
            Err(e) => {
                log!("kafgres: encoding a parked response failed: {e}");
                drop_conn(srv, p.conn_id);
            }
        }
    }

    srv.parked = still_parked;
}

fn encode_parked<T: kafgres_codec::Encodable>(
    p: &Parked,
    body: &T,
) -> Result<BytesMut, HandlerError> {
    let mut out = BytesMut::new();
    handlers::write_response(&mut out, p.api_key, p.api_version, p.correlation_id, body)?;
    Ok(out)
}

/// Make every partition appended to this pass durable before its acks are released. A
/// failure here keeps the acks queued; the partition stays in the set and retries next pass.
///
/// Acks stay held while any partition fails; the client's delivery timeout is what surfaces
/// a persistent failure. The log line is rate-limited.
fn sync_before_ack(srv: &mut Server) -> bool {
    if srv.unsynced.is_empty() {
        srv.sync_failed_passes = 0;
        return true;
    }
    let mut store = crate::storage::open();
    let owed: Vec<(u32, i32)> = srv.unsynced.iter().copied().collect();
    let mut failures = Vec::new();
    for (topic, partition) in owed {
        match store.sync_partition(topic, partition) {
            Ok(()) => {
                srv.unsynced.remove(&(topic, partition));
            }
            Err(e) => failures.push(format!("{topic}/{partition}: {e}")),
        }
    }
    if failures.is_empty() {
        srv.sync_failed_passes = 0;
        return true;
    }
    srv.sync_failed_passes = srv.sync_failed_passes.wrapping_add(1);
    if srv.sync_failed_passes == 1 || srv.sync_failed_passes % 1000 == 0 {
        log!(
            "kafgres: fsync before ack failed on {} consecutive pass(es); produce acks are \
             held until it succeeds: {}",
            srv.sync_failed_passes,
            failures.join("; ")
        );
    }
    false
}

fn flush_all(srv: &mut Server) {
    let ids: Vec<i32> = srv.conns.keys().copied().collect();
    for id in ids {
        // A connection still awaiting its durability barrier keeps its responses queued.
        let ok = srv
            .conns
            .get_mut(&id)
            .map(|c| c.flush_unless_held())
            .unwrap_or(true);
        if !ok {
            drop_conn(srv, id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_empty_body_is_admitted_past_an_exhausted_budget() {
        assert!(admits(4, 0, 0));
        assert!(!admits(4, 1, 4));
        assert!(admits(4, 4, 8));
        assert!(!admits(0, 4, 3));
    }

    #[test]
    fn fetch_wait_is_clamped_and_zero_means_now() {
        assert_eq!(fetch_wait(0), Duration::ZERO);
        assert_eq!(fetch_wait(-1), Duration::ZERO);
        assert_eq!(fetch_wait(500), Duration::from_millis(500));
        assert_eq!(fetch_wait(i32::MAX), MAX_FETCH_WAIT);
    }

    #[test]
    fn a_restart_counts_up_and_a_promotion_jumps_above_it() {
        // A 0.2.0 node on timeline 1 at epoch 0 restarts, then restarts again.
        assert_eq!(next_leader_epoch(0, 1), 1);
        assert_eq!(next_leader_epoch(1, 1), 2);
        // A promotion starts above anything the old timeline reached.
        assert_eq!(next_leader_epoch(2, 2), EPOCHS_PER_TIMELINE);
        assert!(next_leader_epoch(EPOCHS_PER_TIMELINE - 2, 1) < next_leader_epoch(0, 2));
        // A 0.2.0 epoch on a later timeline was `timeline - 1`, below the new base.
        assert_eq!(next_leader_epoch(2, 3), 2 * EPOCHS_PER_TIMELINE);
        // A used-up timeline keeps its epoch rather than taking the next timeline's.
        assert_eq!(next_leader_epoch(EPOCHS_PER_TIMELINE - 1, 1), EPOCHS_PER_TIMELINE - 1);
    }
}
