//! Agent Stats resident service and read client.
mod api;
mod codex;
mod config;
mod fold;
mod histogram;
mod http;
mod normalize;
mod prices;
mod quota;
mod rollup;
mod socket;
mod store;
mod task;
mod taskread;
mod taskstore;
#[cfg(test)]
mod tasktests;

pub(crate) use api::{Bucket, Checks, Group, Operation, Rating, Reason, Tier, Verdict, Window};
use config::Config;
use ring::{digest, hmac};
use serde_json::{Value, json};
pub(crate) use socket::call;
use std::{
    collections::BTreeMap,
    fmt,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    net::TcpListener,
    sync::{Semaphore, mpsc, oneshot},
    task::JoinSet,
};

pub(crate) const SOCKET: &str = config::SOCKET;
const HOUR_NS: i64 = 3_600_000_000_000;
const RETENTION_NS: i64 = 30 * 24 * HOUR_NS;
/// Ratings are kept in full for 30 days, then folded into daily aggregates kept 400 days.
const RATING_RETENTION_NS: i64 = RETENTION_NS;
const MAX_SOCKET_CONNECTIONS: usize = 16;
const HTTP_CONNECTION_HEADROOM: usize = 16;

/// Stable diagnostic code with no request, path or credential data.
#[derive(Debug)]
pub(crate) struct Error(&'static str);

impl Error {
    /// Read the stable code for caller-specific recovery.
    pub(crate) fn code(&self) -> &'static str {
        self.0
    }
}

impl fmt::Display for Error {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str(self.0)
    }
}

/// Monotonic, process-local event count.
#[derive(Default)]
struct Count(AtomicU64);

impl Count {
    /// Increment without coordinating unrelated counters.
    fn add(&self, n: usize) {
        self.0.fetch_add(n as u64, Ordering::Relaxed);
    }

    /// Observe the current counter.
    fn get(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

/// Admission, normalization and storage outcomes.
#[derive(Default)]
struct Counters {
    inserted: Count,
    duplicate: Count,
    ignored: Count,
    invalid: Count,
    expired: Count,
    pruned: Count,
    unauthorized: Count,
    socket_denied: Count,
    unsupported: Count,
    malformed: Count,
    oversize: Count,
    overloaded: Count,
    connection_dropped: Count,
    write_failed: Count,
    write_failed_records: Count,
    disk_full: Count,
    retention_failed: Count,
    ratings_recorded: Count,
    ratings_denied: Count,
    rollup_upserts: Count,
    rollup_backfill_days: Count,
    pruned_rollups: Count,
    tasks_inserted: Count,
    tasks_updated: Count,
    tasks_unchanged: Count,
    tasks_stale: Count,
    tasks_expired: Count,
    tasks_invalid: Count,
    denied_task_writes: Count,
    tasks_folded: Count,
    ratings_folded: Count,
    prices_invalid: Count,
    quota_polls: Count,
    quota_poll_failures: Count,
    quota_cycles_finalized: Count,
}

impl Counters {
    /// Snapshot independent counters for the versioned status response.
    fn snapshot(&self) -> Value {
        json!({
            "inserted_records": self.inserted.get(), "duplicate_records": self.duplicate.get(),
            "ignored_records": self.ignored.get(), "invalid_records": self.invalid.get(),
            "expired_records": self.expired.get(), "pruned_records": self.pruned.get(),
            "unauthorized_requests": self.unauthorized.get(), "denied_socket_peers": self.socket_denied.get(),
            "unsupported_requests": self.unsupported.get(), "malformed_requests": self.malformed.get(),
            "oversize_requests": self.oversize.get(), "overloaded_requests": self.overloaded.get(),
            "dropped_connections": self.connection_dropped.get(), "failed_write_batches": self.write_failed.get(),
            "failed_write_records": self.write_failed_records.get(), "disk_full_batches": self.disk_full.get(),
            "failed_retention_batches": self.retention_failed.get(),
            "ratings_recorded": self.ratings_recorded.get(), "denied_ratings": self.ratings_denied.get(),
            "rollup_upserts": self.rollup_upserts.get(), "rollup_backfill_days": self.rollup_backfill_days.get(),
            "pruned_rollups": self.pruned_rollups.get(),
            "tasks_inserted": self.tasks_inserted.get(), "tasks_updated": self.tasks_updated.get(),
            "tasks_unchanged": self.tasks_unchanged.get(), "tasks_stale": self.tasks_stale.get(),
            "tasks_expired": self.tasks_expired.get(), "tasks_invalid": self.tasks_invalid.get(),
            "denied_task_writes": self.denied_task_writes.get(), "tasks_folded": self.tasks_folded.get(),
            "ratings_folded": self.ratings_folded.get(), "prices_invalid": self.prices_invalid.get(),
            "quota_polls": self.quota_polls.get(), "quota_poll_failures": self.quota_poll_failures.get(),
            "quota_cycles_finalized": self.quota_cycles_finalized.get(),
        })
    }
}

/// Writer messages carry projected rows and a commit receipt, or one bounded expiry pass.
enum Write {
    Batch(normalize::Batch, oneshot::Sender<Result<(), Error>>),
    /// One rating and the time it is recorded at; the reply says whether an earlier rating was replaced.
    Rating(Box<Rating>, i64, oneshot::Sender<Result<bool, Error>>),
    /// One validated task record and the time it is received at; the reply is its effect and the
    /// revision stored afterwards.
    Task(
        Box<task::Checked>,
        i64,
        oneshot::Sender<Result<(taskstore::Upsert, u64), Error>>,
    ),
    /// Independent, validated window and plan reads from Agent Quota.
    Quota {
        polls: Option<Vec<quota::Poll>>,
        plans: Option<BTreeMap<String, quota::Plan>>,
        now: i64,
    },
    Expire,
}

/// Service resources shared by admitted connections.
struct State {
    config: Config,
    database: PathBuf,
    token_hash: digest::Digest,
    digest_key: hmac::Key,
    writer: mpsc::Sender<Write>,
    requests: Semaphore,
    reads: Arc<Semaphore>,
    counters: Arc<Counters>,
    prices: Arc<prices::Prices>,
}

/// Read Unix time in nanoseconds for window and retention decisions.
fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| i64::try_from(duration.as_nanos()).ok())
        .unwrap_or(0)
}

/// Own the SQLite connection until all admitted write messages have completed.
fn writer(
    mut conn: rusqlite::Connection,
    mut queue: mpsc::Receiver<Write>,
    counters: &Counters,
    prices: &prices::Prices,
) {
    let mut pairing = codex::Pairing::default();
    // Refresh from retained data on the first successful window poll after startup.
    let mut quota_dirty = true;
    let mut quota_prices = None;
    while let Some(message) = queue.blocking_recv() {
        match message {
            Write::Batch(mut batch, reply) => {
                let result = store::insert(&mut conn, &mut pairing, &mut batch).map(|stored| {
                    counters.inserted.add(stored.inserted);
                    counters.duplicate.add(stored.duplicate);
                    counters.rollup_upserts.add(stored.rollup_upserts);
                });
                if let Err(error) = &result {
                    counters.write_failed.add(1);
                    counters.write_failed_records.add(batch.sample_count());
                    if error.0 == "disk_full" {
                        counters.disk_full.add(1);
                    }
                }
                let _ = reply.send(result);
            }
            Write::Rating(rating, now, reply) => {
                let result = store::rate(&mut conn, &rating, now);
                if result.is_ok() {
                    counters.ratings_recorded.add(1);
                }
                let _ = reply.send(result);
            }
            Write::Task(checked, now, reply) => {
                let result = taskstore::record(&mut conn, &checked, now);
                match &result {
                    Ok((taskstore::Upsert::Inserted, _)) => {
                        quota_dirty = true;
                        counters.tasks_inserted.add(1);
                    }
                    Ok((taskstore::Upsert::Updated, _)) => {
                        quota_dirty = true;
                        counters.tasks_updated.add(1);
                    }
                    Ok((taskstore::Upsert::Unchanged, _)) => counters.tasks_unchanged.add(1),
                    Ok((taskstore::Upsert::Stale, _)) => counters.tasks_stale.add(1),
                    Err(error) if error.0 == "revision_conflict" => {}
                    Err(_) => counters.write_failed.add(1),
                }
                let _ = reply.send(result);
            }
            Write::Quota { polls, plans, now } => {
                let table = prices.current(counters);
                let polls = polls.as_deref();
                let prices_changed = match (&quota_prices, &table) {
                    (None, None) => false,
                    (Some(previous), Some(current)) => !Arc::ptr_eq(previous, current),
                    _ => true,
                };
                match quota::store(
                    &mut conn,
                    polls,
                    plans.as_ref(),
                    now,
                    table.as_deref(),
                    quota_dirty || prices_changed,
                ) {
                    Ok(stored) => {
                        if polls.is_some() {
                            counters.quota_polls.add(1);
                            quota_dirty = false;
                            quota_prices = table;
                        }
                        counters.quota_cycles_finalized.add(stored.cycles);
                    }
                    Err(_) => counters.quota_poll_failures.add(1),
                }
            }
            Write::Expire => {
                pairing.expire(std::time::Instant::now());
                let table = prices.current(counters);
                match store::expire(&mut conn, now_ns(), table.as_deref()) {
                    Ok(expired) => {
                        quota_dirty |= expired.folded.tasks != 0 || expired.quota != 0;
                        counters.pruned.add(expired.samples + expired.quota);
                        counters
                            .pruned_rollups
                            .add(expired.rollups + expired.folded.days);
                        counters.tasks_folded.add(expired.folded.tasks);
                        counters.ratings_folded.add(expired.folded.ratings);
                    }
                    Err(_) => {
                        // Retention steps commit independently, so a failed pass may still remove inputs.
                        quota_dirty = true;
                        counters.retention_failed.add(1);
                    }
                }
            }
        }
    }
}

/// Queue the available window snapshot or current plan list from Agent Quota.
async fn poll_quota(state: Arc<State>) {
    let Some(path) = &state.config.quota_socket else {
        return;
    };
    let server = state
        .config
        .quota_server_uid
        .unwrap_or_else(agent_mcp_fs::effective_uid);
    let (snapshot, plan_list) = tokio::join!(
        quota::fetch(path, server, "pace_snapshot"),
        quota::fetch(path, server, "plan_list"),
    );
    let polls = snapshot
        .and_then(|result| quota::parse_snapshot(&result))
        .ok();
    let plans = plan_list
        .and_then(|result| quota::parse_plan_list(&result))
        .ok();
    let snapshot_failed = polls.is_none();
    let queue_failed = (polls.is_some() || plans.is_some())
        && state
            .writer
            .try_send(Write::Quota {
                polls,
                plans,
                now: now_ns(),
            })
            .is_err();
    if snapshot_failed || queue_failed {
        state.counters.quota_poll_failures.add(1);
    }
}

/// Run the listeners until SIGINT or SIGTERM, then drain admitted writes and release ownership.
pub(crate) async fn serve(path: &Path) -> Result<(), Error> {
    let config = Config::load(path)?;
    let token = config::secret(&config.token_file)?;
    let secret = config::secret(&config.digest_key_file)?;
    if token == secret {
        return Err(Error("credentials_must_differ"));
    }
    let token_hash = digest::digest(&digest::SHA256, &token);
    let digest_key = hmac::Key::new(hmac::HMAC_SHA256, &secret);
    // Rollups are backfilled before any listener binds, so every served read sees them.
    let (_lock, conn, backfill_days) = store::prepare(&config.state_dir)?;
    let counters = Arc::new(Counters::default());
    counters.rollup_backfill_days.add(backfill_days);
    let prices = Arc::new(prices::Prices::load(&config.prices_file, &counters));
    let listener = TcpListener::bind(config.listen)
        .await
        .map_err(|_| Error("http_bind_failed"))?;
    let (read_listener, _endpoint) = socket::bind(&config.socket).await?;
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .map_err(|_| Error("signal_setup_failed"))?;
    let (send, receive) = mpsc::channel(config.write_backlog);
    let state = Arc::new(State {
        database: config.state_dir.join("stats.sqlite3"),
        requests: Semaphore::new(config.max_requests),
        reads: Arc::new(Semaphore::new(4)),
        config,
        token_hash,
        digest_key,
        writer: send,
        counters: counters.clone(),
        prices: prices.clone(),
    });
    let mut writer_task =
        tokio::task::spawn_blocking(move || writer(conn, receive, &counters, &prices));
    let mut http_tasks = JoinSet::new();
    let mut socket_tasks = JoinSet::new();
    let mut expiry = tokio::time::interval(Duration::from_secs(1));
    expiry.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut quota_tick = tokio::time::interval(quota::POLL_INTERVAL);
    quota_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut quota_tasks = JoinSet::new();
    let polling = state.config.quota_socket.is_some();
    let mut writer_finished = false;
    let outcome = loop {
        tokio::select! {
            _ = terminate.recv() => break Ok(()),
            signal = tokio::signal::ctrl_c() => break signal.map_err(|_| Error("signal_failed")),
            _ = &mut writer_task => {
                writer_finished = true;
                break Err(Error("writer_stopped"));
            }
            _ = expiry.tick() => { let _ = state.writer.try_send(Write::Expire); }
            _ = quota_tick.tick(), if polling && quota_tasks.is_empty() => {
                quota_tasks.spawn(poll_quota(state.clone()));
            }
            _ = quota_tasks.join_next(), if !quota_tasks.is_empty() => {}
            _ = http_tasks.join_next(), if !http_tasks.is_empty() => {}
            _ = socket_tasks.join_next(), if !socket_tasks.is_empty() => {}
            accepted = listener.accept() => {
                let Ok((stream, _)) = accepted else { break Err(Error("http_accept_failed")) };
                if http_tasks.len() < state.config.max_requests + HTTP_CONNECTION_HEADROOM {
                    http_tasks.spawn(http::connection(stream, state.clone()));
                } else {
                    state.counters.connection_dropped.add(1);
                }
            }
            accepted = read_listener.accept() => {
                let Ok((stream, _)) = accepted else { break Err(Error("socket_accept_failed")) };
                if let Some(peer) = socket::admitted_peer(&stream, &state.config) {
                    if socket_tasks.len() >= MAX_SOCKET_CONNECTIONS {
                        state.counters.connection_dropped.add(1);
                    } else {
                        socket_tasks.spawn(socket::connection(stream, peer, state.clone()));
                    }
                } else {
                    state.counters.socket_denied.add(1);
                }
            }
        }
    };
    drop(listener);
    drop(read_listener);
    http_tasks.shutdown().await;
    quota_tasks.shutdown().await;
    // Reads have bounded frames and work. Join them so none outlive the database lock.
    while socket_tasks.join_next().await.is_some() {}
    drop(state);
    if !writer_finished {
        writer_task.await.map_err(|_| Error("writer_stopped"))?;
    }
    outcome
}
