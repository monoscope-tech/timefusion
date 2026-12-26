//! Shared production and E2E server bootstrap wiring.

pub mod pg_compat;

use std::{sync::Arc, time::Instant};

use anyhow::{Context, Result};
use arrow::array::RecordBatch;
use datafusion::execution::context::SessionContext;
use tokio_util::sync::CancellationToken;

use crate::{
    config::AppConfig,
    database::Database,
    write::{BufferedWriteLayer, FlushCommitContext},
};

/// Fully initialized server state.
pub struct Bootstrapped {
    pub db: Arc<Database>,
    pub buffered_layer: Arc<BufferedWriteLayer>,
    /// Session context with providers and UDFs registered.
    pub session_ctx: Arc<SessionContext>,
    /// Cancellation signal for spawned tasks.
    pub shutdown: CancellationToken,
}

/// Best-effort raise of the open-file soft limit to the hard limit.
pub fn raise_file_limit() {
    // SAFETY: both calls take a valid, fully-initialized `rlimit`, and neither
    // retains the pointer past the call.
    unsafe {
        let mut limit = std::mem::zeroed::<libc::rlimit>();
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) != 0 || limit.rlim_cur >= limit.rlim_max {
            return;
        }
        let (previous, target) = (limit.rlim_cur, limit.rlim_max);
        limit.rlim_cur = target;
        match libc::setrlimit(libc::RLIMIT_NOFILE, &limit) {
            0 => tracing::info!(previous, target, "raised the open-file soft limit to the hard limit"),
            _ => tracing::warn!(previous, target, error = %std::io::Error::last_os_error(), "could not raise the open-file soft limit"),
        }
    }
}

/// Initializes storage, recovery, background work, and query providers.
pub async fn bootstrap(cfg: Arc<AppConfig>) -> Result<Bootstrapped> {
    crate::observability::mark_process_start();
    crate::support::init_from_env();
    raise_file_limit();

    let t_db = std::time::Instant::now();
    let mut db = Database::with_config(Arc::clone(&cfg)).await?;
    tracing::info!("bootstrap.phase=database_init elapsed_ms={}", t_db.elapsed().as_millis());

    let delta_write_callback = delta_write_callback(&db);

    let mut session_context = Arc::new(db.clone()).create_session_context_for(true);
    db.setup_session_udfs(&mut session_context)?;
    let registry: Arc<crate::read::functions::FnRegistry> = Arc::new(session_context.state());

    crate::write::wal::boot_wal_gc(&cfg.core.wal_dir())?;

    let t_layer = std::time::Instant::now();
    let mut layer = BufferedWriteLayer::with_config(Arc::clone(&cfg), registry)?.with_delta_writer(delta_write_callback);
    tracing::info!("bootstrap.phase=buffered_write_layer_init elapsed_ms={}", t_layer.elapsed().as_millis());

    // The sidecar requires both indexed tables and object storage.
    let bucket = cfg.aws.aws_s3_bucket.as_deref().unwrap_or_default();
    if !cfg.tantivy.indexed_tables().is_empty() && !bucket.is_empty() {
        let storage_uri = cfg.core.object_root(bucket, "tantivy");
        let obj_store = db.create_object_store(&storage_uri, &cfg.aws.build_storage_options(None)).await?;
        let tcfg = Arc::new(cfg.tantivy.clone());
        let svc = Arc::new(crate::tantivy::search::TantivyIndexService::new(obj_store.clone(), tcfg.clone(), cfg.core.timefusion_data_dir.clone()));
        layer = layer.with_tantivy_indexer(tantivy_index_callback(&db, Arc::clone(&svc)));
        let search = Arc::new(
            crate::tantivy::search::TantivySearchService::new(obj_store, cfg.core.timefusion_data_dir.clone(), tcfg)
                .with_disk_cache(db.object_store_cache().cloned()),
        );
        // Lets a publish seed the reader's cache and invalidate its manifest
        // in-process instead of round-tripping through S3.
        svc.with_reader(&search);
        db = db.with_tantivy_search(search).with_tantivy_indexer(svc);
    }
    if cfg.maintenance.timefusion_file_bloom_pruning && !bucket.is_empty() {
        let storage_uri = cfg.core.object_root(bucket, "bloom_sidecars");
        let store = db.create_object_store(&storage_uri, &cfg.aws.build_storage_options(None)).await?;
        db = db.with_bloom_prune(Arc::new(crate::read::bloom_prune::BloomPruneRegistry::new(
            store,
            cfg.maintenance.timefusion_bloom_registry_cap_mb * 1024 * 1024,
            std::time::Duration::from_secs(cfg.maintenance.timefusion_bloom_registry_refresh_secs),
        )));
    }

    let buffered_layer = Arc::new(layer);

    // Clean snapshot → skip the Delta cursor scan; dirty/missing snapshot →
    // derive cursors from Delta so WAL replay doesn't re-inject entries Delta
    // already has.
    let wal_ref = buffered_layer.wal();
    db.reconcile_flush_publications(buffered_layer.as_ref()).await?;
    let t_snap = std::time::Instant::now();
    let clean_snapshot = wal_ref.load_cursor_snapshot().is_some_and(|snap| wal_ref.restore_cursor_snapshot(&snap).is_ok() && snap.clean_shutdown);
    let local_wal_consumed = !clean_snapshot && wal_ref.can_skip_delta_reconcile().unwrap_or(false);
    let skip_delta_scan = clean_snapshot || local_wal_consumed;
    tracing::info!(
        "bootstrap.phase=cursor_snapshot skip_delta_scan={skip_delta_scan} clean_snapshot={clean_snapshot} local_wal_consumed={local_wal_consumed} elapsed_ms={}",
        t_snap.elapsed().as_millis()
    );
    if !skip_delta_scan {
        let t_delta = std::time::Instant::now();
        let advanced = db.derive_wal_cursors_from_delta(wal_ref, Some(buffered_layer.as_ref())).await.unwrap_or(0);
        tracing::info!("bootstrap.phase=delta_cursor_reconcile shards_advanced={advanced} elapsed_ms={}", t_delta.elapsed().as_millis());
    }

    let t_wal = std::time::Instant::now();
    buffered_layer.recover_from_wal().await?;
    tracing::info!("bootstrap.phase=wal_replay elapsed_ms={}", t_wal.elapsed().as_millis());
    buffered_layer.start_background_tasks().await;

    db = db.with_buffered_layer(Arc::clone(&buffered_layer));
    db.start_dml_coalescer();
    db = db.start_maintenance_schedulers().await?;
    let db = Arc::new(db);
    db.setup_session_tables(&mut session_context)?;
    db.preload_tables();
    db.spawn_tantivy_backfill();
    db.spawn_tantivy_prefetch();

    Ok(Bootstrapped { db, buffered_layer, session_ctx: Arc::new(session_context), shutdown: CancellationToken::new() })
}

/// Builds sidecar indexes from committed Parquet files with physical row ordinals.
/// The write layer invokes this callback after commit under its background semaphore.
pub fn tantivy_index_callback(db: &Database, indexer: Arc<crate::tantivy::search::TantivyIndexService>) -> crate::write::TantivyIndexCallback {
    let db = db.clone();
    Arc::new(move |project_id, table_name, _, added_files| {
        let db = db.clone();
        let indexer = Arc::clone(&indexer);
        Box::pin(async move {
            if added_files.is_empty() || !indexer.config.is_table_indexed(&table_name) {
                return Ok(());
            }
            let table = db.resolve_table(&project_id, &table_name).await?;
            let store = table.read().await.log_store().object_store(None);
            // One streamed build at a time per callback keeps multi-file commits bounded.
            for uri in added_files {
                let relative = crate::tantivy::search::parquet_rel_of_uri(&uri).context("committed file has no relative Parquet path")?;
                indexer
                    .build_index_for_file(&table_name, &project_id, relative, &uri, Arc::clone(&store))
                    .instrument(tracing::info_span!("tantivy_build", cause = "flush"))
                    .await?;
            }
            Ok(())
        })
    })
}

/// Creates the per-bucket Delta writer shared by production and tests.
pub fn delta_write_callback(db: &crate::database::Database) -> crate::write::DeltaWriteCallback {
    let db = db.clone();
    Arc::new(move |project_id: String, table_name: String, batches: Vec<RecordBatch>, wal_watermark: FlushCommitContext| {
        let db = db.clone();
        Box::pin(async move { db.insert_records_batch(&project_id, &table_name, batches, true, Some(&wal_watermark)).await })
    })
}

// ===== pgwire_handlers =====
use std::{borrow::Cow, fmt::Debug, sync::LazyLock};

use async_trait::async_trait;
use datafusion_postgres::{
    DfSessionService,
    hooks::{QueryHook, cursor::CursorStatementHook, set_show::SetShowHook, transactions::TransactionStatementHook},
    pgwire::{
        api::{
            ClientInfo, ClientPortalStore, ErrorHandler, PgWireServerHandlers, Type,
            auth::{AuthSource, LoginInfo, Password, StartupHandler, cleartext::CleartextPasswordAuthStartupHandler},
            portal::Portal,
            query::{ExtendedQueryHandler, SimpleQueryHandler},
            results::{DataRowEncoder, DescribePortalResponse, DescribeStatementResponse, FieldFormat, FieldInfo, QueryResponse, Response, Tag},
            stmt::StoredStatement,
            store::PortalStore,
        },
        error::{ErrorInfo, PgWireError, PgWireResult},
        messages::PgWireBackendMessage,
    },
};
use futures::{Sink, StreamExt, TryStreamExt, stream};
use regex::Regex;
use tracing::{Instrument, error, field::Empty, info, instrument, warn};

use crate::{
    read::plan_cache::PlanCacheHook,
    server::pg_compat::{
        DEFAULT_MAX_STATEMENT_SECS, PgCompatibilityHook, TimeFusionServerParameterProvider, batch_statement_secs, effective_statement_timeout,
        statement_timeout_error,
    },
};

/// Auth configuration for PgWire server
#[derive(Debug, Clone, educe::Educe)]
#[educe(Default)]
pub struct AuthConfig {
    #[educe(Default = "postgres")]
    pub username: String,
    pub password: Option<String>,
}

impl AuthConfig {
    /// Construct from `CoreConfig`, erroring unless a password is set or
    /// `TIMEFUSION_ALLOW_INSECURE_AUTH=true`. The cleartext handler treats a
    /// `None` password as "accept any", i.e. an open endpoint.
    pub fn from_core(core: &crate::config::CoreConfig) -> anyhow::Result<Self> {
        let allow_insecure = crate::config::is_insecure_auth_allowed();
        match (&core.pgwire_password, allow_insecure) {
            (Some(p), _) if !p.is_empty() => Ok(Self { username: core.pgwire_user.clone(), password: Some(p.clone()) }),
            (_, true) => {
                tracing::warn!(
                    "PGWIRE_PASSWORD unset and TIMEFUSION_ALLOW_INSECURE_AUTH=true — pgwire endpoint accepts any password. Acceptable for local dev ONLY; never in production."
                );
                Ok(Self { username: core.pgwire_user.clone(), password: None })
            }
            _ => anyhow::bail!("PGWIRE_PASSWORD is required (set TIMEFUSION_ALLOW_INSECURE_AUTH=true to opt into open auth for local dev)"),
        }
    }
}

/// Validates a login against the configured credentials.
#[async_trait]
impl AuthSource for AuthConfig {
    async fn get_password(&self, login: &LoginInfo) -> PgWireResult<Password> {
        let username = login.user().unwrap_or("");
        (username == self.username).then(|| Password::new(None, self.password.clone().unwrap_or_default().into_bytes())).ok_or_else(|| {
            PgWireError::UserError(Box::new(ErrorInfo::new("FATAL".into(), "28P01".into(), format!("password authentication failed for user \"{username}\""))))
        })
    }
}

/// Custom handler factory that creates handlers with logging and auth
pub struct LoggingHandlerFactory {
    session_context: Arc<SessionContext>,
    auth_config: AuthConfig,
    plan_cache: Arc<PlanCacheHook>,
    connections: Arc<datafusion_postgres::pgwire::api::ConnectionManager>,
    scan_metrics: Option<Arc<crate::database::ScanMetrics>>,
    db: Option<Arc<Database>>,
    max_statement_secs: u64,
}

#[bon::bon]
impl LoggingHandlerFactory {
    /// `db` enables the admin commands intercepted in the simple-query path;
    /// leave it unset to disable them.
    #[builder]
    pub fn new(
        session_context: Arc<SessionContext>, auth_config: AuthConfig, scan_metrics: Option<Arc<crate::database::ScanMetrics>>, db: Option<Arc<Database>>,
        #[builder(default = DEFAULT_MAX_STATEMENT_SECS)] max_statement_secs: u64,
    ) -> Self {
        let plan_cache = Arc::new(PlanCacheHook::default());
        crate::read::plan_cache::set_global(plan_cache.clone());
        Self { session_context, auth_config, plan_cache, connections: Arc::default(), scan_metrics, db, max_statement_secs }
    }

    /// Hooks for every `DfSessionService` this factory produces. Sharing one
    /// `plan_cache` Arc is what makes the LRU global rather than per-connection.
    fn hooks(&self) -> Vec<Arc<dyn QueryHook>> {
        vec![
            Arc::new(CursorStatementHook),
            Arc::new(PgCompatibilityHook::new(self.auth_config.username.clone(), self.max_statement_secs)),
            self.plan_cache.clone() as Arc<dyn QueryHook>,
            Arc::new(SetShowHook),
            Arc::new(TransactionStatementHook),
        ]
    }

    fn simple_for(&self, session_context: Arc<SessionContext>) -> Arc<LoggingSimpleQueryHandler> {
        let _t = crate::observability::BlockWatch::new("pgwire_simple_handler_build");
        Arc::new(
            LoggingSimpleQueryHandler::builder()
                .session_context(session_context)
                .hooks(self.hooks())
                .max_statement_secs(self.max_statement_secs)
                .maybe_scan_metrics(self.scan_metrics.clone())
                .maybe_db(self.db.clone())
                .build(),
        )
    }

    fn extended_for(&self, session_context: Arc<SessionContext>) -> Arc<LoggingExtendedQueryHandler> {
        let _t = crate::observability::BlockWatch::new("pgwire_extended_handler_build");
        Arc::new(
            LoggingExtendedQueryHandler::builder()
                .session_context(session_context)
                .hooks(self.hooks())
                .max_statement_secs(self.max_statement_secs)
                .maybe_scan_metrics(self.scan_metrics.clone())
                .build(),
        )
    }
}

/// pgwire calls these factory methods **per connection**. They are sync and
/// allocate a `DfSessionService` each time, so they occupy a worker for their
/// duration — hence `BlockWatch` rather than `TimedSection`.
impl PgWireServerHandlers for LoggingHandlerFactory {
    fn query_handlers(&self) -> (Arc<impl SimpleQueryHandler>, Arc<impl ExtendedQueryHandler>) {
        // SessionContext::clone shares its mutable state. Clone the SessionState
        // into a new context instead: catalogs/runtime/cache stay shared, while
        // SET changes remain local to this connection and both protocol paths.
        let session_context = Arc::new(SessionContext::new_with_state(self.session_context.state()));
        (self.simple_for(session_context.clone()), self.extended_for(session_context))
    }

    fn simple_query_handler(&self) -> Arc<impl SimpleQueryHandler> {
        self.simple_for(self.session_context.clone())
    }

    fn extended_query_handler(&self) -> Arc<impl ExtendedQueryHandler> {
        self.extended_for(self.session_context.clone())
    }

    fn cancel_handler(&self) -> Arc<impl datafusion_postgres::pgwire::api::cancel::CancelHandler> {
        Arc::new(datafusion_postgres::pgwire::api::cancel::DefaultCancelHandler::new(self.connections.clone()))
    }

    fn startup_handler(&self) -> Arc<impl StartupHandler> {
        let _t = crate::observability::BlockWatch::new("pgwire_startup_handler_build");
        Arc::new(
            CleartextPasswordAuthStartupHandler::new(self.auth_config.clone(), TimeFusionServerParameterProvider::default())
                .with_connection_manager(self.connections.clone()),
        )
    }

    fn error_handler(&self) -> Arc<impl ErrorHandler> {
        Arc::new(LoggingErrorHandler)
    }
}

struct LoggingErrorHandler;

impl ErrorHandler for LoggingErrorHandler {
    fn on_error<C>(&self, _client: &C, error: &mut PgWireError)
    where
        C: ClientInfo,
    {
        use datafusion::error::DataFusionError;
        if let PgWireError::ApiError(inner) = error
            && let Some(e) = inner.downcast_ref::<DataFusionError>()
            && matches!(e.find_root(), DataFusionError::Execution(msg) if msg == crate::write::DRAINING)
        {
            *error = PgWireError::UserError(Box::new(ErrorInfo::new("ERROR".into(), "57P03".into(), crate::write::DRAINING.into())));
        }
        // `ApiError` wraps an internal failure (a bug) — unless the client's own SQL was
        // rejected; everything else is client error or connection noise.
        match error {
            PgWireError::ApiError(_) if !is_client_sql_error(&error.to_string()) => error!("PgWire internal error: {}", error),
            PgWireError::ApiError(_) => warn!("PgWire client SQL error: {}", error),
            _ => info!("PgWire error: {}", error),
        }
    }
}

/// DataFusion rejecting the statement itself (unknown table/column/function, bad
/// syntax, a string literal that is not a value of its column's type) — the
/// client's mistake, not a server fault worth an ERROR-level page.
/// Errors the client caused or must simply retry — logged as warnings, never as server faults.
pub(crate) fn is_client_sql_error(message: &str) -> bool {
    ["Error during planning:", "SQL error:", "sql parser error:", "Schema error:", "Cast error: Cannot cast string", crate::write::DRAINING]
        .iter()
        .any(|kind| message.contains(kind))
}

/// Concurrent-giant-statement gate. A multi-MB statement materializes its
/// literals and bound parameters as ScalarValue arrays during plan + bind —
/// transient heap otherwise bounded only by connection concurrency. Two
/// permits: one giant always runs while another queues, capping that heap at
/// 2x one statement instead of Nx.
const GIANT_STMT_BYTES: usize = 2 * 1024 * 1024;
static GIANT_STMT_SEM: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);

async fn giant_stmt_permit(len: usize) -> Option<tokio::sync::SemaphorePermit<'static>> {
    if len < GIANT_STMT_BYTES {
        return None;
    }
    let t0 = std::time::Instant::now();
    let permit = GIANT_STMT_SEM.acquire().await.expect("giant-stmt semaphore never closed");
    let waited = t0.elapsed();
    if waited.as_millis() > 50 {
        tracing::info!("giant statement ({len} B) queued {waited:?} behind the 2-permit parse gate");
    }
    Some(permit)
}

fn client_statement_timeout(client: &(impl ClientInfo + ?Sized)) -> Option<std::time::Duration> {
    client.metadata().get("statement_timeout_ms").and_then(|value| value.parse::<u64>().ok()).map(std::time::Duration::from_millis)
}

// Confirm an embedded write keyword using the parsed SQL. A quoted name
// containing "delete" must not disable the deadline on a read.
fn parsed_read(query: &str) -> bool {
    use datafusion::sql::sqlparser::{
        ast::{Query, SetExpr, Statement},
        dialect::PostgreSqlDialect,
        parser::Parser,
    };
    fn writes(q: &Query) -> bool {
        q.with.iter().flat_map(|w| &w.cte_tables).any(|cte| writes(&cte.query)) || body_writes(&q.body)
    }
    fn body_writes(body: &SetExpr) -> bool {
        match body {
            SetExpr::Select(_) | SetExpr::Values(_) | SetExpr::Table(_) => false,
            SetExpr::Query(q) => writes(q),
            SetExpr::SetOperation { left, right, .. } => body_writes(left) || body_writes(right),
            SetExpr::Insert(_) | SetExpr::Update(_) | SetExpr::Delete(_) | SetExpr::Merge(_) => true,
        }
    }
    fn read(statement: &Statement) -> Option<bool> {
        match statement {
            Statement::Query(q) => Some(!writes(q)),
            Statement::Explain { statement, .. } => read(statement),
            _ => None,
        }
    }
    Parser::parse_sql(&PostgreSqlDialect {}, query).is_ok_and(|statements| statements.iter().all(|s| read(s) == Some(true)))
}

async fn run_with_statement_timeout<T>(
    timeout: Option<std::time::Duration>, query: impl std::future::Future<Output = PgWireResult<T>>,
) -> PgWireResult<(T, Option<tokio::time::Instant>)> {
    let deadline = timeout.map(|timeout| tokio::time::Instant::now() + timeout);
    let result = match deadline {
        Some(deadline) => tokio::time::timeout_at(deadline, query).await.map_err(|_| statement_timeout_error())?,
        None => query.await,
    }?;
    Ok((result, deadline))
}

/// Shared by the row streams. Keep only the redacted template and record
/// latency when the last stream ends, including rows produced after planning.
struct StatementLatency {
    metrics: Option<Arc<crate::database::ScanMetrics>>,
    operation: &'static str,
    fingerprint: String,
    template: String,
    tables: String,
    project_id: String,
    protocol: &'static str,
    timeout: Option<std::time::Duration>,
    started_at: std::time::Instant,
    planned_us: Option<u64>,
    first_row_us: std::sync::OnceLock<u64>,
    rows: std::sync::atomic::AtomicU64,
    stream_failed: std::sync::atomic::AtomicBool,
}

impl Drop for StatementLatency {
    fn drop(&mut self) {
        let Some(planned) = self.planned_us else { return };
        let duration_us = self.started_at.elapsed().as_micros() as u64;
        if self.stream_failed.load(std::sync::atomic::Ordering::Relaxed) {
            self.metrics.iter().for_each(|m| m.record_pgwire_query(duration_us));
        } else {
            let phases = (planned, self.first_row_us.get().copied().unwrap_or(duration_us));
            let rows = *self.rows.get_mut();
            record_statement_latency(self, "execute", duration_us, rows, None, Some(phases));
        }
    }
}

impl StatementLatency {
    fn new(query: &str, protocol: &'static str, timeout: Option<std::time::Duration>, started_at: std::time::Instant, bound_project: Option<String>) -> Self {
        let (kind, operation, q) = classify_query(query);
        let (tables, project_id) = query_dimensions(query, &q);
        let timeout = timeout.filter(|_| kind.timed());
        let fingerprint = format!("{:032x}", twox_hash::XxHash3_128::oneshot(q.as_bytes()));
        let template = query_template(q);
        let span = tracing::Span::current();
        span.record("query.type", kind.as_str());
        span.record("query.operation", operation);
        span.record("db.operation", operation);
        span.record("query.text", template.as_str());
        Self {
            operation,
            fingerprint,
            template,
            tables,
            project_id: bound_project.unwrap_or_else(|| project_id.to_owned()),
            protocol,
            timeout,
            started_at,
            metrics: None,
            planned_us: None,
            first_row_us: std::sync::OnceLock::new(),
            rows: 0.into(),
            stream_failed: false.into(),
        }
    }
}

fn stream_failure_class(error: &PgWireError) -> &'static str {
    let message = error.to_string();
    let error = message.to_ascii_lowercase();
    if error.contains("statement timeout") || error.contains("statement_timeout") {
        "statement_timeout"
    } else if error.contains("canceling statement") || error.contains("cancelled") || error.contains("canceled") {
        "client_cancel"
    } else if error.contains("admission") && (error.contains("timeout") || error.contains("timed out")) {
        "queue_timeout"
    } else if error.contains("resources exhausted")
        || error.contains("failed to allocate")
        || error.contains("memory reservation")
        || error.contains("spill limit")
    {
        "resource"
    } else if message.contains(crate::write::DRAINING) {
        "draining"
    } else if is_client_sql_error(&message) {
        "client_sql"
    } else {
        "other"
    }
}

fn with_response_deadline(response: Response, deadline: Option<tokio::time::Instant>, context: Arc<StatementLatency>) -> Response {
    match response {
        Response::Query(QueryResponse { command_tag, row_schema, data_rows, .. }) => {
            // do_query returns before rows are consumed. Keep its scrubbed query
            // context for failures raised during execution, including timeouts.
            use std::task::Poll;
            let span = tracing::Span::current();
            let mut rows = Some(data_rows);
            let mut timeout = deadline.map(|at| Box::pin(tokio::time::sleep_until(at)));
            let data_rows = stream::poll_fn(move |cx| {
                use std::sync::atomic::Ordering::Relaxed;
                let _entered = span.enter();
                let Some(stream) = &mut rows else { return Poll::Ready(None) };
                let row = match stream.poll_next_unpin(cx) {
                    Poll::Ready(Some(row)) => row,
                    Poll::Pending if timeout.as_mut().is_some_and(|timer| timer.as_mut().poll(cx).is_ready()) => {
                        rows = None;
                        Err(statement_timeout_error())
                    }
                    other => return other,
                };
                match &row {
                    Ok(_) => {
                        context.first_row_us.get_or_init(|| context.started_at.elapsed().as_micros() as u64);
                        context.rows.fetch_add(1, Relaxed);
                    }
                    Err(error) => {
                        context.stream_failed.store(true, Relaxed);
                        // `?` escapes multiline causes so line-based collectors keep the full error on one line.
                        crate::observability::maintenance_stats().pgwire_stream_failed.fetch_add(1, Relaxed);
                        warn!(
                            event = "pgwire.stream_failed",
                            stage = "stream",
                            failure.class = stream_failure_class(error),
                            query.fingerprint = %context.fingerprint,
                            query.template = %context.template,
                            query.tables = %context.tables,
                            project.id = %context.project_id,
                            protocol = context.protocol,
                            deadline_ms = ?context.timeout.map(|t|t.as_millis().min(u128::from(u64::MAX)) as u64),
                            duration_us = context.started_at.elapsed().as_micros() as u64,
                            planned_us = context.planned_us,
                            first_row_us = context.first_row_us.get().copied(),
                            rows = context.rows.load(Relaxed),
                            error = ?error.to_string(),
                            "PostgreSQL row stream failed"
                        );
                    }
                }
                Poll::Ready(Some(row))
            });
            let mut response = QueryResponse::new(row_schema, data_rows);
            response.set_command_tag(&command_tag);
            Response::Query(response)
        }
        response => response,
    }
}

/// The shared tail of both protocol handlers: the giant-statement gate, the
/// `datafusion.execute` span, the statement deadline, and the latency/failure
/// events. `finish` applies the deadline to whatever shape of response the
/// protocol returns. Its row streams keep the latency record until they end.
async fn run_statement<T, R>(
    scan_metrics: Option<Arc<crate::database::ScanMetrics>>, max_statement_secs: u64, client_timeout: Option<std::time::Duration>, query: &str,
    (protocol, bound_project): (&'static str, Option<String>), execute: impl std::future::Future<Output = PgWireResult<T>>,
    finish: impl FnOnce(T, Option<tokio::time::Instant>, Arc<StatementLatency>) -> R,
) -> PgWireResult<R> {
    let _giant = giant_stmt_permit(query.len()).await;
    let execute_span = tracing::trace_span!(parent: &tracing::Span::current(), "datafusion.execute");
    let t0 = std::time::Instant::now();
    let timeout = effective_statement_timeout(client_timeout, max_statement_secs, batch_statement_secs());
    let mut context = StatementLatency::new(query, protocol, timeout, t0, bound_project);
    context.metrics = scan_metrics;
    match run_with_statement_timeout(context.timeout, execute.instrument(execute_span)).await {
        Ok((value, deadline)) => {
            context.planned_us = Some(t0.elapsed().as_micros() as u64);
            Ok(finish(value, deadline, Arc::new(context)))
        }
        Err(error) => {
            record_statement_latency(&context, "execute", t0.elapsed().as_micros() as u64, 0, Some(&error), None);
            warn!(protocol, error = %error, "statement failed");
            Err(error)
        }
    }
}

/// Simple query handler with tracing
pub struct LoggingSimpleQueryHandler {
    inner: DfSessionService,
    scan_metrics: Option<Arc<crate::database::ScanMetrics>>,
    db: Option<Arc<Database>>,
    max_statement_secs: u64,
}

#[bon::bon]
impl LoggingSimpleQueryHandler {
    #[builder]
    pub fn new(
        session_context: Arc<SessionContext>, hooks: Vec<Arc<dyn QueryHook>>, scan_metrics: Option<Arc<crate::database::ScanMetrics>>,
        db: Option<Arc<Database>>, #[builder(default = DEFAULT_MAX_STATEMENT_SECS)] max_statement_secs: u64,
    ) -> Self {
        Self { inner: DfSessionService::new_with_hooks(session_context, hooks), scan_metrics, db, max_statement_secs }
    }

    /// Open the unified table an admin `command` names, with that command's
    /// standard "not available on this server" and "open table" errors.
    async fn admin_table(&self, command: &str, table: &str) -> PgWireResult<(Arc<Database>, Arc<tokio::sync::RwLock<deltalake::DeltaTable>>)> {
        let db = require_available(self.db.clone(), command)?;
        let table_ref = db.get_or_create_unified_table(table).await.map_err(|e| admin_err(format!("{command}: open table '{table}': {e}")))?;
        Ok((db, table_ref))
    }

    async fn run_rollup_policy(&self, cmd: RollupPolicyCmd) -> PgWireResult<Vec<Response>> {
        let db = require_available(self.db.as_ref(), "ROLLUP")?;
        let source = match cmd {
            RollupPolicyCmd::Policies { source } => source,
            RollupPolicyCmd::SetPolicy { source, table, policy } => {
                db.set_rollup_build_policy(&source, &table, policy).map_err(|error| admin_err(format!("ROLLUP: {error}")))?;
                info!(source, table, ?policy, event = "rollup_build_policy_changed");
                source
            }
        };
        let policies = db.rollup_build_policies(&source).map_err(|error| admin_err(format!("ROLLUP: {error}")))?;
        Ok(text_response(
            ["table", "parent", "policy"],
            policies.into_iter().map(|view| {
                let policy = serde_json::to_string(&view.status).map_err(|error| admin_err(format!("encode rollup policy: {error}")))?;
                Ok(vec![view.table, view.parent.unwrap_or_default(), policy])
            }),
        ))
    }

    /// `FLAG SET/RESET` changes one in-memory override; every form answers with the flag table.
    async fn run_flag(&self, cmd: FlagCmd) -> PgWireResult<Vec<Response>> {
        use strum::VariantArray;
        let db = require_available(self.db.as_ref(), "FLAG")?;
        let cfg = db.config();
        if let FlagCmd::Set(flag, value) = cmd {
            let old = cfg.flag_value(flag);
            flag.set_override(value);
            cfg.apply_runtime_flags();
            info!(flag = <&str>::from(flag), old, new = cfg.flag_value(flag), override_value = ?value, event = "runtime_flag_changed");
        }
        let rows: Vec<_> = crate::config::RuntimeFlag::VARIANTS
            .iter()
            .map(|&flag| {
                Ok(vec![
                    <&str>::from(flag).to_owned(),
                    flag.render(cfg.flag_value(flag)),
                    flag.override_value().map_or_else(|| "null".to_owned(), |v| flag.render(v)),
                ])
            })
            .collect();
        Ok(text_response(["flag", "effective", "override"], rows.into_iter()))
    }

    /// Execute an intercepted `OPTIMIZE <table> WHERE date = '...'`.
    async fn run_optimize(&self, cmd: OptimizeCmd) -> PgWireResult<Vec<Response>> {
        let (db, table_ref) = self.admin_table("OPTIMIZE", &cmd.table).await?;
        let (removed, added) = db.compact_date(&table_ref, &cmd.table, cmd.date, cmd.project_id.as_deref()).await.map_err(|e| admin_err(e.to_string()))?;
        info!("pgwire OPTIMIZE {} date={} project={:?}: {removed} removed, {added} added", cmd.table, cmd.date, cmd.project_id);
        Ok(vec![Response::Execution(Tag::new(&format!("OPTIMIZE {removed} {added}")))])
    }

    /// Execute an intercepted `VACUUM <table> [RETAIN <n> HOURS]`.
    async fn run_vacuum(&self, cmd: VacuumCmd) -> PgWireResult<Vec<Response>> {
        let db = require_available(self.db.as_ref(), "VACUUM")?;
        let deleted = db.vacuum_named(&cmd.table, cmd.retention_hours).await.map_err(|e| admin_err(format!("VACUUM '{}': {e}", cmd.table)))?;
        info!("pgwire VACUUM {} retention={:?}: {deleted} files deleted", cmd.table, cmd.retention_hours);
        Ok(vec![Response::Execution(Tag::new(&format!("VACUUM {deleted}")))])
    }

    /// Execute an intercepted `EXPIRE PROJECT '<id>' TABLE <source> OLDER THAN <n> DAYS [DRY RUN]`.
    async fn run_expire(&self, cmd: ExpireCmd) -> PgWireResult<Vec<Response>> {
        let db = require_available(self.db.as_ref(), "EXPIRE")?;
        let expired = db.expire_project(&cmd.project_id, &cmd.table, cmd.days, cmd.dry_run).await.map_err(|e| admin_err(format!("EXPIRE: {e}")))?;
        Ok(text_response(["table", "files", "bytes"], expired.into_iter().map(|(table, files, bytes)| Ok(vec![table, files.to_string(), bytes.to_string()]))))
    }

    /// Execute an intercepted `FLUSH` — drain the whole MemBuffer to Delta.
    /// Intended to be run once before a planned restart/deploy. Errors when any
    /// bucket fails so callers can gate on it.
    async fn run_flush(&self) -> PgWireResult<Vec<Response>> {
        let layer = require_available(self.db.as_ref().and_then(|d| d.buffered_layer()), "FLUSH")?;
        // Misuse guard: each FLUSH commits the open window per table (tiny
        // parquet files + tantivy builds) and contends flush_lock with routine
        // flushes, so a looping client would explode the file count.
        // Frozen-clock (test) harnesses are exempt.
        use std::sync::atomic::{AtomicI64, Ordering};
        const FLUSH_MIN_INTERVAL_SECS: i64 = 10;
        static LAST_FLUSH_MICROS: AtomicI64 = AtomicI64::new(i64::MIN);
        if !crate::support::is_frozen() {
            let now = chrono::Utc::now().timestamp_micros();
            let since = now.saturating_sub(LAST_FLUSH_MICROS.load(Ordering::Acquire));
            if since < FLUSH_MIN_INTERVAL_SECS * 1_000_000 {
                return Err(admin_err(format!("FLUSH rate-limited: last ran {}s ago (min interval {FLUSH_MIN_INTERVAL_SECS}s)", since / 1_000_000)));
            }
            LAST_FLUSH_MICROS.store(now, Ordering::Release);
        }
        let stats = layer.flush_all_now().await.map_err(|e| admin_err(format!("FLUSH: {e}")))?;
        if stats.buckets_failed > 0 || stats.buckets_deferred > 0 {
            return Err(admin_err(format!(
                "FLUSH: {} failed, {} deferred ({} flushed) — data stays buffered/WAL-durable",
                stats.buckets_failed, stats.buckets_deferred, stats.buckets_flushed
            )));
        }
        info!("pgwire FLUSH: {} bucket(s) flushed ({} rows)", stats.buckets_flushed, stats.total_rows);
        // Reclaim the consumed WAL while this instance is still serving,
        // otherwise the replacement pays to scan it at boot.
        if !crate::support::is_frozen() {
            layer.reclaim_wal_after_flush().await;
        }
        Ok(vec![Response::Execution(Tag::new(&format!("FLUSH {}", stats.total_rows)))])
    }

    /// Execute `HANDOFF`: lease a write-admission fence, drain the finite tail,
    /// and keep serving reads until the orchestrator replaces this task.
    async fn run_handoff(&self) -> PgWireResult<Vec<Response>> {
        let layer = require_available(self.db.as_ref().and_then(|d| d.buffered_layer()), "HANDOFF")?;
        let stats = layer.prepare_deploy_handoff().await.map_err(|e| admin_err(format!("HANDOFF: {e}")))?;
        if !crate::support::is_frozen() {
            layer.reclaim_wal_after_flush().await;
        }
        Ok(vec![Response::Execution(Tag::new(&format!("HANDOFF {}", stats.total_rows)))])
    }

    /// Read recent Delta commit metadata over pgwire.
    async fn run_delta_history(&self, cmd: DeltaHistoryCmd) -> PgWireResult<Vec<Response>> {
        let (_, table_ref) = self.admin_table("DELTA HISTORY", &cmd.table).await?;
        let commits: Vec<_> =
            table_ref.read().await.history(Some(cmd.limit)).try_collect().await.map_err(|e| admin_err(format!("DELTA HISTORY '{}': {e}", cmd.table)))?;
        let rows = commits.into_iter().map(|commit| {
            let timestamp = commit.timestamp.and_then(chrono::DateTime::from_timestamp_millis).map(|v| v.to_rfc3339()).unwrap_or_default();
            let read_version = commit.read_version.map(|v| v.to_string()).unwrap_or_default();
            let version = commit.read_version.map(|v| (v + 1).to_string()).unwrap_or_default();
            let blind_append = commit.is_blind_append.map(|v| v.to_string()).unwrap_or_default();
            let parameters = serde_json::to_string(&commit.operation_parameters).unwrap_or_default();
            let info = serde_json::to_string(&commit).unwrap_or_default();
            // Last, so the field can be moved out rather than cloned.
            let operation = commit.operation.unwrap_or_default();
            Ok(vec![version, timestamp, operation, read_version, blind_append, parameters, info])
        });
        Ok(text_response(["version", "timestamp_utc", "operation", "read_version", "is_blind_append", "operation_parameters", "commit_info"], rows))
    }

    /// Return every raw action in one Delta commit. This is an audit primitive:
    /// it reads the transaction log only and never constructs a transaction.
    async fn run_delta_actions(&self, cmd: DeltaVersionCmd) -> PgWireResult<Vec<Response>> {
        let (_, table_ref) = self.admin_table("DELTA ACTIONS", &cmd.table).await?;
        let log_store = table_ref.read().await.log_store();
        let rows = commit_actions(&log_store, "DELTA ACTIONS", &cmd).await?.into_iter().map(move |action| {
            let (kind, path, size) = match &action {
                deltalake::kernel::Action::Add(add) => ("add", add.path.as_str(), add.size.to_string()),
                deltalake::kernel::Action::Remove(remove) => ("remove", remove.path.as_str(), remove.size.map(|v| v.to_string()).unwrap_or_default()),
                deltalake::kernel::Action::CommitInfo(_) => ("commitInfo", "", String::new()),
                _ => ("other", "", String::new()),
            };
            let json = serde_json::to_string(&action).map_err(|e| admin_err(format!("encode Delta action: {e}")))?;
            Ok(vec![cmd.version.to_string(), kind.to_string(), path.to_string(), size, json])
        });
        Ok(text_response(["version", "action", "path", "size_bytes", "action_json"], rows))
    }

    /// Reconstruct the full pre-commit Add actions for files removed by
    /// `version`. This is read-only and fails unless every removal has a source.
    async fn run_delta_recovery_audit(&self, cmd: DeltaVersionCmd) -> PgWireResult<Vec<Response>> {
        let (_, table_ref) = self.admin_table("DELTA RECOVERY AUDIT", &cmd.table).await?;
        let mut before = table_ref.read().await.clone();
        let removed = commit_actions(&before.log_store(), "DELTA RECOVERY AUDIT", &cmd)
            .await?
            .into_iter()
            .filter_map(|action| match action {
                deltalake::kernel::Action::Remove(remove) => Some(remove.path),
                _ => None,
            })
            .collect::<std::collections::HashSet<_>>();
        if removed.is_empty() {
            return Err(admin_err(format!("DELTA RECOVERY AUDIT '{}' VERSION {}: commit removed no files", cmd.table, cmd.version)));
        }
        let previous = cmd.version.checked_sub(1).ok_or_else(|| admin_err("DELTA RECOVERY AUDIT cannot inspect before version 0"))?;
        before.load_version(previous).await.map_err(|e| admin_err(format!("DELTA RECOVERY AUDIT '{}': load version {previous}: {e}", cmd.table)))?;
        let mut sources = before
            .get_active_add_actions_by_partitions(&[])
            .try_filter_map(|view| {
                let include = removed.contains(view.path().as_ref());
                // Do not "modernize" this: the replacement Arrow-table API does
                // not round-trip a complete Add action, and recovery must
                // preserve raw stats/tags byte-for-byte.
                #[allow(deprecated)]
                let source = include.then(|| view.add_action());
                futures::future::ready(Ok(source))
            })
            .try_collect::<Vec<_>>()
            .await
            .map_err(|e| admin_err(format!("DELTA RECOVERY AUDIT '{}': read source actions: {e}", cmd.table)))?;
        if sources.len() != removed.len() {
            return Err(admin_err(format!(
                "DELTA RECOVERY AUDIT '{}' VERSION {}: reconstructed {} of {} removed files",
                cmd.table,
                cmd.version,
                sources.len(),
                removed.len()
            )));
        }
        sources.sort_unstable_by(|a, b| a.path.cmp(&b.path));

        let rows = sources.into_iter().map(move |add| {
            let size = add.size.to_string();
            let json = serde_json::to_string(&deltalake::kernel::Action::Add(add.clone())).map_err(|e| admin_err(format!("encode source Add: {e}")))?;
            Ok(vec![cmd.version.to_string(), add.path, size, json])
        });
        Ok(text_response(["removed_by_version", "path", "size_bytes", "source_add_json"], rows))
    }
}

/// `DELTA HISTORY <table> [LIMIT <n>]` is deliberately read-only.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct DeltaHistoryCmd {
    pub table: String,
    pub limit: usize,
}

pub(crate) fn parse_delta_history(query: &str) -> Result<Option<DeltaHistoryCmd>, String> {
    let Some(rest) = strip_command(query, "delta") else { return Ok(None) };
    let Some(rest) = strip_keyword(rest, "history", char::is_whitespace) else {
        return Err("DELTA supports only: DELTA HISTORY <table> [LIMIT <n>]".to_string());
    };
    let mut parts = rest.split_whitespace();
    let table = parts.next().ok_or("DELTA HISTORY requires a table: DELTA HISTORY <table> [LIMIT <n>]")?;
    let limit = match (parts.next(), parts.next(), parts.next()) {
        (None, None, None) => 100,
        (Some(keyword), Some(value), None) if keyword.eq_ignore_ascii_case("limit") => {
            let limit = value.parse::<usize>().map_err(|_| format!("invalid DELTA HISTORY limit '{value}'"))?;
            if !(1..=10_000).contains(&limit) {
                return Err("DELTA HISTORY limit must be between 1 and 10000".to_string());
            }
            limit
        }
        _ => return Err("expected: DELTA HISTORY <table> [LIMIT <n>]".to_string()),
    };
    Ok(Some(DeltaHistoryCmd { table: table.to_string(), limit }))
}

/// `<table> VERSION <n>`, shared by `DELTA ACTIONS` and `DELTA RECOVERY AUDIT`.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct DeltaVersionCmd {
    pub table: String,
    pub version: u64,
}

fn parse_delta_version_cmd(rest: &str, command: &str) -> Result<DeltaVersionCmd, String> {
    let usage = || format!("expected: {command} <table> VERSION <n>");
    let mut parts = rest.split_whitespace();
    let (Some(table), Some(keyword), Some(value), None) = (parts.next(), parts.next(), parts.next(), parts.next()) else {
        return Err(usage());
    };
    if !keyword.eq_ignore_ascii_case("version") {
        return Err(usage());
    }
    Ok(DeltaVersionCmd { table: table.to_string(), version: value.parse().map_err(|_| format!("invalid Delta version '{value}'"))? })
}

pub(crate) fn parse_delta_actions(query: &str) -> Result<Option<DeltaVersionCmd>, String> {
    let Some(rest) = strip_command(query, "delta") else { return Ok(None) };
    let Some(rest) = strip_keyword(rest, "actions", char::is_whitespace) else { return Ok(None) };
    parse_delta_version_cmd(rest, "DELTA ACTIONS").map(Some)
}

pub(crate) fn parse_delta_recovery_audit(query: &str) -> Result<Option<DeltaVersionCmd>, String> {
    let Some(rest) = strip_command(query, "delta") else { return Ok(None) };
    let Some(rest) = strip_keyword(rest, "recovery", char::is_whitespace) else { return Ok(None) };
    let Some(rest) = strip_keyword(rest.trim(), "audit", char::is_whitespace) else {
        return Err("DELTA RECOVERY supports only: DELTA RECOVERY AUDIT <table> VERSION <n>".to_string());
    };
    parse_delta_version_cmd(rest, "DELTA RECOVERY AUDIT").map(Some)
}

/// An intercepted `OPTIMIZE <table> WHERE date = 'YYYY-MM-DD'` admin command.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct OptimizeCmd {
    pub table: String,
    pub date: chrono::NaiveDate,
    /// Restrict the compaction to one tenant's partition. A whole-date optimize
    /// spans every project's files for that date and can OOM the instance; one
    /// (project, date) partition is the safe unit.
    pub project_id: Option<String>,
}

/// Read and decode the newline-delimited action list of the commit entry `cmd`
/// names, reporting failures as `command`.
async fn commit_actions(log_store: &deltalake::logstore::LogStoreRef, command: &str, cmd: &DeltaVersionCmd) -> PgWireResult<Vec<deltalake::kernel::Action>> {
    let (table, version) = (&cmd.table, cmd.version);
    let bytes = log_store
        .read_commit_entry(version)
        .await
        .map_err(|e| admin_err(format!("{command} '{table}' VERSION {version}: {e}")))?
        .ok_or_else(|| admin_err(format!("{command} '{table}' VERSION {version}: commit not found")))?;
    bytes
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice(line).map_err(|e| admin_err(format!("decode Delta action: {e}"))))
        .collect()
}

/// The all-VARCHAR `Response::Query` shared by the read-only admin commands:
/// `names` are the columns, and each row yields one already-formatted value per
/// column (or an error to surface in place of that row).
fn text_response<const N: usize>(names: [&str; N], rows: impl Iterator<Item = PgWireResult<Vec<String>>> + Send + 'static) -> Vec<Response> {
    let fields: Arc<Vec<FieldInfo>> =
        Arc::new(names.into_iter().map(|name| FieldInfo::new(name.to_string(), None, None, Type::VARCHAR, FieldFormat::Text)).collect());
    let row_fields = fields.clone();
    let rows = rows.map(move |values| {
        let mut encoder = DataRowEncoder::new(row_fields.clone());
        values?.iter().try_for_each(|value| encoder.encode_field(value))?;
        Ok(encoder.take_row())
    });
    vec![Response::Query(QueryResponse::new(fields, stream::iter(rows)))]
}

fn admin_err(msg: impl Into<String>) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new("ERROR".into(), "42601".into(), msg.into())))
}

/// `Ok(inner)` when the admin command's dependency (db handle, buffered layer)
/// was wired in, else the standard "not available on this server" error.
fn require_available<T>(opt: Option<T>, name: &str) -> PgWireResult<T> {
    opt.ok_or_else(|| admin_err(format!("{name} is not available on this server")))
}

/// Remainder after a leading case-insensitive `keyword` that ends at end-of-input
/// or at a `boundary` char — so identifiers merely starting with it
/// (`optimizer_stats`, `aborted`) don't match. Remainder is returned untrimmed.
fn strip_keyword<'a>(s: &'a str, keyword: &str, boundary: fn(char) -> bool) -> Option<&'a str> {
    let (head, rest) = s.split_at_checked(keyword.len())?;
    (head.eq_ignore_ascii_case(keyword) && (rest.is_empty() || rest.starts_with(boundary))).then_some(rest)
}

/// Strip a leading admin keyword plus any trailing `;`, returning the trimmed
/// remainder. `None` when `query` isn't that command.
fn strip_command<'a>(query: &'a str, keyword: &str) -> Option<&'a str> {
    strip_keyword(query.trim().trim_end_matches(';').trim(), keyword, char::is_whitespace).map(str::trim)
}

/// `= '<value>'` → `<value>`, tolerating either quote style and loose spacing.
fn filter_value(rest: &str) -> Result<&str, String> {
    Ok(rest.trim().strip_prefix('=').ok_or("expected: <col> = '<value>'")?.trim().trim_matches(['\'', '"']).trim())
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RollupPolicyCmd {
    Policies { source: String },
    SetPolicy { source: String, table: String, policy: crate::maintenance_coordinator::RollupBuildPolicy },
}

/// Parse explicit policy commands. Resume never defaults to all retained history.
pub(crate) fn parse_rollup_policy(query: &str) -> Result<Option<RollupPolicyCmd>, String> {
    use crate::maintenance_coordinator::RollupBuildPolicy;
    let Some(rest) = strip_command(query, "rollup") else { return Ok(None) };
    let tokens: Vec<_> = rest.split_whitespace().collect();
    let cmd = match tokens.as_slice() {
        [action, source] if action.eq_ignore_ascii_case("policies") => RollupPolicyCmd::Policies { source: (*source).to_owned() },
        [action, source, table] if action.eq_ignore_ascii_case("pause") => {
            RollupPolicyCmd::SetPolicy { source: (*source).to_owned(), table: (*table).to_owned(), policy: RollupBuildPolicy::Paused }
        }
        [action, source, table, from, timestamp] if action.eq_ignore_ascii_case("resume") && from.eq_ignore_ascii_case("from") => {
            let timestamp =
                timestamp.strip_prefix('\'').and_then(|value| value.strip_suffix('\'')).ok_or("ROLLUP RESUME requires a single-quoted RFC3339 timestamp")?;
            let timestamp = chrono::DateTime::parse_from_rfc3339(timestamp).map_err(|error| format!("invalid rollup resume timestamp: {error}"))?;
            if !timestamp.timestamp_subsec_nanos().is_multiple_of(1_000) {
                return Err("rollup resume timestamp must have exact microsecond precision".to_owned());
            }
            RollupPolicyCmd::SetPolicy {
                source: (*source).to_owned(),
                table: (*table).to_owned(),
                policy: RollupBuildPolicy::ResumeFrom { start_micros: timestamp.timestamp_micros() },
            }
        }
        _ => return Err("expected ROLLUP POLICIES <source>, ROLLUP PAUSE <source> <tier>, or ROLLUP RESUME <source> <tier> FROM '<RFC3339>'".to_owned()),
    };
    Ok(Some(cmd))
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FlagCmd {
    Show,
    /// `None` resets to the config value.
    Set(crate::config::RuntimeFlag, Option<u32>),
}

/// `FLAG SHOW`, `FLAG SET <name> ON|OFF|<n>`, `FLAG RESET <name>`; the value must lie in the flag's range.
pub(crate) fn parse_flag(query: &str) -> Result<Option<FlagCmd>, String> {
    let Some(rest) = strip_command(query, "flag") else { return Ok(None) };
    let flag = |name: &str| {
        name.parse().map_err(|_| format!("unknown flag '{name}'; overridable: {}", <crate::config::RuntimeFlag as strum::VariantNames>::VARIANTS.join(", ")))
    };
    let is = |token: &str, word: &str| token.eq_ignore_ascii_case(word);
    Ok(Some(match rest.split_whitespace().collect::<Vec<_>>().as_slice() {
        [action] if is(action, "show") => FlagCmd::Show,
        [action, name, value] if is(action, "set") => {
            let flag: crate::config::RuntimeFlag = flag(name)?;
            let v = if is(value, "on") || is(value, "off") { Some(u32::from(is(value, "on"))) } else { value.parse().ok() };
            match v.filter(|v| flag.range().contains(v)) {
                Some(v) => FlagCmd::Set(flag, Some(v)),
                None => return Err(format!("{name} accepts {:?} (booleans ON|OFF), got '{value}'", flag.range())),
            }
        }
        [action, name] if is(action, "reset") => FlagCmd::Set(flag(name)?, None),
        _ => return Err("expected FLAG SHOW, FLAG SET <name> ON|OFF|<n>, or FLAG RESET <name>".to_owned()),
    }))
}

/// Parse `OPTIMIZE <table> WHERE date = 'YYYY-MM-DD'`.
///
/// - `Ok(None)`: not an OPTIMIZE statement — fall through to DataFusion.
/// - `Ok(Some(_))`: valid, run it.
/// - `Err(msg)`: it *is* OPTIMIZE but malformed. A bare `OPTIMIZE <table>` is
///   rejected on purpose — an unbounded in-process compaction can OOM.
pub(crate) fn parse_optimize(query: &str) -> Result<Option<OptimizeCmd>, String> {
    let Some(rest) = strip_command(query, "optimize") else { return Ok(None) };
    let (table, where_part) = rest.split_once(char::is_whitespace).map(|(t, w)| (t.trim(), w.trim())).unwrap_or((rest, ""));
    if table.is_empty() {
        return Err("OPTIMIZE requires a table and date: OPTIMIZE <table> WHERE date = 'YYYY-MM-DD'".to_string());
    }
    let Some(conds) = strip_keyword(where_part, "where", char::is_whitespace) else {
        return Err(format!(
            "OPTIMIZE {table} needs a date filter: OPTIMIZE {table} WHERE date = 'YYYY-MM-DD' (bare OPTIMIZE is disabled — it would compact all history in-process)"
        ));
    };
    // Values are simple quoted literals, so splitting on ` AND ` needs no
    // nesting awareness.
    static AND: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\s+and\s+").unwrap());
    let (date, project_id) = AND.split(conds.trim()).try_fold((None, None), |(date, project_id), cond| {
        let cond = cond.trim();
        let column = |name| strip_keyword(cond, name, |c: char| c.is_whitespace() || c == '=');
        match (column("date"), column("project_id")) {
            (Some(rest), _) => {
                let val = filter_value(rest)?;
                Ok((Some(val.parse::<chrono::NaiveDate>().map_err(|_| format!("invalid date '{val}', expected YYYY-MM-DD"))?), project_id))
            }
            (_, Some(rest)) => Ok((date, Some(filter_value(rest)?.to_string()))),
            _ => Err("OPTIMIZE supports only `date` and `project_id` filters".to_string()),
        }
    })?;
    let date = date.ok_or("OPTIMIZE requires a date filter: WHERE date = 'YYYY-MM-DD'")?;
    Ok(Some(OptimizeCmd { table: table.to_string(), date, project_id }))
}

/// An intercepted `VACUUM <table> [RETAIN <n> HOURS]` admin command.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct VacuumCmd {
    pub table: String,
    /// `None` → use the configured default retention.
    pub retention_hours: Option<u64>,
}

/// Parse `VACUUM <table> [RETAIN <n> HOURS]`.
///
/// - `Ok(None)`: not a VACUUM statement — fall through to DataFusion.
/// - `Ok(Some(_))`: valid, run it.
/// - `Err(msg)`: it *is* VACUUM but malformed. A bare `VACUUM` (no table) is
///   rejected on purpose. VACUUM is table-wide and takes no date filter;
///   `RETAIN <n> HOURS` overrides the configured retention.
pub(crate) fn parse_vacuum(query: &str) -> Result<Option<VacuumCmd>, String> {
    let Some(rest) = strip_command(query, "vacuum") else { return Ok(None) };
    let (table, tail) = rest.split_once(char::is_whitespace).map(|(t, w)| (t.trim(), w.trim())).unwrap_or((rest, ""));
    if table.is_empty() {
        return Err("VACUUM requires a table: VACUUM <table> [RETAIN <n> HOURS] (bare VACUUM is disabled — name the table)".to_string());
    }
    let retention_hours = (!tail.is_empty())
        .then(|| {
            let lower = tail.to_ascii_lowercase();
            let after = strip_keyword(&lower, "retain", char::is_whitespace)
                .ok_or_else(|| format!("VACUUM {table}: expected optional `RETAIN <n> HOURS`, got '{tail}'"))?
                .trim();
            let num = after.strip_suffix("hours").or_else(|| after.strip_suffix("hour")).unwrap_or(after).trim();
            num.parse::<u64>().map_err(|_| format!("VACUUM {table}: invalid retention '{after}', expected `RETAIN <n> HOURS`"))
        })
        .transpose()?;
    Ok(Some(VacuumCmd { table: table.to_string(), retention_hours }))
}

/// An intercepted `EXPIRE PROJECT '<id>' TABLE <source> OLDER THAN <n> DAYS [DRY RUN]` admin command.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct ExpireCmd {
    pub project_id: String,
    pub table: String,
    pub days: u16,
    pub dry_run: bool,
}

/// `Ok(None)`: not EXPIRE. `Err`: malformed — it deletes data, so nothing is defaulted.
pub(crate) fn parse_expire(query: &str) -> Result<Option<ExpireCmd>, String> {
    static ARGS: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(?i)^project\s+'([^'/]+)'\s+table\s+(\w+)\s+older\s+than\s+(\d+)\s+days(\s+dry\s+run)?$").unwrap());
    let Some(rest) = strip_command(query, "expire") else { return Ok(None) };
    ARGS.captures(rest)
        .and_then(|c| Some(ExpireCmd { project_id: c[1].to_string(), table: c[2].to_string(), days: c[3].parse().ok()?, dry_run: c.get(4).is_some() }))
        .map(Some)
        .ok_or_else(|| "expected: EXPIRE PROJECT '<id>' TABLE <source> OLDER THAN <n> DAYS [DRY RUN]".to_string())
}

/// Parse a bare `FLUSH` admin command (not a Postgres statement, so safe to
/// intercept). No arguments on purpose: it drains the whole MemBuffer.
pub(crate) fn parse_flush(query: &str) -> bool {
    strip_command(query, "flush").is_some_and(str::is_empty)
}

/// Parse the leased pre-deploy write fence. Kept distinct from `FLUSH`, which
/// remains an online maintenance command and must not change admission state.
pub(crate) fn parse_handoff(query: &str) -> bool {
    strip_command(query, "handoff").is_some_and(str::is_empty)
}

/// Rewrites Postgres synonyms that DataFusion's SQL parser doesn't accept:
/// `ABORT [ WORK | TRANSACTION ]` → `ROLLBACK` (some pools emit it on session
/// acquisition), plus the `row_to_json` rewrite below.
fn rewrite_pg_synonyms(query: &str) -> Cow<'_, str> {
    let query = strip_keyword(query.trim_start(), "ABORT", |c| c.is_whitespace() || c == ';')
        .map_or(Cow::Borrowed(query), |rest| Cow::Owned(format!("ROLLBACK{rest}")));
    rewrite_row_to_json_record(&query).map_or(query, Cow::Owned)
}

/// Rewrites `row_to_json(t)` over a derived-table alias, which DataFusion
/// rejects while planning the SQL — before any analyzer rule could see it.
///
/// An AST rewrite, not a text substitution: anything that fails to parse, or
/// that the visitor declines to touch, is returned unchanged, so a malformed
/// statement can never be turned into a different valid one here.
fn rewrite_row_to_json_record(query: &str) -> Option<String> {
    use datafusion::sql::sqlparser::{dialect::PostgreSqlDialect, parser::Parser};

    if !crate::read::optimizers::might_need_rewrite(query) {
        return None;
    }
    let mut statements = Parser::parse_sql(&PostgreSqlDialect {}, query).ok()?;
    let [statement] = statements.as_mut_slice() else {
        return None;
    };
    crate::read::optimizers::rewrite(statement).then(|| statement.to_string())
}

/// What a statement DOES, as far as the wire layer needs to know. A type, not a `&str`: the
/// statement-timeout exemption branches on it, and a string there can only be re-parsed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum QueryKind {
    Select,
    Dml,
    Ddl,
    Other,
}

impl QueryKind {
    // Dropping a write at the deadline can report failure after a partial commit.
    fn timed(self) -> bool {
        matches!(self, Self::Select | Self::Other)
    }

    /// The `query.type` span field.
    fn as_str(self) -> &'static str {
        match self {
            Self::Select => "SELECT",
            Self::Dml => "DML",
            Self::Ddl => "DDL",
            Self::Other => "OTHER",
        }
    }
}

// A CTE can end directly against the next keyword. Scan whole words
// only until we know the operation, including writes after a first read.
fn classify_query(query: &str) -> (QueryKind, &'static str, String) {
    let q = normalized_query(query);
    let mut result = (QueryKind::Other, "UNKNOWN");
    for (i, word) in q.split(|c: char| !c.is_alphanumeric() && !matches!(c, '_' | '$')).enumerate() {
        result = match word {
            "select" => (QueryKind::Select, "SELECT"),
            "insert" => (QueryKind::Dml, "INSERT"),
            "update" => (QueryKind::Dml, "UPDATE"),
            "delete" => (QueryKind::Dml, "DELETE"),
            "merge" => (QueryKind::Dml, "MERGE"),
            "create" => (QueryKind::Ddl, "CREATE"),
            "drop" => (QueryKind::Ddl, "DROP"),
            "alter" => (QueryKind::Ddl, "ALTER"),
            _ => continue,
        };
        if !result.0.timed() {
            if i > 0 && parsed_read(query) {
                result = (QueryKind::Select, "SELECT");
            }
            break;
        }
        if i == 0 && !q.trim_end_matches(';').contains(';') {
            break;
        }
    }
    (result.0, result.1, q)
}

/// Keep comment delimiters inside literals and escaped quotes inside their
/// tokens. Partial parses cannot safely contribute text to diagnostics.
fn normalized_query(query: &str) -> String {
    use datafusion::sql::sqlparser::{
        dialect::PostgreSqlDialect,
        tokenizer::{Token::*, Tokenizer},
    };
    use std::fmt::Write as _;
    // A vector of tokens for a VALUES batch can dwarf the input. Strip
    // ordinary literals first, using the lexer for ambiguous quoting.
    static STRING: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?is)(?:e|u&)?'(?:''|[^'])*'").unwrap());
    static SPECIAL: LazyLock<Regex> = LazyLock::new(|| Regex::new(r#"--|/\*|['"]|\$[\w]*\$"#).unwrap());
    static NUMBER: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\b(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?\b").unwrap());
    static WHITESPACE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\s+").unwrap());
    if !query.contains("\\'") {
        let stripped = STRING.replace_all(query, "?");
        if !SPECIAL.is_match(&stripped) {
            let q = NUMBER.replace_all(&stripped, "?");
            return WHITESPACE.replace_all(&q, " ").trim().to_ascii_lowercase();
        }
    }
    if query.len() >= GIANT_STMT_BYTES && query.split_ascii_whitespace().next().is_some_and(|s| s.eq_ignore_ascii_case("insert")) {
        return "insert ...".to_owned();
    }
    let Ok(tokens) = Tokenizer::new(&PostgreSqlDialect {}, query).tokenize_with_location() else { return String::new() };
    let mut q = String::with_capacity(query.len().min(4096));
    for token in tokens {
        match token.token {
            Whitespace(_) => {
                if !q.is_empty() && !q.ends_with(' ') {
                    q.push(' ')
                }
            }
            Number(..)
            | SingleQuotedString(_)
            | DoubleQuotedString(_)
            | DollarQuotedString(_)
            | NationalStringLiteral(_)
            | EscapedStringLiteral(_)
            | UnicodeStringLiteral(_)
            | HexStringLiteral(_)
            | SingleQuotedByteStringLiteral(_)
            | DoubleQuotedByteStringLiteral(_)
            | QuoteDelimitedStringLiteral(_)
            | NationalQuoteDelimitedStringLiteral(_)
            | SingleQuotedRawStringLiteral(_)
            | DoubleQuotedRawStringLiteral(_)
            | TripleSingleQuotedString(_)
            | TripleDoubleQuotedString(_)
            | TripleSingleQuotedByteStringLiteral(_)
            | TripleDoubleQuotedByteStringLiteral(_)
            | TripleSingleQuotedRawStringLiteral(_)
            | TripleDoubleQuotedRawStringLiteral(_) => q.push('?'),
            Placeholder(name) if name.starts_with('$') => q.push_str("$?"),
            other => write!(q, "{other}").unwrap(),
        }
    }
    q.truncate(q.trim_end().len());
    q.make_ascii_lowercase();
    q
}

fn query_template(query: String) -> String {
    if let Some((end, _)) = query.char_indices().nth(512) { format!("{}...", &query[..end]) } else { query }
}

/// Emit one bounded event for statements slow enough to affect the tail. Table
/// and project dimensions are extracted only for diagnosis; raw SQL is never
/// included in this event.
fn record_statement_latency(
    context: &StatementLatency, stage: &'static str, duration_us: u64, rows: u64, failure: Option<&PgWireError>, phases: Option<(u64, u64)>,
) {
    if let Some(metrics) = &context.metrics {
        metrics.record_pgwire_query(duration_us);
    }
    // Emitted here, inside the query span, so a failure names the query that
    // caused it (`LoggingErrorHandler` runs outside the span and cannot).
    // Failures always, successes only when slow.
    const SLOW_QUERY_US: u64 = 1_000_000;
    let slow = duration_us >= SLOW_QUERY_US;
    let success = failure.is_none();
    if success && !slow {
        return;
    }
    let StatementLatency { fingerprint, template, tables, operation, project_id, protocol, .. } = context;
    macro_rules! statement_event {
        ($emit:ident, $event:literal, $message:literal $(, $field:ident = $value:expr)*) => {
            $emit!(
                event = $event,
                query.class = operation,
                query.fingerprint = %fingerprint,
                query.template = %template,
                query.tables = %tables,
                project.id = %project_id,
                protocol,
                stage,
                duration_us,
                $($field = $value,)*
                $message
            )
        };
    }
    if let Some(error) = failure {
        metrics::counter!(crate::database::scan_metric_names::PGWIRE_FAILED_STATEMENT).increment(1);
        warn!(
            event = "pgwire.failed_statement",
            failure.class = stream_failure_class(error),
            query.class = operation,
            query.fingerprint = %fingerprint,
            query.template = %template,
            query.tables = %tables,
            project.id = %project_id,
            protocol,
            stage,
            duration_us,
            "PostgreSQL statement failed"
        );
    }
    if slow {
        let (planned_us, first_row_us) = phases.map_or((None, None), |(planned, first)| (Some(planned), Some(first)));
        statement_event!(
            info,
            "pgwire.slow_statement",
            "slow PostgreSQL statement",
            success = success,
            rows = rows,
            planned_us = planned_us,
            first_row_us = first_row_us
        );
    }
}

/// Bounded startup identity only; never capture the complete metadata or cancel secret.
fn client_application_name(client: &impl ClientInfo) -> String {
    client.metadata().get("application_name").map_or_else(String::new, |name| name.chars().take(128).filter(|ch| !ch.is_control()).collect())
}

/// Prepare/Describe failures have no execution latency sample or bound values.
#[instrument(
    name = "postgres.query.prepare_failure",
    skip_all,
    fields(client.application_name = %client_application_name(client), client.address = %client.socket_addr(), client.pid = client.pid_and_secret_key().0)
)]
fn record_extended_failure(client: &impl ClientInfo, query: &str, stage: &'static str, started: Instant, error: &PgWireError) {
    let context = StatementLatency::new(query, "extended", None, started, None);
    record_statement_latency(&context, stage, started.elapsed().as_micros() as u64, 0, Some(error), None);
}

/// The value bound to `project_id = $N` (optionally `$N::type`) in an extended-protocol
/// statement, so its slow/failed events name the project; text bytes only, ≤128 chars.
fn bound_project_id(query: &str, parameters: &[Option<bytes::Bytes>]) -> Option<String> {
    static PLACEHOLDER: LazyLock<Regex> = LazyLock::new(|| Regex::new(r#"(?i)\bproject_id\s*=\s*\$(\d+)"#).unwrap());
    let n: usize = PLACEHOLDER.captures(query)?.get(1)?.as_str().parse().ok()?;
    let value = std::str::from_utf8(parameters.get(n.checked_sub(1)?)?.as_deref()?).ok()?;
    (!value.is_empty() && value.len() <= 128 && !value.chars().any(char::is_control)).then(|| value.to_owned())
}

fn query_dimensions<'a>(query: &'a str, shape: &str) -> (String, &'a str) {
    static TABLES: LazyLock<Regex> = LazyLock::new(|| Regex::new(r#"(?i)\b(?:from|join|into|update|table)\s+([\w.\"]+)"#).unwrap());
    static PROJECT: LazyLock<Regex> = LazyLock::new(|| Regex::new(r#"(?i)\bproject_id\s*=\s*'([^']{1,128})'"#).unwrap());
    let tables = TABLES.captures_iter(shape).filter_map(|captures| Some(captures.get(1)?.as_str())).take(3).collect::<Vec<_>>().join(",");
    (tables, PROJECT.captures(query).and_then(|captures| captures.get(1)).map_or("", |m| m.as_str()))
}

#[async_trait]
impl SimpleQueryHandler for LoggingSimpleQueryHandler {
    #[instrument(
        name = "postgres.query.simple",
        skip_all,
        fields(
            query.text = Empty, query.type = Empty, query.operation = Empty, db.system = "postgresql", db.operation = Empty,
            client.application_name = %client_application_name(client), client.address = %client.socket_addr(), client.pid = client.pid_and_secret_key().0
        )
    )]
    async fn do_query<C>(&self, client: &mut C, query: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let rewritten = rewrite_pg_synonyms(query);
        let query = rewritten.as_ref();

        // Admin commands, caught before DataFusion (whose parser rejects them).
        // Order is significant: `parse_delta_history` ERRORS on any other DELTA
        // statement, so it stays last of the three DELTA parsers.
        macro_rules! admin {
            ($parse:ident => $run:ident) => {
                if let Some(cmd) = $parse(query).map_err(admin_err)? {
                    return self.$run(cmd).await;
                }
            };
            ($parse:ident, $run:ident) => {
                if $parse(query) {
                    return self.$run().await;
                }
            };
        }
        admin!(parse_rollup_policy => run_rollup_policy);
        admin!(parse_flag => run_flag);
        admin!(parse_optimize => run_optimize);
        admin!(parse_vacuum => run_vacuum);
        admin!(parse_expire => run_expire);
        if let Some(payload) = query.strip_prefix("DELTA RECOVERY APPLY '").and_then(|s| s.strip_suffix('\'')) {
            let db = require_available(self.db.as_ref(), "DELTA RECOVERY")?;
            let n = db.recover_spans(payload).await.map_err(|e| admin_err(e.to_string()))?;
            return Ok(vec![Response::Execution(Tag::new(&format!("RESTORED {n}")))]);
        }
        admin!(parse_delta_recovery_audit => run_delta_recovery_audit);
        admin!(parse_delta_actions => run_delta_actions);
        admin!(parse_delta_history => run_delta_history);
        admin!(parse_flush, run_flush);
        admin!(parse_handoff, run_handoff);

        let client_timeout = client_statement_timeout(client);
        run_statement(
            self.scan_metrics.clone(),
            self.max_statement_secs,
            client_timeout,
            query,
            ("simple", None),
            <DfSessionService as SimpleQueryHandler>::do_query(&self.inner, client, query),
            |responses: Vec<Response>, deadline, context| {
                responses.into_iter().map(|response| with_response_deadline(response, deadline, context.clone())).collect()
            },
        )
        .await
    }
}

/// Extended query handler with tracing
pub struct LoggingExtendedQueryHandler {
    inner: DfSessionService,
    scan_metrics: Option<Arc<crate::database::ScanMetrics>>,
    max_statement_secs: u64,
    query_parser: Arc<RewritingQueryParser>,
}

#[bon::bon]
impl LoggingExtendedQueryHandler {
    #[builder]
    pub fn new(
        session_context: Arc<SessionContext>, hooks: Vec<Arc<dyn QueryHook>>, scan_metrics: Option<Arc<crate::database::ScanMetrics>>,
        #[builder(default = DEFAULT_MAX_STATEMENT_SECS)] max_statement_secs: u64,
    ) -> Self {
        let inner = DfSessionService::new_with_hooks(session_context, hooks);
        let query_parser = Arc::new(RewritingQueryParser { inner: ExtendedQueryHandler::query_parser(&inner) });
        Self { inner, scan_metrics, max_statement_secs, query_parser }
    }
}

/// Applies the same statement rewrites to the extended protocol that
/// `rewrite_pg_synonyms` applies to the simple one, so identical SQL does not
/// succeed or fail depending on how the client sent it.
pub struct RewritingQueryParser {
    inner: Arc<<DfSessionService as ExtendedQueryHandler>::QueryParser>,
}

#[async_trait]
impl datafusion_postgres::pgwire::api::stmt::QueryParser for RewritingQueryParser {
    type Statement = <DfSessionService as ExtendedQueryHandler>::Statement;

    async fn parse_sql<C>(&self, client: &C, sql: &str, types: &[Option<Type>]) -> PgWireResult<Option<Self::Statement>>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        let rewritten = rewrite_row_to_json_record(sql);
        let started = Instant::now();
        self.inner
            .parse_sql(client, rewritten.as_deref().unwrap_or(sql), types)
            .await
            .inspect_err(|error| record_extended_failure(client, sql, "parse", started, error))
    }

    fn get_parameter_types(&self, statement: &Self::Statement) -> PgWireResult<Vec<Type>> {
        self.inner.get_parameter_types(statement)
    }

    fn get_result_schema(
        &self, statement: &Self::Statement, format: Option<&datafusion_postgres::pgwire::api::portal::Format>,
    ) -> PgWireResult<Vec<FieldInfo>> {
        self.inner.get_result_schema(statement, format)
    }
}

#[async_trait]
impl ExtendedQueryHandler for LoggingExtendedQueryHandler {
    type Statement = <DfSessionService as ExtendedQueryHandler>::Statement;
    type QueryParser = RewritingQueryParser;

    fn query_parser(&self) -> Arc<Self::QueryParser> {
        Arc::clone(&self.query_parser)
    }

    async fn do_describe_statement<C>(&self, client: &mut C, statement: &StoredStatement<Self::Statement>) -> PgWireResult<DescribeStatementResponse>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let started = Instant::now();
        self.inner
            .do_describe_statement(client, statement)
            .await
            .inspect_err(|error| record_extended_failure(client, &statement.statement.0, "describe_statement", started, error))
    }

    async fn do_describe_portal<C>(&self, client: &mut C, portal: &Portal<Self::Statement>) -> PgWireResult<DescribePortalResponse>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let started = Instant::now();
        self.inner
            .do_describe_portal(client, portal)
            .await
            .inspect_err(|error| record_extended_failure(client, &portal.statement.statement.0, "describe_portal", started, error))
    }

    #[instrument(
        name = "postgres.query.extended",
        skip_all,
        fields(
            query.text = Empty, query.type = Empty, query.operation = Empty, query.portal = %portal.name, query.max_rows = max_rows,
            db.system = "postgresql", db.operation = Empty,
            client.application_name = %client_application_name(client), client.address = %client.socket_addr(), client.pid = client.pid_and_secret_key().0
        )
    )]
    async fn do_query<C>(&self, client: &mut C, portal: &Portal<Self::Statement>, max_rows: usize) -> PgWireResult<Response>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let query = &portal.statement.statement.0;
        let client_timeout = client_statement_timeout(client);
        run_statement(
            self.scan_metrics.clone(),
            self.max_statement_secs,
            client_timeout,
            query,
            ("extended", bound_project_id(query, &portal.parameters)),
            <DfSessionService as ExtendedQueryHandler>::do_query(&self.inner, client, portal, max_rows),
            with_response_deadline,
        )
        .await
    }
}

fn handler_factory(
    session_context: Arc<SessionContext>, auth_config: AuthConfig, scan_metrics: Option<Arc<crate::database::ScanMetrics>>, db: Option<Arc<Database>>,
) -> Arc<LoggingHandlerFactory> {
    let max_statement_secs = db.as_ref().map_or(DEFAULT_MAX_STATEMENT_SECS, |db| db.config().core.timefusion_pgwire_max_statement_secs);
    Arc::new(
        LoggingHandlerFactory::builder()
            .session_context(session_context)
            .auth_config(auth_config)
            .max_statement_secs(max_statement_secs)
            .maybe_scan_metrics(scan_metrics)
            .maybe_db(db)
            .build(),
    )
}

/// Start the server with custom handlers. `db` enables the admin commands
/// (OPTIMIZE / VACUUM / FLUSH / HANDOFF); without it they error as unavailable.
pub async fn serve_with_logging(
    session_context: Arc<SessionContext>, options: &datafusion_postgres::ServerOptions, auth_config: AuthConfig,
    scan_metrics: Option<Arc<crate::database::ScanMetrics>>, db: Option<Arc<Database>>, shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> Result<(), Box<dyn std::error::Error>> {
    let handlers = handler_factory(session_context, auth_config, scan_metrics, db);
    datafusion_postgres::serve_with_handlers(handlers, options, shutdown).await?;
    Ok(())
}

/// Variant of `serve_with_logging` over a pre-bound listener. The listener's
/// host/port/backlog were set at bind time; `options` here contributes only
/// TLS config and connection-limit settings.
pub async fn serve_with_listener(
    listener: tokio::net::TcpListener, session_context: Arc<SessionContext>, options: &datafusion_postgres::ServerOptions, auth_config: AuthConfig,
    scan_metrics: Option<Arc<crate::database::ScanMetrics>>, db: Option<Arc<Database>>, shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> Result<(), Box<dyn std::error::Error>> {
    let handlers = handler_factory(session_context, auth_config, scan_metrics, db);
    datafusion_postgres::serve_with_listener(listener, handlers, options, shutdown).await?;
    Ok(())
}

#[cfg(test)]
mod pgwire_handlers_tests {
    use super::{
        StatementLatency, is_client_sql_error, normalized_query, parse_delta_actions, parse_delta_history, parse_delta_recovery_audit, parse_flush,
        parse_handoff, parse_optimize, parse_vacuum, query_dimensions, rewrite_pg_synonyms, with_response_deadline,
    };
    use datafusion_postgres::pgwire::{
        api::results::{QueryResponse, Response},
        error::PgWireError,
        messages::data::DataRow,
    };
    use futures::StreamExt;
    use std::{sync::Arc, time::Duration};
    use test_case::test_case;

    /// Admin-command tables flatten the parsed fields into one `|`-joined literal (one expected value pins every field); a rejection becomes `Err(())`.
    type Parsed = Result<Option<String>, ()>;

    #[test_case("PgWire internal error: Error during planning: table 'datafusion.public.metrics' not found" => true ; "unknown table")]
    #[test_case("SQL error: ParserError(\"Expected: an expression, found: EOF\")" => true ; "syntax")]
    #[test_case("Schema error: No field named nope." => true ; "unknown column")]
    #[test_case("Optimizer rule 'simplify_expressions' failed\ncaused by\nArrow error: Cast error: Cannot cast string '1.5' to value of Int64 type" => true ; "a literal that is not a value of its column")]
    #[test_case("Execution error: Insert error for project p table t: TimeFusion is draining for deployment; retry on the replacement" => true ; "deploy drain refusal")]
    #[test_case("Internal error: Physical input schema should be the same" => false ; "engine bug")]
    #[test_case("Resources exhausted: Failed to allocate additional 1.0 GB" => false ; "pool exhausted")]
    fn client_sql_errors_are_not_server_faults(message: &str) -> bool {
        is_client_sql_error(message)
    }

    #[test_case(crate::write::DRAINING => "draining")]
    #[test_case("Schema error: No field named nope." => "client_sql")]
    #[test_case("sql parser error: Expected: joined table, found: as" => "client_sql")]
    #[test_case("Error during planning: Resources exhausted" => "resource")]
    #[test_case("Execution error: storage unavailable" => "other")]
    fn classify_statement_failure(message: &str) -> &'static str {
        super::stream_failure_class(&super::admin_err(message))
    }

    #[tokio::test(start_paused = true)]
    async fn query_stream_observes_the_server_deadline() {
        let delay = Duration::from_secs(2);
        let rows = futures::stream::iter(0..3).then(move |_| async move {
            tokio::time::sleep(delay).await;
            Ok(DataRow::new(bytes::BytesMut::new(), 0))
        });
        let budget = Duration::from_secs(3);
        let deadline = tokio::time::Instant::now() + budget;
        let context = Arc::new(StatementLatency::new("SELECT 1", "simple", Some(budget), std::time::Instant::now(), None));
        let Response::Query(mut response) = with_response_deadline(Response::Query(QueryResponse::new(Arc::new(vec![]), rows)), Some(deadline), context) else {
            panic!("expected query response");
        };
        assert!(matches!(response.data_rows.next().await, Some(Ok(_))));
        assert!(matches!(response.data_rows.next().await, Some(Err(PgWireError::UserError(_)))));
        assert_eq!(tokio::time::Instant::now(), deadline);
        assert!(response.data_rows.next().await.is_none());
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn late_stream_failures_keep_scrubbed_query_context() -> anyhow::Result<()> {
        use crate::{
            database::scan_metric_names::PGWIRE_FAILED_STATEMENT,
            observability::{counter_value, init_local_metrics_for_test},
        };
        init_local_metrics_for_test();
        let before = counter_value(PGWIRE_FAILED_STATEMENT);
        let log = tempfile::NamedTempFile::new()?;
        let subscriber = tracing_subscriber::fmt().without_time().with_ansi(false).with_writer(std::sync::Mutex::new(log.reopen()?)).finish();
        {
            // A thread-local default plus the current-thread runtime makes the
            // capture independent of other tests installing tracing dispatchers.
            let _subscriber = tracing::subscriber::set_default(subscriber);
            for (case, deadline, fails, stalls) in [
                ("error", false, true, false),
                ("bounded_error", true, true, false),
                ("timeout", true, true, true),
                ("success", false, false, false),
                ("bounded_success", true, false, false),
            ] {
                let rows = if stalls {
                    futures::stream::pending().boxed()
                } else {
                    futures::stream::iter([if fails {
                        Err(PgWireError::ApiError(Box::new(
                            datafusion::error::DataFusionError::ResourcesExhausted("sort reservation detail".into()).context("outer sort context"),
                        )))
                    } else {
                        Ok(DataRow::new(bytes::BytesMut::new(), 0))
                    }])
                    .boxed()
                };
                let span = tracing::info_span!("query_context", case, query.text = tracing::field::Empty);
                let query = "SELECT 'private-literal-canary' AS value FROM otel_logs_and_spans";
                let timeout = deadline.then_some(Duration::from_secs(1));
                let response = span.in_scope(|| {
                    let context = Arc::new(StatementLatency::new(query, "extended", timeout, std::time::Instant::now(), None));
                    with_response_deadline(
                        Response::Query(QueryResponse::new(Arc::new(vec![]), rows)),
                        timeout.map(|timeout| tokio::time::Instant::now() + timeout),
                        context,
                    )
                });
                drop(span);
                let Response::Query(mut response) = response else { panic!("expected query response") };
                assert_eq!(response.data_rows.next().await.unwrap().is_err(), fails, "{case}");
                assert!(response.data_rows.next().await.is_none(), "{case}");
            }
            let failure = crate::server::pg_compat::statement_timeout_error();
            super::record_statement_latency(
                &StatementLatency::new("SELECT 'private-literal-canary' FROM otel_logs_and_spans", "simple", None, std::time::Instant::now(), None),
                "execute",
                10,
                0,
                Some(&failure),
                None,
            );
        }
        let output = std::fs::read_to_string(log.path())?;
        let failures: Vec<_> = output.lines().filter(|line| line.contains("pgwire.stream_failed")).collect();
        assert_eq!(failures.len(), 3, "late failures must be attributed: {output}");
        assert!(failures.iter().all(|line| {
            line.contains("query_context")
                && line.contains("query.text")
                && line.contains("query.fingerprint")
                && line.contains("query.template")
                && line.contains("query.tables=otel_logs_and_spans")
                && line.contains("protocol=\"extended\"")
        }));
        assert_eq!(failures.iter().filter(|line| line.contains("failure.class=\"resource\"")).count(), 2, "resource failures must be classified: {output}");
        assert_eq!(
            failures.iter().filter(|line| line.contains("failure.class=\"statement_timeout\"")).count(),
            1,
            "stream timeout must be classified: {output}"
        );
        assert_eq!(
            failures.iter().filter(|line| line.contains("deadline_ms=Some(1000)")).count(),
            2,
            "bounded failures must carry the effective deadline: {output}"
        );
        assert_eq!(failures.iter().filter(|line| line.contains("sort reservation detail")).count(), 2, "resource cause must stay on the event line: {output}");
        assert_eq!(counter_value(PGWIRE_FAILED_STATEMENT), before + 1, "late stream failures have their own counter");
        let failed_statement = output.lines().find(|line| line.contains("pgwire.failed_statement")).expect("pre-stream failure event");
        assert!(
            failed_statement.contains("failure.class=\"statement_timeout\"")
                && failed_statement.contains("query.fingerprint")
                && failed_statement.contains("query.template")
                && failed_statement.contains("protocol=\"simple\""),
            "pre-stream failure must carry the same attribution: {failed_statement}"
        );
        assert!(!output.contains("private-literal-canary"));
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn prepare_failures_keep_scrubbed_query_context_over_pgwire() -> anyhow::Result<()> {
        use tokio_postgres::NoTls;
        let log = tempfile::NamedTempFile::new()?;
        let subscriber = tracing_subscriber::fmt().without_time().with_ansi(false).with_writer(std::sync::Mutex::new(log.reopen()?)).finish();
        let _subscriber = tracing::subscriber::set_default(subscriber);
        let ctx = datafusion::prelude::SessionContext::new();
        ctx.register_batch(
            "otel_logs_and_spans",
            arrow::record_batch::RecordBatch::new_empty(Arc::new(arrow::datatypes::Schema::new(vec![arrow::datatypes::Field::new(
                "resource___service___name",
                arrow::datatypes::DataType::Utf8,
                true,
            )]))),
        )?;
        // Planning succeeds, but PostgreSQL cannot describe a Decimal256 field.
        ctx.register_batch(
            "unsupported_wire",
            arrow::record_batch::RecordBatch::new_empty(Arc::new(arrow::datatypes::Schema::new(vec![arrow::datatypes::Field::new(
                "amount",
                arrow::datatypes::DataType::Decimal256(40, 0),
                true,
            )]))),
        )?;
        ctx.register_batch(
            "stream_failure",
            arrow::record_batch::RecordBatch::try_from_iter([("divisor", Arc::new(arrow::array::Int64Array::from(vec![0_i64])) as arrow::array::ArrayRef)])?,
        )?;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let shutdown = tokio_util::sync::CancellationToken::new();
        let stop = shutdown.clone().cancelled_owned();
        let mut tasks = tokio::task::JoinSet::new();
        let password = uuid::Uuid::new_v4().to_string();
        let server_password = password.clone();
        tasks.spawn(async move {
            super::serve_with_listener(
                listener,
                Arc::new(ctx),
                &datafusion_postgres::ServerOptions::new(),
                super::AuthConfig { username: "postgres".into(), password: Some(server_password) },
                None,
                None,
                stop,
            )
            .await
            .map_err(|error| anyhow::anyhow!("{error}"))
        });
        let socket = tokio::net::TcpStream::connect(("127.0.0.1", port)).await?;
        let client_addr = socket.local_addr()?;
        let (client, connection) =
            tokio_postgres::Config::new().user("postgres").password(&password).application_name("caller-primary\nprobe").connect_raw(socket, NoTls).await?;
        tasks.spawn(async move { connection.await.map_err(anyhow::Error::from) });
        for sql in ["SELECT 'private-literal-canary', {", "SELECT service, 'private-literal-canary' FROM otel_logs_and_spans"] {
            assert!(client.simple_query(sql).await.is_err());
            assert!(client.prepare(sql).await.is_err());
        }
        assert!(client.prepare("SELECT amount, 'private-literal-canary' FROM unsupported_wire").await.is_err());
        assert!(client.simple_query("SELECT 42 / divisor FROM stream_failure").await.is_err());
        assert!(client.query("SELECT 42 / divisor FROM stream_failure", &[]).await.is_err());
        assert_eq!(client.query_one("SELECT 42::BIGINT", &[]).await?.get::<_, i64>(0), 42, "errors do not poison the connection");
        // Send Parse/Bind/DescribePortal directly: the regular client prepares
        // through DescribeStatement and cannot construct an unsupported statement.
        let (portal_addr, portal_pid) = tokio::time::timeout(Duration::from_secs(10), async {
            use datafusion_postgres::pgwire::messages::{
                Message,
                extendedquery::{Bind, Describe, Parse, Sync},
                startup::{Password, Startup},
            };
            use tokio::io::AsyncWriteExt;
            async fn receive(socket: &mut tokio::net::TcpStream) -> anyhow::Result<(u8, Vec<u8>)> {
                use tokio::io::AsyncReadExt;
                let tag = socket.read_u8().await?;
                let length = socket.read_u32().await?;
                anyhow::ensure!(length >= 4, "invalid backend frame");
                let mut body = vec![0; length as usize - 4];
                socket.read_exact(&mut body).await?;
                Ok((tag, body))
            }
            let mut socket = tokio::net::TcpStream::connect(("127.0.0.1", port)).await?;
            let portal_addr = socket.local_addr()?;
            let mut packet = bytes::BytesMut::new();
            let mut startup = Startup::new();
            startup.parameters = [
                ("user".into(), "postgres".into()),
                ("database".into(), "postgres".into()),
                ("application_name".into(), format!("{}application-tail-canary", "é".repeat(128))),
            ]
            .into();
            startup.encode(&mut packet)?;
            socket.write_all(&packet).await?;
            assert_eq!(receive(&mut socket).await?, (b'R', 3_i32.to_be_bytes().to_vec()), "cleartext authentication challenge");
            packet.clear();
            Password::new(password.clone()).encode(&mut packet)?;
            socket.write_all(&packet).await?;
            let mut portal_pid = None;
            loop {
                let (tag, body) = receive(&mut socket).await?;
                if tag == b'K' {
                    portal_pid = Some(i32::from_be_bytes(body[..4].try_into()?));
                }
                if tag == b'Z' {
                    break;
                }
            }
            packet.clear();
            Parse::new(None, "SELECT amount, 'private-literal-canary' FROM unsupported_wire".into(), vec![]).encode(&mut packet)?;
            Bind::new(None, None, vec![], vec![], vec![]).encode(&mut packet)?;
            Describe::new(b'P', None).encode(&mut packet)?;
            Sync::new().encode(&mut packet)?;
            socket.write_all(&packet).await?;
            let mut tags = Vec::new();
            loop {
                let tag = receive(&mut socket).await?.0;
                tags.push(tag);
                if tag == b'Z' {
                    break;
                }
            }
            assert_eq!(tags, [b'1', b'2', b'E', b'Z'], "Parse and Bind succeed before DescribePortal rejects the wire type");
            anyhow::Ok((portal_addr, portal_pid.expect("backend key data")))
        })
        .await??;
        let output = std::fs::read_to_string(log.path())?;
        let attributed: Vec<_> = output.lines().filter(|line| line.contains("event=\"pgwire.failed_statement\"")).collect();
        assert_eq!(attributed.len(), 6, "simple execution, extended Parse and both Describe paths each need one attributed failure: {output}");
        assert_eq!(attributed.iter().filter(|line| line.contains("stage=\"parse\"")).count(), 2);
        assert_eq!(attributed.iter().filter(|line| line.contains("stage=\"describe_statement\"")).count(), 1, "Describe errors need their own stage: {output}");
        assert_eq!(
            attributed.iter().filter(|line| line.contains("stage=\"describe_portal\"")).count(),
            1,
            "portal Describe errors need their own stage: {output}"
        );
        assert!(
            attributed.iter().all(|line| line.contains("query.fingerprint") && line.contains("query.template") && !line.contains("private-literal-canary"))
        );
        let streams: Vec<_> = output.lines().filter(|line| line.contains("event=\"pgwire.stream_failed\"")).collect();
        assert_eq!(streams.len(), 2, "both wire protocols must preserve caller identity after the handler returns: {output}");
        for line in attributed.iter().chain(&streams) {
            let portal = line.contains("stage=\"describe_portal\"");
            let (name, address) = if portal { ("é".repeat(128), portal_addr) } else { ("caller-primaryprobe".into(), client_addr) };
            assert!(line.contains(&format!("client.application_name={name}")), "bounded caller name: {line}");
            assert!(line.contains(&format!("client.address={address}")), "actual socket identity: {line}");
            assert!(line.contains("client.pid="), "backend connection identity: {line}");
            if portal {
                assert!(line.contains(&format!("client.pid={portal_pid}")), "identity must match BackendKeyData: {line}");
            }
        }
        assert!(!output.contains(&password));
        assert!(!output.contains("application-tail-canary"));
        drop(client);
        shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(10), async {
            while let Some(result) = tasks.join_next().await {
                result??;
            }
            anyhow::Ok(())
        })
        .await??;
        Ok(())
    }

    #[test_case("SELECT 'service--private' AS value FROM logs WHERE id = 'private'")]
    #[test_case("SELECT E'prefix\\'private' AS value FROM logs WHERE id = 'private'")]
    #[test_case("SELECT $tag$nested $$private$$$tag$ AS value FROM logs WHERE id = 'private'")]
    #[test_case("SELECT /* nested /* comment */ private */ 'secret' AS value FROM logs WHERE id = 'private'")]
    #[test_case("SELECT 'prefix -- private' AS value FROM logs WHERE id = 'private'")]
    #[test_case("SELECT E'prefix\\'private\\'more' AS value FROM logs WHERE id = 'private'")]
    #[test_case("SELECT '-- FROM private' AS value FROM logs WHERE id = 'private'")]
    fn literals_cannot_supply_table_names(sql: &str) {
        let normalized = normalized_query(sql);
        assert_eq!(normalized, "select ? as value from logs where id = ?");
        assert_eq!(query_dimensions(sql, &normalized).0, "logs");
    }

    /// Latency must cover the rows' streaming, not just `do_query` returning: users
    /// waited 15 s on streamed results while `pgwire|lat_p99` read milliseconds.
    #[tokio::test(flavor = "current_thread")]
    async fn statement_latency_includes_streamed_execution() -> anyhow::Result<()> {
        const ROW_DELAY: Duration = Duration::from_millis(400);
        let log = tempfile::NamedTempFile::new()?;
        let subscriber = tracing_subscriber::fmt().without_time().with_ansi(false).with_writer(std::sync::Mutex::new(log.reopen()?)).finish();
        let _subscriber = tracing::subscriber::set_default(subscriber);
        let rows = futures::stream::iter(0..3)
            .then(|_| async {
                tokio::time::sleep(ROW_DELAY).await;
                Ok(DataRow::new(bytes::BytesMut::new(), 0))
            })
            .boxed();
        let responses = super::run_statement(
            None,
            crate::server::pg_compat::DEFAULT_MAX_STATEMENT_SECS,
            None,
            "SELECT id FROM otel_logs_and_spans",
            ("simple", None),
            async { Ok(vec![Response::Query(QueryResponse::new(Arc::new(vec![]), rows))]) },
            |responses: Vec<Response>, deadline, context| {
                responses.into_iter().map(|r| with_response_deadline(r, deadline, context.clone())).collect::<Vec<_>>()
            },
        )
        .await?;
        for response in responses {
            let Response::Query(mut response) = response else { panic!("expected query response") };
            while response.data_rows.next().await.is_some() {}
        }
        let output = std::fs::read_to_string(log.path())?;
        let slow = output.lines().find(|line| line.contains("pgwire.slow_statement")).unwrap_or_else(|| panic!("streamed 1.2 s but not slow: {output}"));
        let field =
            |name: &str| -> u64 { slow.split(&format!("{name}=")).nth(1).and_then(|v| v.split_whitespace().next()).and_then(|v| v.parse().ok()).expect(name) };
        assert!(field("duration_us") >= 3 * ROW_DELAY.as_micros() as u64, "latency must include the streamed rows: {slow}");
        assert!(slow.contains("rows=3"), "{slow}");
        // The phases name where a slow statement spent its time: planning returned at once, the first row waited one delay.
        assert!(field("planned_us") < ROW_DELAY.as_micros() as u64, "{slow}");
        assert!((ROW_DELAY.as_micros() as u64..2 * ROW_DELAY.as_micros() as u64).contains(&field("first_row_us")), "{slow}");
        Ok(())
    }

    /// The statement timeout applies to reads only.
    #[test_case("SELECT count(*) FROM otel_logs_and_spans" => true ; "read")]
    #[test_case("SHOW server_version" => true ; "show")]
    #[test_case("INSERT INTO otel_logs_and_spans VALUES (1)" => false ; "insert")]
    #[test_case("UPDATE otel_logs_and_spans SET name = 'x' WHERE id = '1'" => false ; "update")]
    #[test_case("DELETE FROM otel_logs_and_spans WHERE id = '1'" => false ; "delete")]
    #[test_case("INSERT INTO otel_logs_and_spans SELECT * FROM staging" => false ; "INSERT ... SELECT is a write, not the SELECT its first keyword table-order match found")]
    #[test_case("WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x" => false ; "a data-modifying CTE is a write")]
    #[test_case("EXPLAIN SELECT 1" => true ; "a prefixed read still reaches the embedded-keyword fallback")]
    #[test_case("WITH x AS (SELECT 'example--one' AS s) INSERT INTO t SELECT * FROM x" => false ; "comment marker in a literal")]
    #[test_case("WITH x AS (SELECT 1)INSERT INTO t SELECT * FROM x" => false ; "no space before an insert")]
    #[test_case("WITH x AS (DELETE FROM t RETURNING a)SELECT * FROM x" => false ; "write inside a CTE")]
    #[test_case("SELECT 1; UPDATE t SET n = 2" => false ; "write after a read")]
    #[test_case("SELECT 1; SELECT 1 AS \" delete \"" => true ; "two reads with a misleading name")]
    fn the_statement_timeout_never_applies_to_a_write(query: &str) -> bool {
        super::classify_query(query).0.timed()
    }

    /// Pins a LIMITATION: the deadline is cooperative (`timeout_at` only fires on a `Pending` poll), which is why long-running operators
    /// (`DedupExec`, `GatedScanExec`) wrap their output in `coop::make_cooperative`. Rewrite this only if the deadline is made preemptive.
    #[tokio::test(start_paused = true)]
    async fn the_statement_deadline_cannot_interrupt_a_future_that_never_yields() {
        use super::run_with_statement_timeout;
        // Awaits a timer ⇒ returns Pending, so the deadline is observed; the paused clock auto-advances when idle, so there is no real 10s wait.
        let yielding = async {
            tokio::time::sleep(std::time::Duration::from_secs(10)).await;
            Ok(())
        };
        let timed_out = run_with_statement_timeout(Some(std::time::Duration::from_secs(1)), yielding).await;
        assert!(timed_out.is_err(), "a future that yields must be interruptible by the deadline");

        // Never yields ⇒ runs to completion regardless of the deadline.
        let non_yielding = async { Ok(41 + 1) };
        let (value, _) = run_with_statement_timeout(Some(std::time::Duration::from_nanos(1)), non_yielding)
            .await
            .expect("a non-yielding future outruns the deadline instead of being cancelled");
        assert_eq!(value, 42, "it completed, which is precisely the failure mode");
    }

    #[test_case(" flag show; " => Ok(Some(crate::server::FlagCmd::Show)); "show")]
    #[test_case("FLAG SET timefusion_read_dedup_skip_per_file ON" => Err(()); "only registered flags are overridable")]
    #[test_case("FLAG SET timefusion_maintenance_cpu_tokens 96" => Ok(Some(crate::server::FlagCmd::Set(crate::config::RuntimeFlag::TimefusionMaintenanceCpuTokens, Some(96)))); "numeric")]
    #[test_case("FLAG SET timefusion_maintenance_cpu_tokens 8" => Ok(Some(crate::server::FlagCmd::Set(crate::config::RuntimeFlag::TimefusionMaintenanceCpuTokens, Some(8)))); "numeric lower bound")]
    #[test_case("FLAG SET timefusion_maintenance_cpu_tokens 256" => Ok(Some(crate::server::FlagCmd::Set(crate::config::RuntimeFlag::TimefusionMaintenanceCpuTokens, Some(256)))); "numeric upper bound")]
    #[test_case("FLAG SET timefusion_maintenance_cpu_tokens 7" => Err(()); "below range")]
    #[test_case("FLAG SET timefusion_maintenance_cpu_tokens 257" => Err(()); "above range")]
    #[test_case("FLAG SET timefusion_maintenance_cpu_tokens -1" => Err(()); "negative")]
    #[test_case("FLAG SET timefusion_maintenance_cpu_tokens ON" => Err(()); "numeric flag is not boolean")]
    #[test_case("FLAG SET timefusion_parquet_read_ahead ON" => Ok(Some(crate::server::FlagCmd::Set(crate::config::RuntimeFlag::TimefusionParquetReadAhead, Some(1)))); "boolean flag")]
    #[test_case("FLAG SET timefusion_parquet_read_ahead 2" => Err(()); "boolean out of range")]
    #[test_case("FLAG SET timefusion_tantivy_prefilter_max_hits 10000" => Ok(Some(crate::server::FlagCmd::Set(crate::config::RuntimeFlag::TimefusionTantivyPrefilterMaxHits, Some(10_000)))); "prefilter cap")]
    #[test_case("FLAG SET timefusion_tantivy_prefilter_max_hits 99" => Err(()); "prefilter cap below range")]
    #[test_case("flag reset TIMEFUSION_MAINTENANCE_CPU_TOKENS" => Ok(Some(crate::server::FlagCmd::Set(crate::config::RuntimeFlag::TimefusionMaintenanceCpuTokens, None))); "reset, any case")]
    #[test_case("FLAG SHOW extra" => Err(()); "reject trailing input")]
    #[test_case("FLAG SET timefusion_maintenance_cpu_tokens" => Err(()); "set needs a value")]
    #[test_case("SELECT 1" => Ok(None); "ordinary SQL falls through")]
    #[test_case("flags_x" => Ok(None); "keyword boundary")]
    fn flag_commands_parse(query: &str) -> Result<Option<super::FlagCmd>, ()> {
        super::parse_flag(query).map_err(|_| ())
    }

    #[test_case("ROLLUP POLICIES s" => Ok(Some(crate::server::RollupPolicyCmd::Policies { source: "s".into() })); "inspect policies")]
    #[test_case(" rollup pause s t; " => Ok(Some(crate::server::RollupPolicyCmd::SetPolicy { source: "s".into(), table: "t".into(), policy: crate::maintenance_coordinator::RollupBuildPolicy::Paused })); "pause one tier")]
    #[test_case("ROLLUP RESUME s t FROM '1970-01-01T01:00:00+01:00'" => Ok(Some(crate::server::RollupPolicyCmd::SetPolicy { source: "s".into(), table: "t".into(), policy: crate::maintenance_coordinator::RollupBuildPolicy::ResumeFrom { start_micros: 0 } })); "resume preserves timezone")]
    #[test_case("ROLLUP RESUME s t" => Err(()); "resume must name a boundary")]
    #[test_case("ROLLUP RESUME s t FROM '1970-01-01T00:00:00.0000001Z'" => Err(()); "never truncate submicrosecond input")]
    #[test_case("ROLLUP RESUME s t FROM 1970-01-01T00:00:00Z" => Err(()); "timestamp is a quoted literal")]
    #[test_case("ROLLUP PAUSE s t extra" => Err(()); "reject trailing input")]
    #[test_case("ROLLUP UNKNOWN s" => Err(()); "reject unknown action")]
    #[test_case("SELECT 1" => Ok(None); "ordinary SQL falls through")]
    #[test_case("ROLLUP_STATS s" => Ok(None); "keyword boundary")]
    fn rollup_policy_commands_require_explicit_scope(query: &str) -> Result<Option<super::RollupPolicyCmd>, ()> {
        super::parse_rollup_policy(query).map_err(|_| ())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn rollup_policy_commands_survive_real_pgwire_restarts() -> anyhow::Result<()> {
        use crate::{database::Database, maintenance_coordinator::TaskJournal, support::test_helpers::TestConfigBuilder};
        use anyhow::Context;
        use tokio_postgres::{NoTls, SimpleQueryMessage};
        const SOURCE: &str = "otel_logs_and_spans";
        const TIER: &str = "otel_logs_and_spans_rollup_routes_30m";

        fn policy(messages: &[SimpleQueryMessage]) -> anyhow::Result<serde_json::Value> {
            let value = messages
                .iter()
                .find_map(|message| match message {
                    SimpleQueryMessage::Row(row) if row.get("table") == Some(TIER) => row.get("policy"),
                    _ => None,
                })
                .context("tier policy row missing")?;
            Ok(serde_json::from_str(value)?)
        }

        let dir = tempfile::tempdir()?;
        let mut cfg = (*TestConfigBuilder::new("pgwire-rollup-policy").build()).clone();
        cfg.core.timefusion_data_dir = dir.path().to_owned();
        let cfg = Arc::new(cfg);
        let inspect = format!("ROLLUP POLICIES {SOURCE}");
        let pause = format!("ROLLUP PAUSE {SOURCE} {TIER}");
        let resume = format!("ROLLUP RESUME {SOURCE} {TIER} FROM '1970-01-01T00:00:00Z'");
        let no_override = serde_json::json!({"state": "no_override"});
        let paused = serde_json::json!({"state": "durable", "policy": "paused"});
        let resumed = serde_json::json!({"state": "durable", "policy": {"resume_from": {"start_micros": 0}}});
        for (before, command, after) in [(&no_override, Some(&pause), &paused), (&paused, Some(&resume), &resumed), (&resumed, None, &resumed)] {
            let db = Arc::new(Database::with_config(Arc::clone(&cfg)).await?);
            db.cancel_maintenance();
            let mut ctx = Arc::clone(&db).create_session_context_for(true);
            db.setup_session_context(&mut ctx)?;
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            let port = listener.local_addr()?.port();
            let shutdown = tokio_util::sync::CancellationToken::new();
            let stop = shutdown.clone().cancelled_owned();
            let server_db = Arc::clone(&db);
            let mut tasks = tokio::task::JoinSet::new();
            tasks.spawn(async move {
                super::serve_with_listener(
                    listener,
                    Arc::new(ctx),
                    &datafusion_postgres::ServerOptions::new(),
                    super::AuthConfig { username: "postgres".into(), password: Some("test".into()) },
                    None,
                    Some(server_db),
                    stop,
                )
                .await
                .map_err(|error| anyhow::anyhow!("{error}"))
            });
            let (client, connection) = tokio_postgres::connect(&format!("host=127.0.0.1 port={port} user=postgres password=test"), NoTls).await?;
            tasks.spawn(async move { connection.await.map_err(anyhow::Error::from) });
            assert_eq!(&policy(&client.simple_query(&inspect).await?)?, before, "restart restores the acknowledged policy");
            for invalid in [
                format!("ROLLUP PAUSE {SOURCE} missing"),
                format!("ROLLUP RESUME {SOURCE} {TIER} FROM '1970-01-01T00:00:01Z'"),
                format!("ROLLUP RESUME {SOURCE} {TIER}"),
            ] {
                assert!(client.simple_query(&invalid).await.is_err(), "invalid policy command must fail: {invalid}");
            }
            assert_eq!(&policy(&client.simple_query(&inspect).await?)?, before, "rejected commands must not mutate policy");
            if let Some(command) = command {
                assert_eq!(&policy(&client.simple_query(command).await?)?, after);
            }
            let recovered = TaskJournal::load(&cfg.core.timefusion_data_dir)?;
            assert_eq!(&serde_json::to_value(recovered.rollup_policy_status(TIER))?, after, "command acknowledgement precedes shutdown and proves durability");
            assert_eq!(client.query_one("SELECT 42::BIGINT", &[]).await?.get::<_, i64>(0), 42);
            drop(client);
            shutdown.cancel();
            tokio::time::timeout(Duration::from_secs(10), async {
                while let Some(result) = tasks.join_next().await {
                    result??;
                }
                anyhow::Ok(())
            })
            .await??;
            db.shutdown_by(tokio::time::Instant::now() + Duration::from_secs(10)).await?;
        }
        Ok(())
    }

    // Case/spacing/quote/semicolon tolerance; bare OPTIMIZE (no date) is rejected — it would compact all history in-process.
    #[test_case("OPTIMIZE otel_logs_and_spans WHERE date = '2026-06-19'" => Ok(Some("otel_logs_and_spans|2026-06-19|None".to_string())) ; "table and date")]
    #[test_case("optimize t where DATE='2026-01-02';" => Ok(Some("t|2026-01-02|None".to_string())) ; "lowercase, unspaced, trailing semicolon")]
    #[test_case("  OPTIMIZE  t  WHERE  date  =  \"2026-01-02\"  " => Ok(Some("t|2026-01-02|None".to_string())) ; "loose spacing and double quotes")]
    // Tenant-scoped compaction: one (project, date) partition is the safe unit.
    #[test_case("OPTIMIZE t WHERE project_id = 'p-1' AND date = '2026-01-02'" => Ok(Some("t|2026-01-02|Some(\"p-1\")".to_string())) ; "project_id then date")]
    #[test_case("optimize t where date='2026-01-02' and PROJECT_ID=\"p-1\"" => Ok(Some("t|2026-01-02|Some(\"p-1\")".to_string())) ; "date then project_id, mixed case")]
    #[test_case("OPTIMIZE t WHERE date = '2026-01-02'" => Ok(Some("t|2026-01-02|None".to_string())) ; "date alone leaves project_id unset")]
    #[test_case("OPTIMIZE otel_logs_and_spans" => Err(()) ; "bare OPTIMIZE on a table is unbounded")]
    #[test_case("OPTIMIZE" => Err(()) ; "bare OPTIMIZE")]
    #[test_case("OPTIMIZE t WHERE project_id = 'x'" => Err(()) ; "project_id alone is not a date bound")]
    #[test_case("OPTIMIZE t WHERE date = 'not-a-date'" => Err(()) ; "bad date")]
    #[test_case("OPTIMIZE t WHERE date = '2026-01-02' AND name = 'x'" => Err(()) ; "unknown column")]
    #[test_case("SELECT 1" => Ok(None) ; "select falls through")]
    #[test_case("INSERT INTO t VALUES (1)" => Ok(None) ; "insert falls through")]
    // Don't false-match an identifier that merely starts with "optimize".
    #[test_case("SELECT optimizer FROM t" => Ok(None) ; "optimizer column is not a match")]
    #[test_case("optimizer_stats" => Ok(None) ; "optimizer_stats is not a match")]
    fn optimize_parses_bounded_tenant_scoped_compaction_only(query: &str) -> Parsed {
        parse_optimize(query).map_err(|_| ()).map(|cmd| cmd.map(|c| format!("{}|{}|{:?}", c.table, c.date, c.project_id)))
    }

    // RETAIN clause plus case/plural/semicolon tolerance; unlike OPTIMIZE, a bare VACUUM (no table) is rejected — name the table.
    #[test_case("VACUUM otel_logs_and_spans" => Ok(Some("otel_logs_and_spans|None".to_string())) ; "table, default retention")]
    #[test_case("vacuum t RETAIN 48 HOURS;" => Ok(Some("t|Some(48)".to_string())) ; "plural HOURS with trailing semicolon")]
    #[test_case("  VACUUM  t  retain  1  hour  " => Ok(Some("t|Some(1)".to_string())) ; "singular hour, loose spacing")]
    #[test_case("VACUUM" => Err(()) ; "bare VACUUM names no table")]
    #[test_case("VACUUM t WHERE date = '2026-01-01'" => Err(()) ; "unknown trailing clause")]
    #[test_case("VACUUM t RETAIN abc HOURS" => Err(()) ; "non-numeric retention")]
    #[test_case("SELECT 1" => Ok(None) ; "select falls through")]
    // Don't false-match an identifier that merely starts with "vacuum".
    #[test_case("SELECT vacuumed FROM t" => Ok(None) ; "vacuumed column is not a match")]
    #[test_case("vacuum_log" => Ok(None) ; "vacuum_log is not a match")]
    fn vacuum_parses_table_and_optional_retention(query: &str) -> Parsed {
        parse_vacuum(query).map_err(|_| ()).map(|cmd| cmd.map(|c| format!("{}|{:?}", c.table, c.retention_hours)))
    }

    #[test_case("EXPIRE PROJECT 'p1' TABLE otel_metrics OLDER THAN 31 DAYS;" => Ok(Some("p1|otel_metrics|31|false".to_string())) ; "expire")]
    #[test_case("expire project 'p1' table t older than 31 days dry run" => Ok(Some("p1|t|31|true".to_string())) ; "dry run")]
    #[test_case("EXPIRE PROJECT 'p1' OLDER THAN 31 DAYS" => Err(()) ; "a missing table must not expire them all")]
    #[test_case("EXPIRE PROJECT 'p1' TABLE t" => Err(()) ; "no age")]
    #[test_case("EXPIRE TABLE t OLDER THAN 31 DAYS" => Err(()) ; "no project")]
    #[test_case("EXPIRE PROJECT 'p1' TABLE t OLDER THAN 31 DAYS DRY" => Err(()) ; "a mistyped dry run must not delete")]
    #[test_case("SELECT expired FROM t" => Ok(None) ; "expired column is not a match")]
    fn expire_parses_only_a_complete_statement(query: &str) -> Parsed {
        super::parse_expire(query).map_err(|_| ()).map(|cmd| cmd.map(|c| format!("{}|{}|{}|{}", c.project_id, c.table, c.days, c.dry_run)))
    }

    // Both verbs are argument-free on purpose (FLUSH drains the MemBuffer, HANDOFF leases the pre-deploy write fence); arguments or a mere prefix fall through.
    #[test_case(parse_flush, "FLUSH" => true ; "bare FLUSH")]
    #[test_case(parse_flush, "  flush ; " => true ; "flush, padded and semicoloned")]
    #[test_case(parse_flush, "FLUSH t" => false ; "FLUSH takes no argument")]
    #[test_case(parse_flush, "SELECT flushed FROM t" => false ; "flushed column is not a match")]
    #[test_case(parse_flush, "flush_log" => false ; "flush_log is not a match")]
    #[test_case(parse_handoff, "HANDOFF" => true ; "bare HANDOFF")]
    #[test_case(parse_handoff, "  handoff ; " => true ; "handoff, padded and semicoloned")]
    #[test_case(parse_handoff, "HANDOFF now" => false ; "HANDOFF takes no argument")]
    #[test_case(parse_handoff, "SELECT handoff FROM t" => false ; "handoff column is not a match")]
    fn admin_verb_parses_bare_only(parse: fn(&str) -> bool, query: &str) -> bool {
        parse(query)
    }

    #[test_case("DELTA HISTORY otel_logs_and_spans LIMIT 250;" => Ok(Some("otel_logs_and_spans|250".to_string())) ; "explicit limit")]
    #[test_case("delta history t" => Ok(Some("t|100".to_string())) ; "default limit")]
    #[test_case("DELTA HISTORY t LIMIT 0" => Err(()) ; "limit below the bound")]
    #[test_case("DELTA HISTORY t LIMIT 10001" => Err(()) ; "limit above the bound")]
    #[test_case("DELTA RESTORE t" => Err(()) ; "DELTA is read-only: RESTORE is rejected, not run")]
    #[test_case("SELECT delta FROM t" => Ok(None) ; "delta column is not a match")]
    fn delta_history_parses_bounded_read_only_command(query: &str) -> Parsed {
        parse_delta_history(query).map_err(|_| ()).map(|cmd| cmd.map(|c| format!("{}|{}", c.table, c.limit)))
    }

    // `DELTA ACTIONS` and `DELTA RECOVERY AUDIT` share `<table> VERSION <n>`, so they share one table; `parse` selects the command under test.
    #[test_case(parse_delta_actions, "DELTA ACTIONS otel_logs_and_spans VERSION 462919;" => Ok(Some("otel_logs_and_spans|462919".to_string())) ; "actions at one exact version")]
    #[test_case(parse_delta_actions, "DELTA ACTIONS t" => Err(()) ; "actions without a version")]
    #[test_case(parse_delta_actions, "DELTA ACTIONS t VERSION nope" => Err(()) ; "actions with a non-numeric version")]
    #[test_case(parse_delta_actions, "SELECT 1" => Ok(None) ; "actions falls through on select")]
    #[test_case(parse_delta_recovery_audit, "DELTA RECOVERY AUDIT otel_logs_and_spans VERSION 462921;" => Ok(Some("otel_logs_and_spans|462921".to_string())) ; "audit at one exact version")]
    #[test_case(parse_delta_recovery_audit, "DELTA RECOVERY otel_logs_and_spans VERSION 462921" => Err(()) ; "DELTA RECOVERY must say AUDIT explicitly")]
    #[test_case(parse_delta_recovery_audit, "DELTA RECOVERY AUDIT t VERSION nope" => Err(()) ; "audit with a non-numeric version")]
    #[test_case(parse_delta_recovery_audit, "SELECT 1" => Ok(None) ; "audit falls through on select")]
    fn delta_version_commands_require_one_exact_version(parse: fn(&str) -> Result<Option<super::DeltaVersionCmd>, String>, query: &str) -> Parsed {
        parse(query).map_err(|_| ()).map(|cmd| cmd.map(|c| format!("{}|{}", c.table, c.version)))
    }

    /// An extended statement's slow/failed events name the project bound to `project_id = $N`;
    /// they logged an empty project, which hid which tenant a 3.7 s planning lookup came from.
    #[test_case::test_case("SELECT 1 FROM t WHERE x = $1 AND project_id = $2", &[Some("x"), Some("p1")] => Some("p1".to_string()); "second placeholder")]
    #[test_case::test_case("SELECT 1 FROM t WHERE project_id = $1::text", &[Some("p2")] => Some("p2".to_string()); "cast placeholder")]
    #[test_case::test_case("SELECT 1 FROM t WHERE project_id = 'lit'", &[Some("p3")] => None; "literal is left to query_dimensions")]
    #[test_case::test_case("SELECT 1 FROM t WHERE project_id = $3", &[Some("p4")] => None; "missing parameter")]
    #[test_case::test_case("SELECT 1 FROM t WHERE project_id = $1", &[None] => None; "null parameter")]
    fn bound_project_id_resolves_placeholders(query: &str, params: &[Option<&str>]) -> Option<String> {
        let params = params.iter().map(|p| p.map(|v| bytes::Bytes::copy_from_slice(v.as_bytes()))).collect::<Vec<_>>();
        super::bound_project_id(query, &params)
    }

    #[test]
    fn oversized_bound_project_is_dropped() {
        assert_eq!(super::bound_project_id("SELECT 1 FROM t WHERE project_id = $1", &[Some(bytes::Bytes::from("p".repeat(129)))]), None);
    }

    #[test]
    fn slow_query_dimensions_are_bounded_and_sql_free() {
        let sql = "SELECT * FROM logs JOIN traces ON true WHERE project_id = 'project-123' AND body = 'secret'";
        let (tables, project_id) = query_dimensions(sql, &normalized_query(sql));
        assert_eq!(tables, "logs,traces");
        assert_eq!(project_id, "project-123");
        assert!(!tables.contains("secret"));
    }

    #[test]
    fn query_template_redacts_literals_and_has_a_stable_fingerprint() {
        let first = "SELECT * FROM logs WHERE project_id = 'project-123' AND body = 'secret' AND n = 42 -- do not log";
        let second = "select * from logs where project_id = 'project-456' and body = 'other' and n = 7";
        let describe = |sql| StatementLatency::new(sql, "simple", None, std::time::Instant::now(), None);
        let (first, second) = (describe(first), describe(second));
        let first_template = first.template.as_str();
        assert_eq!(first_template, "select * from logs where project_id = ? and body = ? and n = ?");
        assert_eq!(first_template, second.template);
        assert_eq!(first.fingerprint, second.fingerprint);
        assert!(!first_template.contains("secret"));
        assert!(!first_template.contains("project-123"));
    }

    // Non-ABORT queries take the Cow::Borrowed fast path (content identical); identifiers merely starting with ABORT must not match.
    #[test_case("ABORT" => "ROLLBACK" ; "bare ABORT")]
    #[test_case("ABORT;" => "ROLLBACK;" ; "ABORT with semicolon")]
    #[test_case("  abort  " => "ROLLBACK  " ; "lowercase, padded")]
    #[test_case("Abort Work" => "ROLLBACK Work" ; "ABORT WORK")]
    #[test_case("ABORT TRANSACTION;" => "ROLLBACK TRANSACTION;" ; "ABORT TRANSACTION")]
    #[test_case("SELECT 1" => "SELECT 1" ; "select unchanged")]
    #[test_case("BEGIN" => "BEGIN" ; "begin unchanged")]
    #[test_case("ROLLBACK" => "ROLLBACK" ; "rollback unchanged")]
    #[test_case("SELECT aborted FROM t" => "SELECT aborted FROM t" ; "aborted column is not a match")]
    #[test_case("ABORTED" => "ABORTED" ; "ABORTED is not a match")]
    fn abort_rewrites_to_rollback_and_nothing_else_changes(query: &str) -> String {
        rewrite_pg_synonyms(query).into_owned()
    }
}

// ===== pgwire_early_bind =====
// Early-bind responder that occupies the pgwire port during the slow startup
// window, answering every connection with SQLSTATE 57P03 "the database system
// is starting up" — which clients treat as transient, unlike the ECONNREFUSED
// they would otherwise see. The same `TcpListener` is then handed to
// `serve_with_listener`, so there is no rebind gap.

use std::{io, time::Duration};

use datafusion_postgres::pgwire::messages::startup::{GssEncRequest, SslRequest};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use tracing::debug;

const SSL_REQUEST_CODE: u32 = SslRequest::BODY_MAGIC_NUMBER as u32;
const GSS_REQUEST_CODE: u32 = GssEncRequest::BODY_MAGIC_NUMBER as u32;
/// Cap on the StartupMessage we'll drain: well above any legitimate payload
/// (real clients send under 1 KiB), and bounds a hostile client's work.
const MAX_STARTUP_BYTES: u64 = 64 * 1024;
const STARTUP_READ_TIMEOUT: Duration = Duration::from_secs(10);
/// Budget for the over-cap fast path: response write only, no startup drain.
const CAP_RESPONSE_TIMEOUT: Duration = Duration::from_secs(1);
/// Hard cap on concurrent early-bind handlers: a reconnect storm would
/// otherwise spawn unbounded tasks, each holding an FD for STARTUP_READ_TIMEOUT.
const MAX_CONCURRENT_EARLY_HANDLERS: usize = 512;

/// Run the 57P03 acceptor on `listener` until `shutdown` is cancelled.
pub async fn run_until_ready(listener: &TcpListener, shutdown: CancellationToken) {
    accept_loop(listener, shutdown, MAX_CONCURRENT_EARLY_HANDLERS).await;
}

async fn accept_loop(listener: &TcpListener, shutdown: CancellationToken, max_handlers: usize) {
    let response: Arc<[u8]> = build_starting_up_response().into();
    let permits = Arc::new(tokio::sync::Semaphore::new(max_handlers));
    loop {
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => return,
            res = listener.accept() => match res {
                Ok((sock, addr)) => {
                    // Over the cap we still send the canned 57P03 frame — dropping the
                    // socket unanswered would RST, the failure mode this responder exists
                    // to avoid — but skip the startup drain to keep the task ~ms-bounded.
                    let permit = Arc::clone(&permits).try_acquire_owned().ok();
                    let (limit, drain) = match &permit {
                        Some(_) => (STARTUP_READ_TIMEOUT, true),
                        None => {
                            warn!("early-bind: at {max_handlers}-handler cap, fast-responding to {addr}");
                            (CAP_RESPONSE_TIMEOUT, false)
                        }
                    };
                    let resp = Arc::clone(&response);
                    tokio::spawn(async move {
                        let _permit = permit;
                        match tokio::time::timeout(limit, handle_one(sock, &resp, drain)).await {
                            Err(_) => debug!("early-bind: timeout waiting for startup from {addr}"),
                            Ok(Err(e)) => debug!("early-bind: short-circuit conn from {addr}: {e}"),
                            Ok(Ok(())) => {}
                        }
                    });
                }
                Err(e) => warn!("early-bind: accept failed: {e}"),
            },
        }
    }
}

async fn handle_one(mut sock: TcpStream, response: &[u8], drain_startup: bool) -> io::Result<()> {
    // SSL/GSS negotiation precedes the real StartupMessage; both are 8 bytes
    // (length + magic). Drain whichever shape arrives, then send 57P03.
    // pg length fields include the 4-byte length itself. In the non-SSL branch
    // we've also consumed the 4-byte code → drain `len - 8`; in the SSL/GSS
    // branch we've consumed only the length of the *real* startup → drain
    // `real_len - 4`.
    if drain_startup {
        let len = sock.read_u32().await? as u64;
        let n = match sock.read_u32().await? {
            SSL_REQUEST_CODE | GSS_REQUEST_CODE => {
                sock.write_all(b"N").await?;
                (sock.read_u32().await? as u64).checked_sub(4)
            }
            _ => len.checked_sub(8),
        }
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "startup length below 8-byte header"))?;
        if n > MAX_STARTUP_BYTES {
            return Err(io::Error::new(io::ErrorKind::InvalidData, format!("startup body {n} exceeds {MAX_STARTUP_BYTES}-byte cap")));
        }
        tokio::io::copy(&mut (&mut sock).take(n), &mut tokio::io::sink()).await?;
    }

    sock.write_all(response).await?;
    let _ = sock.shutdown().await;
    Ok(())
}

/// Wire format: `Byte1('E') Int32(length) [Byte1(tag) String(value)]* Byte1(0)`
fn build_starting_up_response() -> Vec<u8> {
    let body: Vec<u8> = [(b'S', "FATAL"), (b'V', "FATAL"), (b'C', "57P03"), (b'M', "the database system is starting up")]
        .into_iter()
        .flat_map(|(tag, value)| [tag].into_iter().chain(value.bytes()).chain([0]))
        .chain([0])
        .collect();
    (*b"E").into_iter().chain(((body.len() + 4) as u32).to_be_bytes()).chain(body).collect()
}

#[cfg(test)]
mod pgwire_early_bind_tests {
    use super::*;
    use test_case::test_case;

    const PROTO_3_0: u32 = 0x0003_0000;

    #[test]
    fn response_frame_has_expected_shape() {
        let msg = build_starting_up_response();
        assert_eq!(msg[0], b'E');
        let len = u32::from_be_bytes([msg[1], msg[2], msg[3], msg[4]]) as usize;
        assert_eq!(len, msg.len() - 1);
        let body = &msg[5..];
        assert!(body.windows(5).any(|w| w == b"57P03"));
        assert_eq!(body.last(), Some(&0u8));
    }

    async fn spawn_acceptor(max_handlers: usize) -> (u16, CancellationToken, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let shutdown = CancellationToken::new();
        let token = shutdown.clone();
        let task = tokio::spawn(async move { accept_loop(&listener, token, max_handlers).await });
        (port, shutdown, task)
    }

    /// The server always closes after answering, so draining to EOF yields the
    /// whole reply; empty means the connection was dropped unanswered.
    async fn read_reply(client: &mut TcpStream) -> Vec<u8> {
        let mut buf = Vec::new();
        client.read_to_end(&mut buf).await.unwrap();
        buf
    }

    /// One startup shape per case: an optional SSL/GSS negotiation round, the
    /// declared StartupMessage length, and the params body. `true` means the
    /// canned 57P03 frame arrived (and the server then closed); `false` means
    /// the connection was dropped unanswered.
    #[test_case(None, 8, b"" => true ; "plain startup then close")]
    #[test_case(Some(SSL_REQUEST_CODE), 8, b"" => true ; "ssl request then startup")]
    #[test_case(Some(GSS_REQUEST_CODE), 8, b"" => true ; "gss request then startup")]
    // Exercises drain_body with n > 0 (the cases above send len=8, n=0).
    #[test_case(None, 8 + 23, b"user\0foo\0database\0bar\0\0" => true ; "drains startup params then responds")]
    // Oversized declared length must trip the MAX_STARTUP_BYTES guard;
    // the server drops the connection without sending a response.
    #[test_case(None, MAX_STARTUP_BYTES as u32 + 1024, b"" => false ; "rejects oversized startup")]
    #[tokio::test]
    async fn responds_to_every_startup_shape(negotiation: Option<u32>, declared_len: u32, params: &[u8]) -> bool {
        let (port, shutdown, task) = spawn_acceptor(MAX_CONCURRENT_EARLY_HANDLERS).await;
        let mut client = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        if let Some(magic) = negotiation {
            client.write_all(&8u32.to_be_bytes()).await.unwrap();
            client.write_all(&magic.to_be_bytes()).await.unwrap();
            let mut n_reply = [0u8; 1];
            client.read_exact(&mut n_reply).await.unwrap();
            assert_eq!(n_reply[0], b'N', "negotiation must be declined with 'N'");
        }
        client.write_all(&declared_len.to_be_bytes()).await.unwrap();
        client.write_all(&PROTO_3_0.to_be_bytes()).await.unwrap();
        client.write_all(params).await.unwrap();
        let reply = read_reply(&mut client).await;
        let answered = !reply.is_empty();
        if answered {
            assert_eq!(reply, build_starting_up_response(), "must be the canned 57P03 frame, then close");
        }
        shutdown.cancel();
        let _ = task.await;
        answered
    }

    /// A client that connects but never sends a startup message must be
    /// closed after STARTUP_READ_TIMEOUT instead of holding the slot forever.
    #[tokio::test(start_paused = true)]
    async fn silent_client_closed_after_timeout() {
        let (port, shutdown, task) = spawn_acceptor(MAX_CONCURRENT_EARLY_HANDLERS).await;
        let mut client = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        // No bytes sent; advance virtual time past the timeout.
        tokio::time::advance(STARTUP_READ_TIMEOUT + Duration::from_secs(1)).await;
        assert!(read_reply(&mut client).await.is_empty(), "server must close after timeout");
        shutdown.cancel();
        let _ = task.await;
    }

    /// At the handler cap, excess connections still receive 57P03 rather than
    /// an RST (which clients report as ECONNREFUSED).
    #[tokio::test]
    async fn cap_serves_57p03_without_waiting_for_startup() {
        let (port, shutdown, task) = spawn_acceptor(1).await;

        // First connection holds the only permit — never sends startup, so it
        // sits inside handle_one's read awaiting bytes.
        let _holder = TcpStream::connect(("127.0.0.1", port)).await.unwrap();

        // Poll rather than sleep a fixed amount: open probes until one comes
        // back with the canned frame, confirming the cap fast-path is firing.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            let mut probe = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
            if let Ok(reply) = tokio::time::timeout(Duration::from_millis(200), read_reply(&mut probe)).await {
                assert_eq!(reply, build_starting_up_response(), "cap fast-path must serve the canned 57P03 frame");
                break;
            }
            assert!(std::time::Instant::now() < deadline, "cap fast-path never observed");
            tokio::task::yield_now().await;
        }

        shutdown.cancel();
        let _ = task.await;
    }
}

#[cfg(test)]
mod streaming_tests {
    use datafusion_postgres::pgwire::{
        api::{query::send_partial_query_response, results::QueryResponse},
        error::PgWireError,
        messages::{PgWireBackendMessage, data::DataRow},
    };
    use futures::{SinkExt, StreamExt, channel::mpsc};
    use std::sync::Arc;

    // The upstream stays open until the receiver sees a row. Collecting the
    // stream, or deferring the socket flush until completion, deadlocks here.
    #[tokio::test]
    async fn streams_before_completion_and_resumes_finite_fetches() {
        let (mut input, rows) = mpsc::channel(1);
        let (output, mut received) = mpsc::channel(1);
        let task = tokio::spawn(async move {
            let mut output = output.sink_map_err(|_: mpsc::SendError| PgWireError::QueryCanceled);
            let mut response = QueryResponse::new(Arc::new(vec![]), rows);
            assert!(send_partial_query_response(&mut output, &mut response, 1).await.unwrap());
            assert!(!send_partial_query_response(&mut output, &mut response, 0).await.unwrap());
        });
        input.send(Ok(DataRow::new(bytes::BytesMut::new(), 0))).await.unwrap();
        assert!(matches!(tokio::time::timeout(std::time::Duration::from_secs(2), received.next()).await.unwrap(), Some(PgWireBackendMessage::DataRow(_))));
        assert!(matches!(received.next().await, Some(PgWireBackendMessage::PortalSuspended(_))));
        input.send(Ok(DataRow::new(bytes::BytesMut::new(), 0))).await.unwrap();
        assert!(matches!(tokio::time::timeout(std::time::Duration::from_secs(2), received.next()).await.unwrap(), Some(PgWireBackendMessage::DataRow(_))));
        drop(input);
        assert!(matches!(received.next().await, Some(PgWireBackendMessage::CommandComplete(_))));
        task.await.unwrap();
    }
    #[derive(Debug)]
    struct GatedInput {
        batch: arrow::record_batch::RecordBatch,
        release: Arc<tokio::sync::Notify>,
        fail_after: bool,
    }

    impl datafusion::physical_plan::streaming::PartitionStream for GatedInput {
        fn schema(&self) -> &arrow::datatypes::SchemaRef {
            self.batch.schema_ref()
        }
        fn execute(&self, _: Arc<datafusion::execution::TaskContext>) -> datafusion::physical_plan::SendableRecordBatchStream {
            let batch = self.batch.clone();
            let schema = batch.schema();
            let release = self.release.clone();
            let fail_after = self.fail_after;
            let rows = futures::stream::once(async move { Ok(batch) }).chain(futures::stream::once(async move {
                release.notified().await;
                if fail_after {
                    Err(datafusion::error::DataFusionError::Execution("late input failure".into()))
                } else {
                    Ok(arrow::record_batch::RecordBatch::new_empty(schema))
                }
            }));
            Box::pin(datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(self.batch.schema(), rows))
        }
    }

    /// Drains until the stream yields an error, asserting `expect` when the site
    /// pins a specific SQLSTATE. Panics with `why` if the stream ends cleanly.
    async fn drain_to_error<T>(
        rows: &mut (impl futures::Stream<Item = Result<T, tokio_postgres::Error>> + Unpin), expect: Option<tokio_postgres::error::SqlState>, why: &str,
    ) {
        while let Some(row) = rows.next().await {
            if let Err(error) = row {
                if let Some(code) = &expect {
                    assert_eq!(error.code(), Some(code));
                }
                return;
            }
        }
        panic!("{why}");
    }

    // End-to-end over real TCP with the production handlers; the gated input
    // cannot finish until a row has reached the client.
    #[tokio::test]
    async fn wire_streams_cancels_and_reuses_connection() -> anyhow::Result<()> {
        use super::{AuthConfig, handler_factory};
        use arrow::{
            array::Int64Array,
            datatypes::{DataType, Field, Schema},
            record_batch::RecordBatch,
        };
        use datafusion::{catalog::streaming::StreamingTable, execution::context::SessionContext};
        use tokio_postgres::NoTls;
        let ctx = SessionContext::new_with_config(datafusion::prelude::SessionConfig::new().with_target_partitions(4));
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let release = Arc::new(tokio::sync::Notify::new());
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1, 2, 3]))])?;
        for (name, fail_after) in [("gated_error", true), ("gated", false)] {
            let input = GatedInput { batch: batch.clone(), release: release.clone(), fail_after };
            ctx.register_table(name, Arc::new(StreamingTable::try_new(schema.clone(), vec![Arc::new(input)])?))?;
        }
        let lifetime_release = Arc::new(tokio::sync::Notify::new());
        let lifetime = Arc::downgrade(&lifetime_release);
        ctx.register_table(
            "cursor_lifetime",
            Arc::new(StreamingTable::try_new(
                schema.clone(),
                vec![Arc::new(GatedInput { batch: batch.clone(), release: lifetime_release.clone(), fail_after: false })],
            )?),
        )?;
        let ctx = Arc::new(ctx);
        let handlers = handler_factory(ctx.clone(), AuthConfig { username: "postgres".into(), password: Some("test".into()) }, None, None);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let mut tasks = tokio::task::JoinSet::new();
        tasks.spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let handlers = handlers.clone();
                connections.spawn(async move { datafusion_postgres::pgwire::tokio::process_socket(socket, None, handlers).await });
            }
        });
        macro_rules! connect {
            () => {{
                let (client, connection) = tokio_postgres::connect(&format!("host=127.0.0.1 port={port} user=postgres password=test"), NoTls).await?;
                tasks.spawn(async move {
                    let _ = connection.await;
                });
                client
            }};
        }
        let mut client = connect!();
        let other = connect!();
        let explain = "EXPLAIN SELECT n, count(*) FROM gated GROUP BY n";
        client.batch_execute("SET datafusion.execution.target_partitions = 1").await?;
        let plan = |rows: Vec<tokio_postgres::Row>| rows.iter().map(|row| row.get::<_, String>(1)).collect::<Vec<_>>().join("\n");
        assert!(plan(client.query(explain, &[]).await?).contains("mode=Single"), "extended queries must see this connection's simple SET");
        assert!(plan(other.query(explain, &[]).await?).contains("RepartitionExec"), "another connection must retain its own settings");
        other.batch_execute("SET datafusion.execution.target_partitions = 8").await?;
        assert!(plan(client.query(explain, &[]).await?).contains("mode=Single"), "another connection's SET must not leak back");

        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            let rows = client.query_raw("SELECT n FROM gated", std::iter::empty::<&i32>()).await?;
            futures::pin_mut!(rows);
            assert_eq!(rows.next().await.unwrap()?.get::<_, i64>(0), 1);
            client.cancel_token().cancel_query(NoTls).await?;
            drain_to_error(&mut rows, Some(tokio_postgres::error::SqlState::QUERY_CANCELED), "extended query was never canceled").await;
            assert_eq!(client.query_one("SELECT 42::BIGINT", &[]).await?.get::<_, i64>(0), 42);
            let tx = client.transaction().await?;
            let stmt = tx.prepare("SELECT n FROM gated").await?;
            let portal = tx.bind(&stmt, &[]).await?;
            assert_eq!(tx.query_portal(&portal, 1).await?[0].get::<_, i64>(0), 1);
            release.notify_one();
            assert_eq!(tx.query_portal(&portal, 0).await?.len(), 2);
            assert!(tx.query_portal(&portal, 1).await?.is_empty());
            tx.commit().await?;
            let failed = client.query_raw("SELECT n FROM gated_error", std::iter::empty::<&i32>()).await?;
            futures::pin_mut!(failed);
            assert_eq!(failed.next().await.unwrap()?.get::<_, i64>(0), 1);
            release.notify_one();
            drain_to_error(&mut failed, None, "late input failure never reached the client").await;
            client.batch_execute("DECLARE exhausted CURSOR FOR SELECT 42::BIGINT AS n").await?;
            assert_eq!(client.query("FETCH ALL FROM exhausted", &[]).await?[0].get::<_, i64>(0), 42);
            for _ in 0..2 {
                let empty = client.simple_query("FETCH ALL FROM exhausted").await?;
                assert!(empty.iter().any(
                    |message| matches!(message, tokio_postgres::SimpleQueryMessage::RowDescription(columns) if columns.len() == 1 && columns[0].name() == "n")
                ));
            }
            client.batch_execute("CLOSE exhausted").await?;
            client.batch_execute("DECLARE mixed CURSOR FOR SELECT n, CASE WHEN n=2 THEN NULL ELSE 'label' END AS label, ARRAY[n,n+1] AS ns FROM gated").await?;
            assert!(client.query("FETCH FORWARD 0 FROM mixed", &[]).await?.is_empty());
            let fetch = client.prepare("FETCH FORWARD 1 FROM mixed").await?;
            let row = client.query(&fetch, &[]).await?.remove(0);
            assert_eq!((row.get::<_, i64>(0), row.get::<_, String>(1), row.get::<_, Vec<i64>>(2)), (1, "label".into(), vec![1, 2]));
            let text = client.simple_query("FETCH FORWARD 1 FROM mixed").await?;
            assert!(text.iter().any(|message| matches!(message, tokio_postgres::SimpleQueryMessage::Row(row) if row.get(0) == Some("2") && row.get(1).is_none() && row.get(2) == Some("{2,3}"))));
            release.notify_one();
            let tail = client.query("FETCH ALL FROM mixed", &[]).await?;
            assert_eq!((tail.len(), tail[0].get::<_, i64>(0), tail[0].get::<_, Vec<i64>>(2)), (1, 3, vec![3, 4]));
            assert!(client.query(&fetch, &[]).await?.is_empty());
            client.batch_execute("CLOSE mixed; DECLARE mixed CURSOR FOR SELECT 99::BIGINT").await?;
            assert_eq!(client.query(&fetch, &[]).await.unwrap_err().code(), Some(&tokio_postgres::error::SqlState::FEATURE_NOT_SUPPORTED));
            assert_eq!(client.query_one("FETCH ALL FROM mixed", &[]).await?.get::<_, i64>(0), 99);
            client.batch_execute("CLOSE mixed; DECLARE canceled CURSOR FOR SELECT n FROM gated").await?;
            let rows = client.query_raw("FETCH ALL FROM canceled", std::iter::empty::<&i32>()).await?;
            futures::pin_mut!(rows);
            assert_eq!(rows.next().await.unwrap()?.get::<_, i64>(0), 1);
            client.cancel_token().cancel_query(NoTls).await?;
            drain_to_error(&mut rows, Some(tokio_postgres::error::SqlState::QUERY_CANCELED), "cursor FETCH was never canceled").await;
            client.batch_execute("CLOSE canceled; DECLARE retained CURSOR FOR SELECT n FROM cursor_lifetime").await?;
            ctx.deregister_table("cursor_lifetime")?;
            drop(lifetime_release);
            assert!(lifetime.upgrade().is_some(), "the open cursor must retain its input");
            assert_eq!(client.query_one("FETCH FORWARD 1 FROM retained", &[]).await?.get::<_, i64>(0), 1);
            client.batch_execute("CLOSE retained").await?;
            tokio::time::timeout(std::time::Duration::from_secs(1), async {
                while lifetime.upgrade().is_some() { tokio::task::yield_now().await; }
            }).await?;
            // The simple protocol must also flush and remain cancellable.
            let rows = client.simple_query_raw("SELECT n FROM gated").await?;
            futures::pin_mut!(rows);
            while !matches!(rows.next().await.unwrap()?, tokio_postgres::SimpleQueryMessage::Row(_)) {}
            client.cancel_token().cancel_query(NoTls).await?;
            drain_to_error(&mut rows, None, "simple query was never canceled").await;
            assert_eq!(client.query_one("SELECT 42::BIGINT", &[]).await?.get::<_, i64>(0), 42);
            anyhow::Ok(())
        })
        .await??;
        // Driver cleanup must invalidate both SQL PREPARE and protocol Parse
        // statements, whether sent through the simple or extended protocol.
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            let peer_statement = other.prepare("SELECT 77::BIGINT").await?;
            for extended in [false, true] {
                let statement = client.prepare("SELECT 42::BIGINT").await?;
                client.batch_execute("PREPARE sql_statement AS SELECT 42::BIGINT").await?;
                client.simple_query("EXECUTE sql_statement").await?;
                if extended {
                    client.execute("DEALLOCATE ALL", &[]).await?;
                } else {
                    client.batch_execute("DEALLOCATE ALL").await?;
                }
                let error = client.query(&statement, &[]).await.unwrap_err();
                assert_eq!(error.code(), Some(&tokio_postgres::error::SqlState::INVALID_SQL_STATEMENT_NAME));
                let error = client.simple_query("EXECUTE sql_statement").await.unwrap_err();
                assert!(error.as_db_error().unwrap().message().contains("does not exist"));
                assert_eq!(other.query_one(&peer_statement, &[]).await?.get::<_, i64>(0), 77);
            }
            client.batch_execute("DEALLOCATE ALL; DEALLOCATE PREPARE ALL").await?;
            assert_eq!(client.query_one("SELECT 42::BIGINT", &[]).await?.get::<_, i64>(0), 42);
            anyhow::Ok(())
        })
        .await??;
        drop(tasks);
        Ok(())
    }
}

#[cfg(test)]
mod timeout_classification_tests {
    use super::{QueryKind, classify_query};
    use test_case::test_case;

    // Reads whose string literals or comments contain a write keyword must classify as reads
    // (and so keep the statement timeout); real writes and data-modifying CTEs stay DML/DDL
    // (and stay exempt). Regression: classification used to match keywords in the raw text,
    // so ` delete ` inside a literal pushed a read into the DML bucket and skipped the timeout.
    #[test_case("WITH a AS (SELECT 1) SELECT * FROM otel_logs_and_spans WHERE message <> ' delete ' AND project_id = 'p'", QueryKind::Select ; "single-quoted literal keyword")]
    #[test_case("SELECT $x$ delete me $x$ AS c FROM t", QueryKind::Select ; "dollar-quoted literal keyword")]
    #[test_case("SELECT 1 -- delete\nFROM t", QueryKind::Select ; "line comment keyword")]
    #[test_case("SELECT 1 /* update */ FROM t", QueryKind::Select ; "block comment keyword")]
    #[test_case("SELECT E'delete' AS c FROM t", QueryKind::Select ; "escape-string literal keyword")]
    #[test_case("EXPLAIN SELECT 1 FROM t", QueryKind::Select ; "explain select stays a read")]
    #[test_case("INSERT INTO t SELECT 1", QueryKind::Dml ; "insert select is a write")]
    #[test_case("DELETE FROM t WHERE project_id = 'p'", QueryKind::Dml ; "delete is a write")]
    #[test_case("WITH x AS (SELECT 1) INSERT INTO t SELECT 1", QueryKind::Dml ; "data-modifying CTE is a write")]
    #[test_case("CREATE TABLE t (a int)", QueryKind::Ddl ; "create is ddl")]
    fn classifies_on_normalized_sql(query: &str, expected: QueryKind) {
        let kind = classify_query(query).0;
        assert_eq!(kind, expected);
        assert_eq!(kind.timed(), expected == QueryKind::Select);
    }

    // The exemption is decided from the parsed statement: keyword text the lexical normalizer
    // cannot see through (quoted identifiers, backslash-escaped quotes) must not exempt a read.
    #[test_case("WITH a AS (SELECT 1) SELECT 1 AS \" delete \" FROM a" ; "double-quoted identifier keyword")]
    #[test_case("WITH a AS (SELECT 1) SELECT * FROM a WHERE x <> E'\\' delete '" ; "backslash-escaped quote in escape string")]
    fn statement_timeout_applies_to_a_read_hiding_a_write_keyword(query: &str) {
        assert!(classify_query(query).0.timed());
    }
}

#[cfg(test)]
mod preauth_frame_tests {
    use bytes::{BufMut, BytesMut};
    use datafusion_postgres::pgwire::api::{ClientInfo, DefaultClient, PgWireConnectionState};
    use datafusion_postgres::pgwire::messages::PgWireFrontendMessage;
    use datafusion_postgres::pgwire::tokio::server::PgWireMessageServerCodec;
    use tokio_util::codec::Decoder;

    fn frame(tag: u8, declared_len: i32, body: &[u8]) -> BytesMut {
        let mut buf = BytesMut::new();
        buf.put_u8(tag);
        buf.put_i32(declared_len);
        buf.put_slice(body);
        buf
    }

    // Regression: while authentication was in progress the codec dispatched every frame type at its
    // normal limit, so an unauthenticated peer could declare a ~1 GiB Query and have it buffered.
    #[test]
    fn preauth_oversized_frame_is_rejected_before_buffering() {
        let mut client = DefaultClient::<()>::new("127.0.0.1:5432".parse().unwrap(), false);
        client.set_state(PgWireConnectionState::AuthenticationInProgress);
        let mut codec = PgWireMessageServerCodec::new(client);
        assert!(codec.decode(&mut frame(b'Q', 100 << 20, b"SELECT")).is_err());
        assert!(matches!(codec.decode(&mut frame(b'p', 4 + 7, b"secret\0")), Ok(Some(PgWireFrontendMessage::PasswordMessageFamily(_)))));
    }
}
