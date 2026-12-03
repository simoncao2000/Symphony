use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, SyncSender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use chrono::Utc;
use rusqlite::{Connection, OpenFlags, params};
use thiserror::Error;
use tokio::sync::oneshot;

const DEFAULT_BUSY_TIMEOUT_MS: u64 = 5_000;
const DB_QUEUE_CAPACITY: usize = 256;

#[derive(Debug, Error)]
pub enum DbError {
    #[error("SQLite error: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error("database I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("database executor thread shut down unexpectedly")]
    ExecutorClosed,

    #[error(
        "unsupported schema version for component `{component}`: found {found}, expected <= {supported}"
    )]
    UnsupportedSchemaVersion {
        component: String,
        found: i64,
        supported: i64,
    },
}

type DbClosure = Box<dyn FnOnce(&mut Connection) + Send + 'static>;

enum DbBackend {
    /// Dedicated serialized blocking OS thread (production default).
    Threaded(SyncSender<DbClosure>),
    /// Serialized in-process mutex backend for deterministic `tokio::time::pause()` tests
    /// so SQLite operations do not park the paused Tokio reactor and trigger spurious
    /// auto-advances of virtual time.
    Inline(Mutex<Connection>),
}

struct DbExecutor {
    backend: DbBackend,
    path: Option<PathBuf>,
}

/// Serialized blocking SQLite database handle shared by the runtime journal
/// and the local tracker inside one SQLite database file.
///
/// Every SQLite operation runs on a single dedicated blocking thread with
/// WAL mode (for file-backed databases), `PRAGMA foreign_keys = ON`,
/// `PRAGMA synchronous = FULL`, and a bounded busy timeout.
#[derive(Clone)]
pub struct ProjectDb {
    inner: Arc<DbExecutor>,
}

impl std::fmt::Debug for ProjectDb {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProjectDb")
            .field("path", &self.inner.path)
            .finish()
    }
}

impl ProjectDb {
    /// Opens or creates a durable file-backed SQLite database with WAL, foreign keys,
    /// and a bounded busy timeout.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, DbError> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let conn = Connection::open_with_flags(
            &path,
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_CREATE
                | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        configure_connection(&conn, true)?;
        init_schema_versions_table(&conn)?;
        Ok(spawn_executor(conn, Some(path)))
    }

    /// Opens a read-only connection to an existing file-backed SQLite database for offline reads.
    pub fn open_read_only(path: impl AsRef<Path>) -> Result<Self, DbError> {
        let path = path.as_ref().to_path_buf();
        let conn = Connection::open_with_flags(
            &path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.busy_timeout(Duration::from_millis(DEFAULT_BUSY_TIMEOUT_MS))?;
        conn.execute_batch("PRAGMA foreign_keys = ON;")?;
        Ok(spawn_executor(conn, Some(path)))
    }

    /// Opens an in-memory SQLite database on a dedicated serialized executor thread.
    pub fn open_in_memory() -> Result<Self, DbError> {
        let conn = Connection::open_in_memory()?;
        configure_connection(&conn, false)?;
        init_schema_versions_table(&conn)?;
        Ok(spawn_executor(conn, None))
    }

    /// Opens a file-backed SQLite database with serialized inline execution for
    /// deterministic paused-clock tests (`tokio::time::pause()`).
    pub fn open_inline(path: impl AsRef<Path>) -> Result<Self, DbError> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let conn = Connection::open_with_flags(
            &path,
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_CREATE
                | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        configure_connection(&conn, true)?;
        init_schema_versions_table(&conn)?;
        Ok(ProjectDb {
            inner: Arc::new(DbExecutor {
                backend: DbBackend::Inline(Mutex::new(conn)),
                path: Some(path),
            }),
        })
    }

    /// Opens an in-memory SQLite database with serialized inline execution for
    /// deterministic paused-clock tests (`tokio::time::pause()`).
    pub fn open_in_memory_inline() -> Result<Self, DbError> {
        let conn = Connection::open_in_memory()?;
        configure_connection(&conn, false)?;
        init_schema_versions_table(&conn)?;
        Ok(ProjectDb {
            inner: Arc::new(DbExecutor {
                backend: DbBackend::Inline(Mutex::new(conn)),
                path: None,
            }),
        })
    }

    pub fn path(&self) -> Option<&Path> {
        self.inner.path.as_deref()
    }

    /// Executes a closure synchronously on the serialized DB executor.
    pub fn interact_blocking<F, T, E>(&self, f: F) -> Result<T, E>
    where
        F: FnOnce(&mut Connection) -> Result<T, E> + Send + 'static,
        T: Send + 'static,
        E: From<DbError> + Send + 'static,
    {
        match &self.inner.backend {
            DbBackend::Threaded(tx) => {
                let (reply_tx, reply_rx) = mpsc::sync_channel(1);
                let job: DbClosure = Box::new(move |conn| {
                    let _ = reply_tx.send(f(conn));
                });
                tx.send(job).map_err(|_| E::from(DbError::ExecutorClosed))?;
                reply_rx
                    .recv()
                    .map_err(|_| E::from(DbError::ExecutorClosed))?
            }
            DbBackend::Inline(mutex) => {
                let mut conn = mutex.lock().map_err(|_| E::from(DbError::ExecutorClosed))?;
                f(&mut conn)
            }
        }
    }

    /// Executes a closure asynchronously on the serialized DB executor
    /// without blocking the Tokio runtime in production (`Threaded` backend).
    pub async fn interact<F, T, E>(&self, f: F) -> Result<T, E>
    where
        F: FnOnce(&mut Connection) -> Result<T, E> + Send + 'static,
        T: Send + 'static,
        E: From<DbError> + Send + 'static,
    {
        match &self.inner.backend {
            DbBackend::Threaded(tx) => {
                let (reply_tx, reply_rx) = oneshot::channel();
                let job: DbClosure = Box::new(move |conn| {
                    let _ = reply_tx.send(f(conn));
                });
                tx.send(job).map_err(|_| E::from(DbError::ExecutorClosed))?;
                reply_rx
                    .await
                    .map_err(|_| E::from(DbError::ExecutorClosed))?
            }
            DbBackend::Inline(mutex) => {
                let mut conn = mutex.lock().map_err(|_| E::from(DbError::ExecutorClosed))?;
                f(&mut conn)
            }
        }
    }

    /// Ensures a component's schema is initialized at `target_version` inside one transaction.
    pub fn ensure_component_schema<F>(
        &self,
        component: &'static str,
        target_version: i64,
        migrate: F,
    ) -> Result<(), DbError>
    where
        F: FnOnce(&rusqlite::Transaction<'_>, i64) -> Result<(), rusqlite::Error> + Send + 'static,
    {
        self.interact_blocking(move |conn| {
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            let current: Option<i64> = tx
                .query_row(
                    "SELECT version FROM schema_versions WHERE component = ?1",
                    params![component],
                    |row| row.get(0),
                )
                .ok();
            let current_version = current.unwrap_or(0);
            if current_version > target_version {
                return Err(DbError::UnsupportedSchemaVersion {
                    component: component.to_owned(),
                    found: current_version,
                    supported: target_version,
                });
            }
            if current_version < target_version {
                migrate(&tx, current_version)?;
                tx.execute(
                    "INSERT INTO schema_versions (component, version, applied_at)
                     VALUES (?1, ?2, ?3)
                     ON CONFLICT(component) DO UPDATE SET version = excluded.version, applied_at = excluded.applied_at",
                    params![component, target_version, Utc::now().to_rfc3339()],
                )?;
            }
            tx.commit()?;
            Ok(())
        })
    }
}

fn configure_connection(conn: &Connection, enable_wal: bool) -> Result<(), DbError> {
    conn.busy_timeout(Duration::from_millis(DEFAULT_BUSY_TIMEOUT_MS))?;
    if enable_wal {
        let _mode: String =
            conn.pragma_update_and_check(None, "journal_mode", "WAL", |row| row.get(0))?;
    }
    conn.execute_batch(
        "PRAGMA foreign_keys = ON;
         PRAGMA synchronous = FULL;",
    )?;
    Ok(())
}

fn init_schema_versions_table(conn: &Connection) -> Result<(), DbError> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS schema_versions (
            component TEXT PRIMARY KEY,
            version INTEGER NOT NULL,
            applied_at TEXT NOT NULL
        );",
    )?;
    Ok(())
}

fn spawn_executor(mut conn: Connection, path: Option<PathBuf>) -> ProjectDb {
    let (tx, rx) = mpsc::sync_channel::<DbClosure>(DB_QUEUE_CAPACITY);
    let _ = thread::Builder::new()
        .name("symphony-db".to_owned())
        .spawn(move || {
            while let Ok(job) = rx.recv() {
                job(&mut conn);
            }
        });
    ProjectDb {
        inner: Arc::new(DbExecutor {
            backend: DbBackend::Threaded(tx),
            path,
        }),
    }
}
