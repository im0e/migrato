//! Connection pool management for SQLite and MariaDB.
//!
//! Provides thread-safe connection pools with automatic retry logic
//! and health checking.

use crate::config::{Config, MariaDbConfig};
use crate::error::{MigrationError, Result, RetryConfig};
use mysql::prelude::*;
use mysql::{OptsBuilder, Pool, PoolConstraints, PoolOpts};
use r2d2::Pool as R2d2Pool;
use r2d2_sqlite::SqliteConnectionManager;
use std::path::Path;
use std::time::Duration;
use tracing::{debug, info, warn};

/// Connection pool manager for both databases.
pub struct ConnectionPools {
    pub sqlite_pool: R2d2Pool<SqliteConnectionManager>,
    pub mariadb_pool: Pool,
    retry_config: RetryConfig,
}

impl ConnectionPools {
    /// Create new connection pools from configuration.
    pub fn new(config: &Config) -> Result<Self> {
        info!("Initializing connection pools...");

        let sqlite_pool = Self::create_sqlite_pool(&config.sqlite_path, 1)?;
        let mariadb_pool = Self::create_mariadb_pool(&config.mariadb_config)?;

        info!(
            "Connection pools initialized (SQLite: 1, MariaDB: {})",
            config.mariadb_config.pool_size
        );

        Ok(Self {
            sqlite_pool,
            mariadb_pool,
            retry_config: RetryConfig::default(),
        })
    }

    /// Create SQLite connection pool.
    ///
    /// SQLite uses a single connection to avoid locking issues.
    fn create_sqlite_pool(path: &Path, size: u32) -> Result<R2d2Pool<SqliteConnectionManager>> {
        let manager = SqliteConnectionManager::file(path)
            .with_init(|conn| {
                // Set busy timeout to 30 seconds to handle concurrent access
                conn.execute("PRAGMA busy_timeout = 30000", [])
                    .map(|_| ())
            });

        R2d2Pool::builder()
            .max_size(size)
            .connection_timeout(Duration::from_secs(30))
            .build(manager)
            .map_err(|e| MigrationError::ConnectionError {
                source: anyhow::anyhow!("Failed to create SQLite pool: {}", e),
            })
    }

    /// Create MariaDB connection pool with optimized settings.
    fn create_mariadb_pool(config: &MariaDbConfig) -> Result<Pool> {
        let pool_opts = PoolOpts::new()
            .with_constraints(
                PoolConstraints::new(
                    config.pool_size as usize / 2,
                    config.pool_size as usize,
                )
                .unwrap(),
            )
            .with_reset_connection(true);

        let opts = OptsBuilder::new()
            .ip_or_hostname(Some(&config.host))
            .tcp_port(config.port)
            .user(Some(&config.user))
            .pass(Some(&config.password))
            .db_name(Some(&config.database))
            .pool_opts(pool_opts)
            // Performance optimizations
            .tcp_connect_timeout(Some(Duration::from_secs(config.connection_timeout_secs)))
            .stmt_cache_size(100);

        Pool::new(opts).map_err(|e| MigrationError::ConnectionError {
            source: anyhow::anyhow!("Failed to create MariaDB pool: {}", e),
        })
    }

    /// Get a SQLite connection with retry logic.
    pub fn get_sqlite_conn(
        &self,
    ) -> Result<r2d2::PooledConnection<SqliteConnectionManager>> {
        self.retry_operation(|| {
            self.sqlite_pool.get().map_err(|e| {
                MigrationError::ConnectionError {
                    source: anyhow::anyhow!("Failed to get SQLite connection: {}", e),
                }
            })
        })
    }

    /// Get a MariaDB connection with retry logic.
    pub fn get_mariadb_conn(&self) -> Result<mysql::PooledConn> {
        self.retry_operation(|| {
            self.mariadb_pool.get_conn().map_err(|e| {
                MigrationError::ConnectionError {
                    source: anyhow::anyhow!("Failed to get MariaDB connection: {}", e),
                }
            })
        })
    }

    /// Retry an operation with exponential backoff.
    fn retry_operation<T, F>(&self, mut operation: F) -> Result<T>
    where
        F: FnMut() -> Result<T>,
    {
        let mut last_error = None;

        for attempt in 0..self.retry_config.max_attempts {
            match operation() {
                Ok(result) => return Ok(result),
                Err(e) => {
                    if attempt < self.retry_config.max_attempts - 1 {
                        let delay = self.retry_config.delay_for_attempt(attempt);
                        warn!(
                            "Operation failed (attempt {}/{}), retrying in {:?}: {}",
                            attempt + 1,
                            self.retry_config.max_attempts,
                            delay,
                            e
                        );
                        std::thread::sleep(delay);
                    }
                    last_error = Some(e);
                }
            }
        }

        Err(last_error.unwrap())
    }

    /// Verify database connectivity.
    pub fn verify_connections(&self) -> Result<()> {
        info!("Verifying database connections...");

        // Test SQLite
        let sqlite_conn = self.get_sqlite_conn()?;
        sqlite_conn
            .query_row("SELECT 1", [], |row| row.get::<_, i32>(0))
            .map_err(|e| MigrationError::SqliteError {
                table: "connection_test".to_string(),
                source: e,
            })?;
        debug!("SQLite connection verified");

        // Test MariaDB
        let mut maria_conn = self.get_mariadb_conn()?;
        maria_conn
            .query_drop("SELECT 1")
            .map_err(|e| MigrationError::MariaDbError {
                table: "connection_test".to_string(),
                source: e,
            })?;
        debug!("MariaDB connection verified");

        info!("Database connections verified successfully");
        Ok(())
    }

    /// Get MariaDB server version and configuration info.
    pub fn get_mariadb_info(&self) -> Result<String> {
        let mut conn = self.get_mariadb_conn()?;

        let version: String = conn
            .query_first("SELECT VERSION()")
            .map_err(|e| MigrationError::MariaDbError {
                table: "server_info".to_string(),
                source: e,
            })?
            .unwrap_or_else(|| "Unknown".to_string());

        let max_connections: Option<u32> = conn
            .query_first("SHOW VARIABLES LIKE 'max_connections'")
            .map_err(|e| MigrationError::MariaDbError {
                table: "server_info".to_string(),
                source: e,
            })?
            .and_then(|(_, val): (String, String)| val.parse().ok());

        Ok(format!(
            "MariaDB {} (max_connections: {})",
            version,
            max_connections.map_or("unknown".to_string(), |v| v.to_string())
        ))
    }
}

impl Drop for ConnectionPools {
    fn drop(&mut self) {
        debug!("Closing connection pools...");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::NamedTempFile;

    #[test]
    fn test_sqlite_pool_creation() {
        let temp_db = NamedTempFile::new().unwrap();
        let pool = ConnectionPools::create_sqlite_pool(temp_db.path(), 1);
        assert!(pool.is_ok());
    }

    #[test]
    fn test_retry_config() {
        let config = RetryConfig::default();
        assert_eq!(config.max_attempts, 3);

        let delay1 = config.delay_for_attempt(0);
        let delay2 = config.delay_for_attempt(1);
        assert!(delay2 > delay1);
    }
}
