//! Comprehensive error types for the migration system.
//!
//! This module defines all error types that can occur during migration,
//! with detailed context for debugging and error recovery.

use std::fmt;
use thiserror::Error;

/// Main error type for migration operations.
#[derive(Error, Debug)]
pub enum MigrationError {
    /// Database connection errors
    #[error("Database connection failed: {source}")]
    ConnectionError {
        #[from]
        source: anyhow::Error,
    },

    /// SQLite-specific errors
    #[error("SQLite error in table '{table}': {source}")]
    SqliteError {
        table: String,
        #[source]
        source: rusqlite::Error,
    },

    /// MariaDB-specific errors
    #[error("MariaDB error in table '{table}': {source}")]
    MariaDbError {
        table: String,
        #[source]
        source: mysql::Error,
    },

    /// Schema validation errors
    #[error("Schema mismatch in table '{table}': {reason}")]
    SchemaMismatch { table: String, reason: String },

    /// Table not found errors
    #[error("Table '{table}' not found in {database}")]
    TableNotFound { table: String, database: String },

    /// Invalid table name (security)
    #[error("Invalid table name '{table}': must be alphanumeric with underscores only")]
    InvalidTableName { table: String },

    /// Data type conversion errors
    #[error("Data conversion error in table '{table}', column '{column}': {reason}")]
    DataConversionError {
        table: String,
        column: String,
        reason: String,
    },

    /// Batch processing errors
    #[error("Batch processing error in table '{table}' at rowid range [{start}..{end}]: {source}")]
    BatchError {
        table: String,
        start: i64,
        end: i64,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    /// Configuration errors
    #[error("Configuration error: {0}")]
    ConfigError(String),

    /// I/O errors
    #[error("I/O error: {source}")]
    IoError {
        #[from]
        source: std::io::Error,
    },

    /// Progress tracking errors
    #[error("Progress tracking error in table '{table}': {reason}")]
    ProgressError { table: String, reason: String },

    /// Validation errors
    #[error("Validation failed: {0}")]
    ValidationError(String),

    /// Parallel processing errors
    #[error("Parallel processing error: {0}")]
    ParallelError(String),

    /// Transaction errors
    #[error("Transaction error in table '{table}': {source}")]
    TransactionError {
        table: String,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}

/// Result type alias for migration operations.
pub type Result<T> = std::result::Result<T, MigrationError>;

/// Statistics for a single table migration.
#[derive(Debug, Clone, Default)]
pub struct TableStats {
    pub table_name: String,
    pub total_rows: usize,
    pub rows_migrated: usize,
    pub rows_failed: usize,
    pub batches_processed: usize,
    pub start_time: Option<chrono::DateTime<chrono::Utc>>,
    pub end_time: Option<chrono::DateTime<chrono::Utc>>,
    pub status: MigrationStatus,
}

/// Current status of a table migration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MigrationStatus {
    Pending,
    InProgress,
    Completed,
    Failed,
    Skipped,
}

impl Default for MigrationStatus {
    fn default() -> Self {
        MigrationStatus::Pending
    }
}

impl fmt::Display for MigrationStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            MigrationStatus::Pending => write!(f, "pending"),
            MigrationStatus::InProgress => write!(f, "in_progress"),
            MigrationStatus::Completed => write!(f, "completed"),
            MigrationStatus::Failed => write!(f, "failed"),
            MigrationStatus::Skipped => write!(f, "skipped"),
        }
    }
}

impl TableStats {
    pub fn new(table_name: String) -> Self {
        Self {
            table_name,
            ..Default::default()
        }
    }

    pub fn duration(&self) -> Option<chrono::Duration> {
        match (self.start_time, self.end_time) {
            (Some(start), Some(end)) => Some(end - start),
            _ => None,
        }
    }

    pub fn rows_per_second(&self) -> Option<f64> {
        self.duration().map(|d| {
            let secs = d.num_milliseconds() as f64 / 1000.0;
            if secs > 0.0 {
                self.rows_migrated as f64 / secs
            } else {
                0.0
            }
        })
    }
}

/// Wrapper for retry logic with exponential backoff.
#[derive(Debug, Clone)]
pub struct RetryConfig {
    pub max_attempts: u32,
    pub initial_delay_ms: u64,
    pub max_delay_ms: u64,
    pub backoff_multiplier: f64,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_attempts: 3,
            initial_delay_ms: 100,
            max_delay_ms: 5000,
            backoff_multiplier: 2.0,
        }
    }
}

impl RetryConfig {
    pub fn delay_for_attempt(&self, attempt: u32) -> std::time::Duration {
        let delay_ms = (self.initial_delay_ms as f64
            * self.backoff_multiplier.powi(attempt as i32))
            .min(self.max_delay_ms as f64) as u64;
        std::time::Duration::from_millis(delay_ms)
    }
}
