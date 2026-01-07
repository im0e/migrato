//! Core migration engine with parallel processing and batch operations.
//!
//! Handles the actual data transfer from SQLite to MariaDB with
//! optimized batching, error recovery, and progress tracking.

use crate::config::Config;
use crate::error::{MigrationError, MigrationStatus, Result, TableStats};
use crate::pool::ConnectionPools;
use crate::progress::ProgressTracker;
use crate::schema::SchemaValidator;
use mysql::prelude::*;
use rayon::prelude::*;
use rusqlite::types::Value as SqliteValue;
use rusqlite::{params as sqlite_params, Connection as SqliteConnection};
use std::sync::{Arc, Mutex};
use tracing::{debug, error, info, warn};

/// Main migration engine.
pub struct MigrationEngine {
    config: Config,
    pools: Arc<ConnectionPools>,
    stats: Arc<Mutex<Vec<TableStats>>>,
}

impl MigrationEngine {
    /// Create a new migration engine.
    pub fn new(config: Config, pools: ConnectionPools) -> Self {
        Self {
            config,
            pools: Arc::new(pools),
            stats: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Run the migration process.
    pub fn run(&self) -> Result<Vec<TableStats>> {
        info!("Starting migration process...");

        // Initialize progress tracking
        let sqlite_conn = self.pools.get_sqlite_conn()?;
        ProgressTracker::initialize(&sqlite_conn)?;

        // Get list of tables to migrate
        let tables = self.get_tables_to_migrate(&sqlite_conn)?;
        info!("Found {} tables to migrate", tables.len());

        if self.config.migration_config.dry_run {
            info!("DRY RUN MODE: Validating schemas only");
            self.validate_all_tables(&tables)?;
            info!("Dry run completed successfully");
            return Ok(Vec::new());
        }

        // Reset progress if requested
        if self.config.migration_config.reset_progress {
            for table in &tables {
                ProgressTracker::reset_progress(&sqlite_conn, table)?;
            }
            info!("Progress reset for all tables");
        }

        drop(sqlite_conn);

        // Run migrations in parallel
        self.migrate_tables_parallel(&tables)?;

        let final_stats = self.stats.lock().unwrap().clone();
        self.print_summary(&final_stats);

        Ok(final_stats)
    }

    /// Get list of tables to migrate based on configuration.
    fn get_tables_to_migrate(&self, conn: &SqliteConnection) -> Result<Vec<String>> {
        let query = r#"
            SELECT name 
            FROM sqlite_master 
            WHERE type='table' 
              AND name NOT LIKE 'sqlite_%' 
              AND name NOT LIKE '_migration_%'
            ORDER BY name
        "#;

        let mut stmt = conn.prepare(query).map_err(|e| MigrationError::SqliteError {
            table: "sqlite_master".to_string(),
            source: e,
        })?;

        let all_tables: Vec<String> = stmt
            .query_map([], |row| row.get(0))
            .map_err(|e| MigrationError::SqliteError {
                table: "sqlite_master".to_string(),
                source: e,
            })?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| MigrationError::SqliteError {
                table: "sqlite_master".to_string(),
                source: e,
            })?;

        // Filter based on config
        let tables = if let Some(ref filter) = self.config.migration_config.tables {
            all_tables
                .into_iter()
                .filter(|t| filter.contains(t))
                .collect()
        } else {
            all_tables
        };

        Ok(tables)
    }

    /// Validate all tables without migrating.
    fn validate_all_tables(&self, tables: &[String]) -> Result<()> {
        let sqlite_conn = self.pools.get_sqlite_conn()?;
        let mut maria_conn = self.pools.get_mariadb_conn()?;

        for table_name in tables {
            if let Err(e) = self.validate_table(&sqlite_conn, &mut maria_conn, table_name) {
                warn!("Validation failed for table '{}': {}", table_name, e);
            } else {
                info!("✓ Table '{}' validated successfully", table_name);
            }
        }

        Ok(())
    }

    /// Validate a single table's schema.
    fn validate_table(
        &self,
        sqlite_conn: &SqliteConnection,
        maria_conn: &mut mysql::PooledConn,
        table_name: &str,
    ) -> Result<()> {
        // Validate table name for security
        SchemaValidator::validate_table_name(table_name)?;

        // Check table existence
        if !SchemaValidator::mariadb_table_exists(
            maria_conn,
            &self.config.mariadb_config.database,
            table_name,
        )? {
            return Err(MigrationError::TableNotFound {
                table: table_name.to_string(),
                database: "MariaDB".to_string(),
            });
        }

        // Get and validate schemas
        let sqlite_cols = SchemaValidator::get_sqlite_columns(sqlite_conn, table_name)?;
        let maria_cols = SchemaValidator::get_mariadb_columns(
            maria_conn,
            &self.config.mariadb_config.database,
            table_name,
        )?;

        SchemaValidator::validate_schema_compatibility(
            &sqlite_cols,
            &maria_cols,
            table_name,
            false, // Don't strict-check types by default
        )?;

        Ok(())
    }

    /// Migrate tables in parallel using rayon.
    fn migrate_tables_parallel(&self, tables: &[String]) -> Result<()> {
        let pool_size = self.config.migration_config.parallel_jobs;
        
        rayon::ThreadPoolBuilder::new()
            .num_threads(pool_size)
            .build()
            .map_err(|e| MigrationError::ParallelError(format!("Failed to create thread pool: {}", e)))?
            .install(|| {
                tables.par_iter().for_each(|table_name| {
                    match self.migrate_single_table(table_name) {
                        Ok(stats) => {
                            self.stats.lock().unwrap().push(stats);
                        }
                        Err(e) => {
                            error!("Failed to migrate table '{}': {}", table_name, e);
                            
                            // Try to mark as failed in progress tracker
                            if let Ok(conn) = self.pools.get_sqlite_conn() {
                                let _ = ProgressTracker::mark_failed(&conn, table_name, &e.to_string());
                            }
                        }
                    }
                });
            });

        Ok(())
    }

    /// Migrate a single table.
    fn migrate_single_table(&self, table_name: &str) -> Result<TableStats> {
        let mut stats = TableStats::new(table_name.to_string());
        stats.start_time = Some(chrono::Utc::now());
        stats.status = MigrationStatus::InProgress;

        info!("Starting migration for table '{}'", table_name);

        // Get connections
        let sqlite_conn = self.pools.get_sqlite_conn()?;
        let mut maria_conn = self.pools.get_mariadb_conn()?;

        // Disable foreign key checks if requested
        if self.config.migration_config.disable_foreign_keys {
            maria_conn
                .query_drop("SET FOREIGN_KEY_CHECKS=0")
                .map_err(|e| MigrationError::MariaDbError {
                    table: table_name.to_string(),
                    source: e,
                })?;
            debug!("Foreign key checks disabled for table '{}'", table_name);
        }

        // Truncate table if requested
        if self.config.migration_config.truncate_tables {
            let truncate_query = format!("TRUNCATE TABLE `{}`", table_name);
            maria_conn
                .query_drop(&truncate_query)
                .map_err(|e| MigrationError::MariaDbError {
                    table: table_name.to_string(),
                    source: e,
                })?;
            info!("Table '{}' truncated (existing data removed)", table_name);
        }

        // Check progress
        let progress = ProgressTracker::get_progress(&sqlite_conn, table_name)?;
        if progress.should_skip(self.config.migration_config.resume) {
            info!(
                "Skipping table '{}' (status: {})",
                table_name, progress.status
            );
            stats.status = MigrationStatus::Skipped;
            return Ok(stats);
        }

        // Validate schema
        if !self.config.migration_config.skip_schema_validation {
            self.validate_table(&sqlite_conn, &mut maria_conn, table_name)?;
        }

        // Get total row count
        let total_rows = self.get_row_count(&sqlite_conn, table_name)?;
        stats.total_rows = total_rows;
        ProgressTracker::set_total_rows(&sqlite_conn, table_name, total_rows)?;

        info!(
            "Table '{}': {} rows to migrate (resuming from rowid {})",
            table_name, total_rows, progress.last_rowid
        );

        // Get column names for the query
        let columns = SchemaValidator::get_sqlite_columns(&sqlite_conn, table_name)?;
        let col_names: Vec<String> = columns.iter().map(|c| c.name.clone()).collect();

        // Perform batch migration
        let rows_migrated = self.migrate_table_data(
            &sqlite_conn,
            &mut maria_conn,
            table_name,
            &col_names,
            progress.last_rowid,
        )?;

        stats.rows_migrated = rows_migrated;
        stats.status = MigrationStatus::Completed;
        stats.end_time = Some(chrono::Utc::now());

        // Re-enable foreign key checks if they were disabled
        if self.config.migration_config.disable_foreign_keys {
            maria_conn
                .query_drop("SET FOREIGN_KEY_CHECKS=1")
                .map_err(|e| MigrationError::MariaDbError {
                    table: table_name.to_string(),
                    source: e,
                })?;
            debug!("Foreign key checks re-enabled for table '{}'", table_name);
        }

        ProgressTracker::mark_completed(&sqlite_conn, table_name, rows_migrated)?;

        info!(
            "✓ Table '{}' completed: {} rows migrated in {:.2}s ({:.0} rows/s)",
            table_name,
            rows_migrated,
            stats.duration().unwrap().num_milliseconds() as f64 / 1000.0,
            stats.rows_per_second().unwrap_or(0.0)
        );

        Ok(stats)
    }

    /// Get total row count for a table.
    fn get_row_count(&self, conn: &SqliteConnection, table_name: &str) -> Result<usize> {
        let query = format!("SELECT COUNT(*) FROM `{}`", table_name);
        let count: i64 = conn
            .query_row(&query, [], |row| row.get(0))
            .map_err(|e| MigrationError::SqliteError {
                table: table_name.to_string(),
                source: e,
            })?;

        Ok(count as usize)
    }

    /// Migrate table data in batches.
    fn migrate_table_data(
        &self,
        sqlite_conn: &SqliteConnection,
        maria_conn: &mut mysql::PooledConn,
        table_name: &str,
        col_names: &[String],
        start_rowid: i64,
    ) -> Result<usize> {
        let batch_size = self.config.migration_config.batch_size;
        let mut total_migrated = 0;
        let mut current_rowid = start_rowid;

        // Build SQL queries
        let col_list = col_names
            .iter()
            .map(|c| format!("`{}`", c))
            .collect::<Vec<_>>()
            .join(", ");

        let select_query = format!(
            "SELECT rowid, {} FROM `{}` WHERE rowid > ? ORDER BY rowid ASC LIMIT ?",
            col_list, table_name
        );

        let placeholders = vec!["?"; col_names.len()].join(", ");
        let insert_prefix = if self.config.migration_config.ignore_duplicates {
            "INSERT IGNORE INTO"
        } else {
            "INSERT INTO"
        };
        let insert_query = format!(
            "{} `{}` ({}) VALUES ({})",
            insert_prefix, table_name, col_list, placeholders
        );

        loop {
            // Fetch batch from SQLite
            let mut stmt = sqlite_conn
                .prepare(&select_query)
                .map_err(|e| MigrationError::SqliteError {
                    table: table_name.to_string(),
                    source: e,
                })?;

            let rows: Vec<(i64, Vec<SqliteValue>)> = stmt
                .query_map(sqlite_params![current_rowid, batch_size as i64], |row| {
                    let rowid: i64 = row.get(0)?;
                    let mut values = Vec::new();
                    for i in 1..=col_names.len() {
                        values.push(row.get::<_, SqliteValue>(i)?);
                    }
                    Ok((rowid, values))
                })
                .map_err(|e| MigrationError::SqliteError {
                    table: table_name.to_string(),
                    source: e,
                })?
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(|e| MigrationError::SqliteError {
                    table: table_name.to_string(),
                    source: e,
                })?;

            if rows.is_empty() {
                break;
            }

            let batch_start_rowid = rows.first().unwrap().0;
            let batch_end_rowid = rows.last().unwrap().0;

            // Convert SQLite values to MySQL parameters
            let batch_data: Vec<Vec<mysql::Value>> = rows
                .iter()
                .map(|(_, values)| {
                    values
                        .iter()
                        .map(|v| self.convert_sqlite_to_mysql_value(v))
                        .collect()
                })
                .collect();

            // Insert batch into MariaDB with retry
            self.insert_batch_with_retry(
                maria_conn,
                &insert_query,
                batch_data,
                table_name,
                batch_start_rowid,
                batch_end_rowid,
            )?;

            total_migrated += rows.len();
            current_rowid = batch_end_rowid;

            // Update progress checkpoint
            ProgressTracker::update_progress(
                sqlite_conn,
                table_name,
                current_rowid,
                MigrationStatus::InProgress,
                total_migrated,
            )?;

            if total_migrated % 10000 == 0 {
                debug!("Table '{}': {} rows migrated", table_name, total_migrated);
            }
        }

        Ok(total_migrated)
    }

    /// Insert batch with retry logic.
    fn insert_batch_with_retry(
        &self,
        conn: &mut mysql::PooledConn,
        query: &str,
        batch_data: Vec<Vec<mysql::Value>>,
        table_name: &str,
        start_rowid: i64,
        end_rowid: i64,
    ) -> Result<()> {
        let mut attempts = 0;
        let max_attempts = self.config.migration_config.max_retries;

        loop {
            attempts += 1;

            match Self::execute_batch_insert(conn, query, &batch_data) {
                Ok(_) => return Ok(()),
                Err(e) if attempts < max_attempts => {
                    warn!(
                        "Batch insert failed for table '{}' (attempt {}/{}): {}",
                        table_name, attempts, max_attempts, e
                    );
                    std::thread::sleep(std::time::Duration::from_millis(100 * attempts as u64));
                }
                Err(e) => {
                    return Err(MigrationError::BatchError {
                        table: table_name.to_string(),
                        start: start_rowid,
                        end: end_rowid,
                        source: Box::new(e),
                    });
                }
            }
        }
    }

    /// Execute batch insert using executemany-style approach.
    fn execute_batch_insert(
        conn: &mut mysql::PooledConn,
        query: &str,
        batch_data: &[Vec<mysql::Value>],
    ) -> std::result::Result<(), mysql::Error> {
        let mut tx = conn.start_transaction(mysql::TxOpts::default())?;

        for row in batch_data {
            tx.exec_drop(query, row.clone())?;
        }

        tx.commit()?;
        Ok(())
    }

    /// Convert SQLite value to MySQL value.
    fn convert_sqlite_to_mysql_value(&self, value: &SqliteValue) -> mysql::Value {
        match value {
            SqliteValue::Null => mysql::Value::NULL,
            SqliteValue::Integer(i) => mysql::Value::Int(*i),
            SqliteValue::Real(f) => mysql::Value::Double(*f),
            SqliteValue::Text(s) => {
                // Try to parse as datetime with timezone (ISO 8601 format)
                // MariaDB DATETIME columns don't support timezone, need to convert format
                if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s) {
                    // Convert to MariaDB-compatible format: 'YYYY-MM-DD HH:MM:SS.ffffff'
                    let formatted = dt.format("%Y-%m-%d %H:%M:%S%.6f").to_string();
                    mysql::Value::Bytes(formatted.into_bytes())
                } else {
                    // Not a datetime, use as-is
                    mysql::Value::Bytes(s.as_bytes().to_vec())
                }
            }
            SqliteValue::Blob(b) => mysql::Value::Bytes(b.clone()),
        }
    }

    /// Print migration summary.
    fn print_summary(&self, stats: &[TableStats]) {
        info!("{}", "=".repeat(60));
        info!("MIGRATION SUMMARY");
        info!("{}", "=".repeat(60));

        let total_rows: usize = stats.iter().map(|s| s.rows_migrated).sum();
        let completed = stats
            .iter()
            .filter(|s| s.status == MigrationStatus::Completed)
            .count();
        let skipped = stats
            .iter()
            .filter(|s| s.status == MigrationStatus::Skipped)
            .count();
        let failed = stats
            .iter()
            .filter(|s| s.status == MigrationStatus::Failed)
            .count();

        info!("Total tables processed: {}", stats.len());
        info!("  Completed: {}", completed);
        info!("  Skipped: {}", skipped);
        info!("  Failed: {}", failed);
        info!("Total rows migrated: {}", total_rows);

        if !stats.is_empty() {
            info!("");
            info!("Per-table statistics:");
            for stat in stats {
                let duration = stat
                    .duration()
                    .map(|d| format!("{:.2}s", d.num_milliseconds() as f64 / 1000.0))
                    .unwrap_or_else(|| "N/A".to_string());
                let rate = stat
                    .rows_per_second()
                    .map(|r| format!("{:.0} rows/s", r))
                    .unwrap_or_else(|| "N/A".to_string());

                info!(
                    "  {} - {} rows in {} ({})",
                    stat.table_name, stat.rows_migrated, duration, rate
                );
            }
        }

        info!("{}", "=".repeat(60));
    }
}