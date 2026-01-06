//! Progress tracking system for resumable migrations.
//!
//! Stores progress in the source SQLite database to enable
//! safe resumption after interruptions.

use crate::error::{MigrationError, MigrationStatus, Result};
use rusqlite::{params, Connection, OptionalExtension};
use tracing::{debug, info};

/// Progress tracker stored in SQLite.
pub struct ProgressTracker;

impl ProgressTracker {
    /// Initialize progress tracking table in SQLite.
    pub fn initialize(conn: &Connection) -> Result<()> {
        conn.execute(
            r#"
            CREATE TABLE IF NOT EXISTS _migration_progress (
                table_name TEXT PRIMARY KEY,
                last_rowid INTEGER DEFAULT 0,
                status TEXT DEFAULT 'pending',
                total_rows INTEGER DEFAULT 0,
                rows_migrated INTEGER DEFAULT 0,
                rows_failed INTEGER DEFAULT 0,
                start_time TEXT,
                end_time TEXT,
                error_message TEXT
            )
            "#,
            [],
        )
        .map_err(|e| MigrationError::SqliteError {
            table: "_migration_progress".to_string(),
            source: e,
        })?;

        debug!("Progress tracking table initialized");
        Ok(())
    }

    /// Get current progress for a table.
    pub fn get_progress(conn: &Connection, table_name: &str) -> Result<TableProgress> {
        let query = r#"
            SELECT last_rowid, status, total_rows, rows_migrated, rows_failed,
                   start_time, end_time, error_message
            FROM _migration_progress
            WHERE table_name = ?
        "#;

        let result = conn
            .query_row(query, params![table_name], |row| {
                Ok(TableProgress {
                    table_name: table_name.to_string(),
                    last_rowid: row.get(0)?,
                    status: Self::parse_status(&row.get::<_, String>(1)?),
                    total_rows: row.get::<_, i64>(2)? as usize,
                    rows_migrated: row.get::<_, i64>(3)? as usize,
                    rows_failed: row.get::<_, i64>(4)? as usize,
                    start_time: row.get(5)?,
                    end_time: row.get(6)?,
                    error_message: row.get(7)?,
                })
            })
            .optional()
            .map_err(|e| MigrationError::SqliteError {
                table: table_name.to_string(),
                source: e,
            })?;

        Ok(result.unwrap_or_else(|| TableProgress::new(table_name.to_string())))
    }

    /// Update progress for a table.
    pub fn update_progress(
        conn: &Connection,
        table_name: &str,
        last_rowid: i64,
        status: MigrationStatus,
        rows_migrated: usize,
    ) -> Result<()> {
        let status_str = status.to_string();
        let now = chrono::Utc::now().to_rfc3339();

        conn.execute(
            r#"
            INSERT INTO _migration_progress
                (table_name, last_rowid, status, rows_migrated, start_time)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(table_name) DO UPDATE SET
                last_rowid = excluded.last_rowid,
                status = excluded.status,
                rows_migrated = excluded.rows_migrated
            "#,
            params![table_name, last_rowid, status_str, rows_migrated as i64, now],
        )
        .map_err(|e| MigrationError::ProgressError {
            table: table_name.to_string(),
            reason: format!("Failed to update progress: {}", e),
        })?;

        Ok(())
    }

    /// Mark table as completed.
    pub fn mark_completed(
        conn: &Connection,
        table_name: &str,
        total_rows: usize,
    ) -> Result<()> {
        let now = chrono::Utc::now().to_rfc3339();

        conn.execute(
            r#"
            UPDATE _migration_progress
            SET status = 'completed',
                end_time = ?,
                rows_migrated = ?
            WHERE table_name = ?
            "#,
            params![now, total_rows as i64, table_name],
        )
        .map_err(|e| MigrationError::ProgressError {
            table: table_name.to_string(),
            reason: format!("Failed to mark completed: {}", e),
        })?;

        info!("Table '{}' marked as completed", table_name);
        Ok(())
    }

    /// Mark table as failed with error message.
    pub fn mark_failed(conn: &Connection, table_name: &str, error: &str) -> Result<()> {
        let now = chrono::Utc::now().to_rfc3339();

        conn.execute(
            r#"
            UPDATE _migration_progress
            SET status = 'failed',
                end_time = ?,
                error_message = ?
            WHERE table_name = ?
            "#,
            params![now, error, table_name],
        )
        .map_err(|e| MigrationError::ProgressError {
            table: table_name.to_string(),
            reason: format!("Failed to mark as failed: {}", e),
        })?;

        Ok(())
    }

    /// Reset progress for a table.
    pub fn reset_progress(conn: &Connection, table_name: &str) -> Result<()> {
        conn.execute(
            "DELETE FROM _migration_progress WHERE table_name = ?",
            params![table_name],
        )
        .map_err(|e| MigrationError::ProgressError {
            table: table_name.to_string(),
            reason: format!("Failed to reset progress: {}", e),
        })?;

        info!("Progress reset for table '{}'", table_name);
        Ok(())
    }

    /// Get all table progress entries.
    pub fn get_all_progress(conn: &Connection) -> Result<Vec<TableProgress>> {
        let query = r#"
            SELECT table_name, last_rowid, status, total_rows, rows_migrated,
                   rows_failed, start_time, end_time, error_message
            FROM _migration_progress
            ORDER BY table_name
        "#;

        let mut stmt = conn.prepare(query).map_err(|e| MigrationError::SqliteError {
            table: "_migration_progress".to_string(),
            source: e,
        })?;

        let progress = stmt
            .query_map([], |row| {
                Ok(TableProgress {
                    table_name: row.get(0)?,
                    last_rowid: row.get(1)?,
                    status: Self::parse_status(&row.get::<_, String>(2)?),
                    total_rows: row.get::<_, i64>(3)? as usize,
                    rows_migrated: row.get::<_, i64>(4)? as usize,
                    rows_failed: row.get::<_, i64>(5)? as usize,
                    start_time: row.get(6)?,
                    end_time: row.get(7)?,
                    error_message: row.get(8)?,
                })
            })
            .map_err(|e| MigrationError::SqliteError {
                table: "_migration_progress".to_string(),
                source: e,
            })?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| MigrationError::SqliteError {
                table: "_migration_progress".to_string(),
                source: e,
            })?;

        Ok(progress)
    }

    /// Parse status string to enum.
    fn parse_status(s: &str) -> MigrationStatus {
        match s {
            "pending" => MigrationStatus::Pending,
            "in_progress" => MigrationStatus::InProgress,
            "completed" => MigrationStatus::Completed,
            "failed" => MigrationStatus::Failed,
            "skipped" => MigrationStatus::Skipped,
            _ => MigrationStatus::Pending,
        }
    }

    /// Set total rows for a table (for progress calculation).
    pub fn set_total_rows(conn: &Connection, table_name: &str, total_rows: usize) -> Result<()> {
        conn.execute(
            r#"
            INSERT INTO _migration_progress (table_name, total_rows)
            VALUES (?, ?)
            ON CONFLICT(table_name) DO UPDATE SET
                total_rows = excluded.total_rows
            "#,
            params![table_name, total_rows as i64],
        )
        .map_err(|e| MigrationError::ProgressError {
            table: table_name.to_string(),
            reason: format!("Failed to set total rows: {}", e),
        })?;

        Ok(())
    }
}

/// Progress information for a single table.
#[derive(Debug, Clone)]
pub struct TableProgress {
    pub table_name: String,
    pub last_rowid: i64,
    pub status: MigrationStatus,
    pub total_rows: usize,
    pub rows_migrated: usize,
    pub rows_failed: usize,
    pub start_time: Option<String>,
    pub end_time: Option<String>,
    pub error_message: Option<String>,
}

impl TableProgress {
    pub fn new(table_name: String) -> Self {
        Self {
            table_name,
            last_rowid: 0,
            status: MigrationStatus::Pending,
            total_rows: 0,
            rows_migrated: 0,
            rows_failed: 0,
            start_time: None,
            end_time: None,
            error_message: None,
        }
    }

    /// Calculate progress percentage.
    pub fn progress_percentage(&self) -> f64 {
        if self.total_rows == 0 {
            0.0
        } else {
            (self.rows_migrated as f64 / self.total_rows as f64) * 100.0
        }
    }

    /// Check if migration should be skipped.
    pub fn should_skip(&self, resume: bool) -> bool {
        match self.status {
            MigrationStatus::Completed => true,
            MigrationStatus::InProgress if !resume => true,
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::Connection;

    #[test]
    fn test_progress_tracking() {
        let conn = Connection::open_in_memory().unwrap();
        ProgressTracker::initialize(&conn).unwrap();

        // Test initial state
        let progress = ProgressTracker::get_progress(&conn, "test_table").unwrap();
        assert_eq!(progress.status, MigrationStatus::Pending);
        assert_eq!(progress.last_rowid, 0);

        // Test update
        ProgressTracker::update_progress(
            &conn,
            "test_table",
            100,
            MigrationStatus::InProgress,
            50,
        )
        .unwrap();

        let progress = ProgressTracker::get_progress(&conn, "test_table").unwrap();
        assert_eq!(progress.status, MigrationStatus::InProgress);
        assert_eq!(progress.last_rowid, 100);
        assert_eq!(progress.rows_migrated, 50);

        // Test completion
        ProgressTracker::mark_completed(&conn, "test_table", 100).unwrap();
        let progress = ProgressTracker::get_progress(&conn, "test_table").unwrap();
        assert_eq!(progress.status, MigrationStatus::Completed);
    }

    #[test]
    fn test_progress_percentage() {
        let mut progress = TableProgress::new("test".to_string());
        assert_eq!(progress.progress_percentage(), 0.0);

        progress.total_rows = 100;
        progress.rows_migrated = 50;
        assert_eq!(progress.progress_percentage(), 50.0);
    }
}
