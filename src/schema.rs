//! Schema validation and comparison between SQLite and MariaDB.
//!
//! Validates table existence, column names, order, and optionally data types.

use crate::error::{MigrationError, Result};
use mysql::prelude::*;
use rusqlite::Connection as SqliteConnection;
use tracing::{debug, info, warn};

/// Column information from a database table.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnInfo {
    pub name: String,
    pub data_type: String,
    pub nullable: bool,
    pub position: usize,
}

/// Schema validator for table compatibility checking.
pub struct SchemaValidator;

impl SchemaValidator {
    /// Validate table name for SQL injection safety.
    ///
    /// Only allows alphanumeric characters and underscores.
    pub fn validate_table_name(table_name: &str) -> Result<()> {
        if table_name.is_empty() {
            return Err(MigrationError::InvalidTableName {
                table: table_name.to_string(),
            });
        }

        if !table_name
            .chars()
            .all(|c| c.is_alphanumeric() || c == '_')
        {
            return Err(MigrationError::InvalidTableName {
                table: table_name.to_string(),
            });
        }

        // Additional security checks
        if table_name.starts_with('_') && table_name.starts_with("_migration") {
            return Err(MigrationError::InvalidTableName {
                table: table_name.to_string(),
            });
        }

        Ok(())
    }

    /// Get SQLite table columns with metadata.
    pub fn get_sqlite_columns(
        conn: &SqliteConnection,
        table_name: &str,
    ) -> Result<Vec<ColumnInfo>> {
        Self::validate_table_name(table_name)?;

        let query = format!("PRAGMA table_info(`{}`)", table_name);
        let mut stmt = conn.prepare(&query).map_err(|e| {
            MigrationError::SqliteError {
                table: table_name.to_string(),
                source: e,
            }
        })?;

        let columns = stmt
            .query_map([], |row| {
                Ok(ColumnInfo {
                    position: row.get::<_, i32>(0)? as usize,
                    name: row.get(1)?,
                    data_type: row.get(2)?,
                    nullable: row.get::<_, i32>(3)? == 0, // NOT NULL = 0
                })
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

        if columns.is_empty() {
            return Err(MigrationError::TableNotFound {
                table: table_name.to_string(),
                database: "SQLite".to_string(),
            });
        }

        debug!(
            "SQLite table '{}': found {} columns",
            table_name,
            columns.len()
        );

        Ok(columns)
    }

    /// Get MariaDB table columns with metadata.
    pub fn get_mariadb_columns(
        conn: &mut mysql::PooledConn,
        database: &str,
        table_name: &str,
    ) -> Result<Vec<ColumnInfo>> {
        Self::validate_table_name(table_name)?;

        let query = r#"
            SELECT
                COLUMN_NAME,
                DATA_TYPE,
                IS_NULLABLE,
                ORDINAL_POSITION
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?
            ORDER BY ORDINAL_POSITION
        "#;

        let columns: Vec<ColumnInfo> = conn
            .exec_map(
                query,
                (database, table_name),
                |(name, data_type, nullable, position): (String, String, String, usize)| {
                    ColumnInfo {
                        name,
                        data_type,
                        nullable: nullable == "YES",
                        position: position - 1, // Convert to 0-based
                    }
                },
            )
            .map_err(|e| MigrationError::MariaDbError {
                table: table_name.to_string(),
                source: e,
            })?;

        if columns.is_empty() {
            return Err(MigrationError::TableNotFound {
                table: table_name.to_string(),
                database: "MariaDB".to_string(),
            });
        }

        debug!(
            "MariaDB table '{}': found {} columns",
            table_name,
            columns.len()
        );

        Ok(columns)
    }

    /// Validate schema compatibility between SQLite and MariaDB.
    ///
    /// Checks column names and order. Optionally validates data types.
    pub fn validate_schema_compatibility(
        sqlite_cols: &[ColumnInfo],
        mariadb_cols: &[ColumnInfo],
        table_name: &str,
        strict_types: bool,
    ) -> Result<()> {
        // Check column count
        if sqlite_cols.len() != mariadb_cols.len() {
            return Err(MigrationError::SchemaMismatch {
                table: table_name.to_string(),
                reason: format!(
                    "Column count mismatch: SQLite has {} columns, MariaDB has {} columns",
                    sqlite_cols.len(),
                    mariadb_cols.len()
                ),
            });
        }

        // Check column names and order
        for (i, (sqlite_col, mariadb_col)) in
            sqlite_cols.iter().zip(mariadb_cols.iter()).enumerate()
        {
            if sqlite_col.name.to_lowercase() != mariadb_col.name.to_lowercase() {
                return Err(MigrationError::SchemaMismatch {
                    table: table_name.to_string(),
                    reason: format!(
                        "Column name mismatch at position {}: SQLite '{}' vs MariaDB '{}'",
                        i, sqlite_col.name, mariadb_col.name
                    ),
                });
            }

            // Optional: strict type checking
            if strict_types {
                let sqlite_type = Self::normalize_sqlite_type(&sqlite_col.data_type);
                let mariadb_type = Self::normalize_mariadb_type(&mariadb_col.data_type);

                if !Self::are_types_compatible(&sqlite_type, &mariadb_type) {
                    warn!(
                        "Type mismatch in table '{}', column '{}': SQLite '{}' vs MariaDB '{}' (may still be compatible)",
                        table_name, sqlite_col.name, sqlite_col.data_type, mariadb_col.data_type
                    );
                }
            }
        }

        info!(
            "Schema validation passed for table '{}' ({} columns)",
            table_name,
            sqlite_cols.len()
        );

        Ok(())
    }

    /// Normalize SQLite type names for comparison.
    fn normalize_sqlite_type(sqlite_type: &str) -> String {
        let base_type = sqlite_type.to_uppercase();

        // SQLite uses type affinity
        if base_type.contains("INT") {
            "INTEGER".to_string()
        } else if base_type.contains("CHAR") || base_type.contains("CLOB") || base_type.contains("TEXT") {
            "TEXT".to_string()
        } else if base_type.contains("BLOB") {
            "BLOB".to_string()
        } else if base_type.contains("REAL") || base_type.contains("FLOA") || base_type.contains("DOUB") {
            "REAL".to_string()
        } else {
            "NUMERIC".to_string()
        }
    }

    /// Normalize MariaDB type names for comparison.
    fn normalize_mariadb_type(mariadb_type: &str) -> String {
        let base_type = mariadb_type.to_uppercase();

        match base_type.as_str() {
            "TINYINT" | "SMALLINT" | "MEDIUMINT" | "INT" | "INTEGER" | "BIGINT" => "INTEGER".to_string(),
            "VARCHAR" | "CHAR" | "TEXT" | "TINYTEXT" | "MEDIUMTEXT" | "LONGTEXT" => "TEXT".to_string(),
            "BLOB" | "TINYBLOB" | "MEDIUMBLOB" | "LONGBLOB" | "BINARY" | "VARBINARY" => "BLOB".to_string(),
            "FLOAT" | "DOUBLE" | "REAL" | "DECIMAL" | "NUMERIC" => "REAL".to_string(),
            "DATE" | "DATETIME" | "TIMESTAMP" | "TIME" | "YEAR" => "TEXT".to_string(), // SQLite stores as text
            _ => "NUMERIC".to_string(),
        }
    }

    /// Check if SQLite and MariaDB types are compatible.
    fn are_types_compatible(sqlite_type: &str, mariadb_type: &str) -> bool {
        sqlite_type == mariadb_type
    }

    /// Check if table exists in SQLite.
    pub fn sqlite_table_exists(conn: &SqliteConnection, table_name: &str) -> Result<bool> {
        Self::validate_table_name(table_name)?;

        let query = "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?";
        let count: i64 = conn
            .query_row(query, [table_name], |row| row.get(0))
            .map_err(|e| MigrationError::SqliteError {
                table: table_name.to_string(),
                source: e,
            })?;

        Ok(count > 0)
    }

    /// Check if table exists in MariaDB.
    pub fn mariadb_table_exists(
        conn: &mut mysql::PooledConn,
        database: &str,
        table_name: &str,
    ) -> Result<bool> {
        Self::validate_table_name(table_name)?;

        let query = r#"
            SELECT COUNT(*)
            FROM INFORMATION_SCHEMA.TABLES
            WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?
        "#;

        let count: Option<i64> = conn
            .exec_first(query, (database, table_name))
            .map_err(|e| MigrationError::MariaDbError {
                table: table_name.to_string(),
                source: e,
            })?;

        Ok(count.unwrap_or(0) > 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_validate_table_name() {
        assert!(SchemaValidator::validate_table_name("users").is_ok());
        assert!(SchemaValidator::validate_table_name("user_profiles").is_ok());
        assert!(SchemaValidator::validate_table_name("table123").is_ok());

        assert!(SchemaValidator::validate_table_name("").is_err());
        assert!(SchemaValidator::validate_table_name("user-profiles").is_err());
        assert!(SchemaValidator::validate_table_name("users; DROP TABLE").is_err());
        assert!(SchemaValidator::validate_table_name("users'").is_err());
    }

    #[test]
    fn test_type_normalization() {
        assert_eq!(SchemaValidator::normalize_sqlite_type("INTEGER"), "INTEGER");
        assert_eq!(SchemaValidator::normalize_sqlite_type("VARCHAR(255)"), "TEXT");
        assert_eq!(SchemaValidator::normalize_sqlite_type("REAL"), "REAL");

        assert_eq!(SchemaValidator::normalize_mariadb_type("INT"), "INTEGER");
        assert_eq!(SchemaValidator::normalize_mariadb_type("VARCHAR"), "TEXT");
        assert_eq!(SchemaValidator::normalize_mariadb_type("DOUBLE"), "REAL");
    }

    #[test]
    fn test_type_compatibility() {
        assert!(SchemaValidator::are_types_compatible("INTEGER", "INTEGER"));
        assert!(SchemaValidator::are_types_compatible("TEXT", "TEXT"));
        assert!(!SchemaValidator::are_types_compatible("INTEGER", "TEXT"));
    }
}
