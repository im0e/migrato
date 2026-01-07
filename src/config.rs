//! Configuration management for the migration tool.
//!
//! Supports loading from environment variables, .env files, and command-line arguments.

use clap::Parser;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

/// SQLite to MariaDB Migration Tool
#[derive(Parser, Debug, Clone)]
#[command(name = "migrate")]
#[command(about = "High-performance SQLite to MariaDB migration with connection pooling", long_about = None)]
pub struct CliArgs {
    /// Path to SQLite database file
    #[arg(short = 's', long, env = "SQLITE_PATH")]
    pub sqlite_path: PathBuf,

    /// MariaDB host
    #[arg(long, env = "DB_HOST", default_value = "localhost")]
    pub db_host: String,

    /// MariaDB port
    #[arg(long, env = "DB_PORT", default_value = "3306")]
    pub db_port: u16,

    /// MariaDB username
    #[arg(short = 'u', long, env = "DB_USER")]
    pub db_user: String,

    /// MariaDB password
    #[arg(short = 'p', long, env = "DB_PASSWORD")]
    pub db_password: String,

    /// MariaDB database name
    #[arg(short = 'd', long, env = "DB_NAME")]
    pub db_name: String,

    /// Batch size for bulk inserts
    #[arg(short = 'b', long, default_value = "2000")]
    pub batch_size: usize,

    /// Maximum number of parallel table migrations
    #[arg(short = 'j', long, default_value = "4")]
    pub parallel_jobs: usize,

    /// Connection pool size
    #[arg(long, default_value = "10")]
    pub pool_size: u32,

    /// Tables to migrate (comma-separated, or "all")
    #[arg(short = 't', long, value_delimiter = ',')]
    pub tables: Option<Vec<String>>,

    /// Dry run mode (validate only, no data transfer)
    #[arg(long, default_value = "false")]
    pub dry_run: bool,

    /// Skip schema validation (dangerous!)
    #[arg(long, default_value = "false")]
    pub skip_schema_validation: bool,

    /// Resume incomplete migrations
    #[arg(long, default_value = "true")]
    pub resume: bool,

    /// Verbose logging
    #[arg(short = 'v', long, action = clap::ArgAction::Count)]
    pub verbose: u8,

    /// Log file path
    #[arg(long, default_value = "migration.log")]
    pub log_file: PathBuf,

    /// Maximum retry attempts for transient errors
    #[arg(long, default_value = "3")]
    pub max_retries: u32,

    /// Show progress bars
    #[arg(long, default_value = "true")]
    pub progress: bool,

    /// Reset progress for specified tables
    #[arg(long)]
    pub reset_progress: bool,

    /// Disable foreign key checks during migration
    #[arg(long, default_value = "false")]
    pub disable_foreign_keys: bool,

    /// Use INSERT IGNORE to skip duplicate key errors
    #[arg(long, default_value = "false")]
    pub ignore_duplicates: bool,

    /// Truncate tables before migration (removes all existing data)
    #[arg(long, default_value = "false")]
    pub truncate_tables: bool,
}

/// Runtime configuration derived from CLI args and environment.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    pub sqlite_path: PathBuf,
    pub mariadb_config: MariaDbConfig,
    pub migration_config: MigrationConfig,
    pub logging_config: LoggingConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MariaDbConfig {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
    pub database: String,
    pub pool_size: u32,
    pub connection_timeout_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MigrationConfig {
    pub batch_size: usize,
    pub parallel_jobs: usize,
    pub tables: Option<Vec<String>>,
    pub dry_run: bool,
    pub skip_schema_validation: bool,
    pub resume: bool,
    pub max_retries: u32,
    pub show_progress: bool,
    pub reset_progress: bool,
    pub disable_foreign_keys: bool,
    pub ignore_duplicates: bool,
    pub truncate_tables: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LoggingConfig {
    pub level: String,
    pub log_file: PathBuf,
}

impl From<CliArgs> for Config {
    fn from(args: CliArgs) -> Self {
        let log_level = match args.verbose {
            0 => "info",
            1 => "debug",
            _ => "trace",
        };

        Config {
            sqlite_path: args.sqlite_path,
            mariadb_config: MariaDbConfig {
                host: args.db_host,
                port: args.db_port,
                user: args.db_user,
                password: args.db_password,
                database: args.db_name,
                pool_size: args.pool_size,
                connection_timeout_secs: 30,
            },
            migration_config: MigrationConfig {
                batch_size: args.batch_size,
                parallel_jobs: args.parallel_jobs,
                tables: args.tables,
                dry_run: args.dry_run,
                skip_schema_validation: args.skip_schema_validation,
                disable_foreign_keys: args.disable_foreign_keys,
                ignore_duplicates: args.ignore_duplicates,
                truncate_tables: args.truncate_tables,
                resume: args.resume,
                max_retries: args.max_retries,
                show_progress: args.progress,
                reset_progress: args.reset_progress,
            },
            logging_config: LoggingConfig {
                level: log_level.to_string(),
                log_file: args.log_file,
            },
        }
    }
}

impl Config {
    /// Validate configuration parameters.
    pub fn validate(&self) -> crate::error::Result<()> {
        use crate::error::MigrationError;

        if !self.sqlite_path.exists() {
            return Err(MigrationError::ConfigError(format!(
                "SQLite database not found: {}",
                self.sqlite_path.display()
            )));
        }

        if self.migration_config.batch_size == 0 {
            return Err(MigrationError::ConfigError(
                "Batch size must be greater than 0".to_string(),
            ));
        }

        if self.migration_config.parallel_jobs == 0 {
            return Err(MigrationError::ConfigError(
                "Parallel jobs must be greater than 0".to_string(),
            ));
        }

        if self.mariadb_config.pool_size == 0 {
            return Err(MigrationError::ConfigError(
                "Pool size must be greater than 0".to_string(),
            ));
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_config_validation() {
        let mut config = Config {
            sqlite_path: PathBuf::from("/tmp/test.db"),
            mariadb_config: MariaDbConfig {
                host: "localhost".to_string(),
                port: 3306,
                user: "test".to_string(),
                password: "test".to_string(),
                database: "test".to_string(),
                pool_size: 10,
                connection_timeout_secs: 30,
            },
            migration_config: MigrationConfig {
                batch_size: 2000,
                parallel_jobs: 4,
                tables: None,
                dry_run: false,
                skip_schema_validation: false,
                resume: true,
                max_retries: 3,
                show_progress: true,
                reset_progress: false,
                disable_foreign_keys: false,
                ignore_duplicates: false,
                truncate_tables: false,
            },
            logging_config: LoggingConfig {
                level: "info".to_string(),
                log_file: PathBuf::from("test.log"),
            },
        };

        // Test invalid batch size
        config.migration_config.batch_size = 0;
        assert!(config.validate().is_err());

        config.migration_config.batch_size = 2000;
        config.migration_config.parallel_jobs = 0;
        assert!(config.validate().is_err());
    }
}
