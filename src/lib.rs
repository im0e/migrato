//! SQLite to MariaDB Migration Tool
//!
//! A high-performance, production-ready migration tool with:
//! - Connection pooling for optimal performance
//! - Parallel table processing
//! - Resumable migrations with progress tracking
//! - Comprehensive error handling and retry logic
//! - Schema validation
//! - Dry-run mode for validation
//!
//! # Examples
//!
//! ## Basic Usage
//!
//! ```no_run
//! use migrato::{Config, CliArgs, MigrationEngine, ConnectionPools};
//! use clap::Parser;
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! // Parse CLI arguments and create config
//! let args = CliArgs::parse();
//! let config = Config::from(args);
//!
//! // Create connection pools
//! let pools = ConnectionPools::new(&config)?;
//!
//! // Run migration
//! let engine = MigrationEngine::new(config, pools);
//! let stats = engine.run()?;
//!
//! println!("Migration completed! {} tables processed", stats.len());
//! # Ok(())
//! # }
//! ```
//!
//! ## Using CLI
//!
//! ```bash
//! # Migrate all tables
//! migrate -s data.sqlite -u user -p password -d mydb
//!
//! # Migrate specific tables in parallel
//! migrate -s data.sqlite -u user -p password -d mydb -t users,orders -j 8
//!
//! # Dry run to validate schemas
//! migrate -s data.sqlite -u user -p password -d mydb --dry-run
//!
//! # Resume interrupted migration
//! migrate -s data.sqlite -u user -p password -d mydb --resume
//! ```

pub mod config;
pub mod engine;
pub mod error;
pub mod pool;
pub mod progress;
pub mod schema;

// Re-export main types for convenience
pub use config::{CliArgs, Config};
pub use engine::MigrationEngine;
pub use error::{MigrationError, MigrationStatus, Result, TableStats};
pub use pool::ConnectionPools;
pub use progress::{ProgressTracker, TableProgress};
pub use schema::SchemaValidator;

/// Initialize logging based on configuration.
pub fn init_logging(config: &config::LoggingConfig) -> Result<()> {
    use tracing_subscriber::{fmt, prelude::*, EnvFilter};

    let log_file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&config.log_file)
        .map_err(|e| error::MigrationError::IoError { source: e })?;

    let file_layer = fmt::layer()
        .with_writer(log_file)
        .with_ansi(false)
        .with_target(false);

    let stdout_layer = fmt::layer()
        .with_writer(std::io::stdout)
        .with_target(false);

    let env_filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new(&config.level));

    tracing_subscriber::registry()
        .with(env_filter)
        .with(file_layer)
        .with(stdout_layer)
        .init();

    Ok(())
}

/// Run pre-flight checks before migration.
pub fn preflight_checks(config: &Config, pools: &ConnectionPools) -> Result<()> {
    use tracing::info;

    info!("Running pre-flight checks...");

    // Verify configuration
    config.validate()?;

    // Verify database connectivity
    pools.verify_connections()?;

    // Get MariaDB info
    let maria_info = pools.get_mariadb_info()?;
    info!("Target database: {}", maria_info);

    info!("✓ Pre-flight checks passed");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_module_exports() {
        // Verify all main types are exported
        let _ = std::any::TypeId::of::<Config>();
        let _ = std::any::TypeId::of::<MigrationEngine>();
        let _ = std::any::TypeId::of::<ConnectionPools>();
        let _ = std::any::TypeId::of::<MigrationError>();
    }
}
