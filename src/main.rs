//! Main binary entry point for the SQLite to MariaDB migration tool.

use clap::Parser;
use migrato::{
    init_logging, preflight_checks, CliArgs, Config, ConnectionPools, MigrationEngine,
};
use std::process;
use tracing::{error, info};

fn main() {
    // Parse command-line arguments
    let args = CliArgs::parse();

    // Load environment variables from .env file if it exists
    if let Err(e) = dotenvy::dotenv() {
        // It's okay if .env doesn't exist
        eprintln!("Note: .env file not found ({})", e);
    }

    // Build configuration
    let config = Config::from(args);

    // Initialize logging
    if let Err(e) = init_logging(&config.logging_config) {
        eprintln!("Failed to initialize logging: {}", e);
        process::exit(1);
    }

    info!("SQLite to MariaDB Migration Tool");
    info!("================================");
    info!("SQLite source: {}", config.sqlite_path.display());
    info!("MariaDB target: {}:{}/{}",
        config.mariadb_config.host,
        config.mariadb_config.port,
        config.mariadb_config.database
    );
    info!("Batch size: {}", config.migration_config.batch_size);
    info!("Parallel jobs: {}", config.migration_config.parallel_jobs);
    info!("Pool size: {}", config.mariadb_config.pool_size);
    info!("");

    // Run migration
    if let Err(e) = run_migration(config) {
        error!("Migration failed: {}", e);
        error!("Check {} for details", "migration.log");
        process::exit(1);
    }

    info!("Migration completed successfully!");
}

fn run_migration(config: Config) -> migrato::Result<()> {
    // Create connection pools
    info!("Initializing connection pools...");
    let pools = ConnectionPools::new(&config)?;

    // Run pre-flight checks
    preflight_checks(&config, &pools)?;

    // Create and run migration engine
    let engine = MigrationEngine::new(config, pools);
    let stats = engine.run()?;

    // Print final statistics
    if !stats.is_empty() {
        info!("");
        info!("Migration completed successfully!");
        info!("Total tables migrated: {}", stats.len());
        info!(
            "Total rows migrated: {}",
            stats.iter().map(|s| s.rows_migrated).sum::<usize>()
        );
    }

    Ok(())
}
