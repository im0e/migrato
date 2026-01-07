# Migrato - SQLite to MariaDB Migration Tool

## Project Overview
High-performance database migration tool with connection pooling, parallel processing, and resumable migrations. Uses Rayon for table-level parallelism and batch inserts for optimal throughput.

## Architecture

### Core Components
- **MigrationEngine** ([src/engine.rs](../src/engine.rs)): Orchestrates parallel table migrations using Rayon thread pool
- **ConnectionPools** ([src/pool.rs](../src/pool.rs)): Manages SQLite (r2d2) and MariaDB connection pools with retry logic
- **ProgressTracker** ([src/progress.rs](../src/progress.rs)): SQLite-based persistence for resumable migrations (stores in `_migration_progress` table)
- **SchemaValidator** ([src/schema.rs](../src/schema.rs)): Pre-migration validation, SQL injection prevention via table name sanitization

### Data Flow
1. Load config from CLI args + `.env` file (optional)
2. Initialize connection pools (SQLite: 1 conn, MariaDB: configurable pool)
3. Rayon parallel iteration over tables → each table gets dedicated thread
4. Per-table batch processing: SELECT by rowid ranges → INSERT in configurable batch sizes (default 2000)
5. Progress committed after each batch to enable resume on interruption

## Key Patterns

### Error Handling
- Custom `MigrationError` enum ([src/error.rs](../src/error.rs)) with context (table names, rowid ranges)
- Retry logic in `ConnectionPools::retry_operation()` for transient failures
- Per-table error isolation: one table failure doesn't stop parallel migrations

### Parallelism
- **Table-level**: Rayon's `par_iter()` processes tables concurrently (configured via `-j/--parallel-jobs`)
- **Batch-level**: Sequential within each table to maintain data integrity
- Thread pool size set via `rayon::ThreadPoolBuilder::new().num_threads(pool_size)`

### Security
- All table names validated via `SchemaValidator::validate_table_name()` (alphanumeric + underscore only)
- SQL injection prevention: table names escaped with backticks after validation
- No direct string interpolation in SQL queries without validation

### Data Type Conversion
- **DateTime handling**: ISO 8601 strings with timezone (from SQLite TEXT) are converted to MariaDB DATETIME format
- Conversion in `convert_sqlite_to_mysql_value()`: parses RFC3339, reformats to `YYYY-MM-DD HH:MM:SS.ffffff`
- Example: `2026-01-05T23:15:26.058986+00:00` → `2026-01-05 23:15:26.058986`

### Progress Tracking
- Resumes from last successful rowid per table
- Uses SQLite's `rowid` (implicit primary key) for range-based iteration
- Progress table prefix: `_migration_` (automatically excluded from migration)

## Development Workflows

### Building & Running
```bash
cargo build --release  # Uses aggressive optimizations (LTO, strip symbols)
cargo run -- -s data.sqlite -u user -p pass -d mydb  # Debug build
./target/release/migrato -s data.sqlite -u user -p pass -d mydb -j 8  # Production

# Common flags
--dry-run              # Schema validation only
--reset-progress       # Clear progress for retry
-t table1,table2       # Migrate specific tables
-b 5000                # Adjust batch size (default 2000)
--disable-foreign-keys # Disable FK checks during migration (enables parallel migration of related tables)
--ignore-duplicates    # Use INSERT IGNORE to skip duplicate key errors
--truncate-tables      # Truncate tables before migration (removes all existing data)
```

### Testing
```bash
cargo test              # Unit tests in each module (src/**/mod tests)
cargo test -- --nocapture  # Show test output
```

### Configuration
- **Priority**: CLI args > Environment vars > Defaults
- **Environment**: Load `.env` with `dotenvy::dotenv()` (failure is non-fatal)
- **Logging**: Dual output to `migration.log` + stdout, configured via `init_logging()` in [src/lib.rs](../src/lib.rs)

## Dependencies

### Core Libraries
- **rusqlite**: SQLite with `bundled` feature (no system dependency)
- **mysql**: MariaDB client with connection pooling
- **r2d2/r2d2_sqlite/r2d2_mysql**: Connection pool management
- **rayon**: Data parallelism for table processing
- **clap**: CLI parsing with `derive` feature + environment variable support

### Notable Configurations
- **Edition**: `2024` (latest Rust edition)
- **Release profile**: Aggressive optimizations (`lto = true`, `codegen-units = 1`, `strip = true`)
- **Logging**: `tracing` ecosystem with JSON support and env-filter

## Common Gotchas

1. **SQLite pool size**: Always 1 to avoid locking issues (read-only source)
2. **Table filtering**: Tables starting with `sqlite_` or `_migration_` are automatically excluded
3. **Schema validation**: Column order matters by default; names must match exactly
4. **Batch sizing**: Larger batches = better throughput but higher memory usage (test with your data)
5. **Resume behavior**: Default is `--resume`, use `--reset-progress` to start fresh
6. **DateTime conversion**: SQLite TEXT values in ISO 8601 format are auto-detected and converted to MariaDB DATETIME format
7. **Foreign key constraints**: Use `--disable-foreign-keys` to allow parallel migration of tables with FK relationships; FK checks are re-enabled after each table completes
8. **Duplicate keys**: Use `--ignore-duplicates` to employ INSERT IGNORE and skip duplicate key constraint violations
9. **Table truncation**: Use `--truncate-tables` to remove all existing data before migration; combines well with `--disable-foreign-keys` for clean re-imports

## Testing Patterns

- Each module has inline tests: `#[cfg(test)] mod tests`
- Tests verify type exports and basic functionality
- Use `tempfile` for test database creation (dev-dependency)
- Integration tests would go in `tests/` directory (currently none)
