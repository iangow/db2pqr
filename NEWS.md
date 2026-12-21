# db2pq (development version)

* `chunk_size` accepts byte targets such as `"64 MiB"` as well as row counts.
  DBI now estimates the fetch size from the first 1,024 rows and targets
  64 MiB by default. ADBC uses the driver's default fetch hint (16 MiB
  in PostgreSQL driver 1.13) unless given an explicit byte target.
  ADBC exports now share the WRDS default of 250,000 rows per Parquet
  row group. Numeric overrides retain their previous meaning.
* `wrds_fetch_pq()` accepts `chunk_size` for missing-table downloads.
* With PostgreSQL ADBC driver 1.13 or later, set
  `DB2PQ_ADBC_POSTGRES_TYPE_RESOLVER_MODE=builtin` to skip catalog discovery
  for queries that use only built-in types.

# db2pq 0.0.5

* `pq_check()` and `pq_inventory()` inspect local Parquet footers and report
  file status, dimensions, size and source metadata.
* `pq_data_dir_info()` and `wrds_doctor()` report local settings offline.
* `wrds_fetch_pq()` downloads missing tables only. Use `dry_run = TRUE`
  to preview the destinations without connecting to WRDS.
* DBI and Arrow transfers now check the completed file and row count before
  replacing active data. WRDS updates defer archiving until the transfer
  succeeds. Repeated archives with the same source date keep each version.

# db2pq 0.0.4

* Added first-class WRDS credential helpers: `wrds_get_username()`,
  `wrds_conninfo()`, and `wrds_check_credentials()`.
* Added Parquet-first public helpers for schema/table listing and WRDS SQL
  exports: `db_schema_tables()`, `wrds_get_tables()`, `db_schema_to_pq()`,
  and `wrds_sql_to_pq()`.
* Added `pq_data_dir()` to inspect or resolve the default Parquet repository
  directory.
* Added `rename` support to `db_to_pq()` and `wrds_update_pq()`.
* Added `pkgdown` site configuration and workflow-oriented vignettes.
* Added ADBC diagnostics and clearer SSL-related error messages for the
  optional ADBC PostgreSQL path.
