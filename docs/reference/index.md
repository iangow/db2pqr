# Package index

## PostgreSQL to Parquet

Functions for creating Parquet data from PostgreSQL sources.

- [`db_to_pq()`](https://iangow.github.io/db2pqr/reference/db_to_pq.md)
  : Export a PostgreSQL table to Parquet

- [`db_schema_to_pq()`](https://iangow.github.io/db2pqr/reference/db_schema_to_pq.md)
  : Export all tables in a PostgreSQL schema to Parquet

- [`db_schema_tables()`](https://iangow.github.io/db2pqr/reference/db_schema_tables.md)
  : List PostgreSQL relations in a schema

- [`lazy_tbl_to_pq()`](https://iangow.github.io/db2pqr/reference/lazy_tbl_to_pq.md)
  :

  Export a lazy `dbplyr` table to Parquet

- [`tbl_to_pq()`](https://iangow.github.io/db2pqr/reference/tbl_to_pq.md)
  :

  Export a lazy `dbplyr` table to Parquet via ADBC

## WRDS to Parquet

Functions for creating Parquet data from WRDS.

- [`check_data()`](https://iangow.github.io/db2pqr/reference/check_data.md)
  [`fetch_data()`](https://iangow.github.io/db2pqr/reference/check_data.md)
  [`update_data()`](https://iangow.github.io/db2pqr/reference/check_data.md)
  : Check, fetch or update a project's WRDS tables
- [`wrds_fetch_pq()`](https://iangow.github.io/db2pqr/reference/wrds_fetch_pq.md)
  : Download only missing WRDS tables
- [`wrds_update_pq()`](https://iangow.github.io/db2pqr/reference/wrds_update_pq.md)
  : Export a WRDS table to Parquet, skipping if already up to date
- [`wrds_schema_to_pq()`](https://iangow.github.io/db2pqr/reference/wrds_schema_to_pq.md)
  : Export all tables in a WRDS schema to Parquet
- [`wrds_sql_to_pq()`](https://iangow.github.io/db2pqr/reference/wrds_sql_to_pq.md)
  : Export a WRDS SQL query to Parquet
- [`wrds_get_tables()`](https://iangow.github.io/db2pqr/reference/wrds_get_tables.md)
  : List WRDS relations in a schema

## WRDS authentication and configuration

- [`wrds_doctor()`](https://iangow.github.io/db2pqr/reference/wrds_doctor.md)
  : Inspect local WRDS settings without connecting
- [`wrds_get_username()`](https://iangow.github.io/db2pqr/reference/wrds_get_username.md)
  : Resolve a WRDS username
- [`wrds_conninfo()`](https://iangow.github.io/db2pqr/reference/wrds_conninfo.md)
  : Build WRDS PostgreSQL connection information
- [`wrds_connect_dbi()`](https://iangow.github.io/db2pqr/reference/wrds_connect_dbi.md)
  : Connect to WRDS PostgreSQL with DBI
- [`wrds_check_credentials()`](https://iangow.github.io/db2pqr/reference/wrds_check_credentials.md)
  : Check WRDS PostgreSQL credentials
- [`wrds_credentials_available()`](https://iangow.github.io/db2pqr/reference/wrds_credentials_available.md)
  : Check whether WRDS credentials are available

## Parquet file utilities

Some useful functions for managing Parquet data repositories.

- [`pq_data_dir()`](https://iangow.github.io/db2pqr/reference/pq_data_dir.md)
  : Resolve the Parquet data repository directory
- [`pq_data_dir_info()`](https://iangow.github.io/db2pqr/reference/pq_data_dir_info.md)
  : Inspect the data directory without prompting
- [`pq_check()`](https://iangow.github.io/db2pqr/reference/pq_check.md)
  [`pq_inventory()`](https://iangow.github.io/db2pqr/reference/pq_check.md)
  : Inspect local Parquet files without connecting to a database
- [`pq_last_modified()`](https://iangow.github.io/db2pqr/reference/pq_last_modified.md)
  : Get last-modified metadata for Parquet data files
- [`pq_archive()`](https://iangow.github.io/db2pqr/reference/pq_archive.md)
  : Archive a Parquet file into the archive subdirectory
- [`pq_restore()`](https://iangow.github.io/db2pqr/reference/pq_restore.md)
  : Restore an archived Parquet file to the active schema directory
- [`pq_remove()`](https://iangow.github.io/db2pqr/reference/pq_remove.md)
  : Remove a Parquet file from active or archive storage

## ADBC development helpers

ADBC support is experimental, as ABDC drivers are still early in their
development.

- [`adbc_diagnostics()`](https://iangow.github.io/db2pqr/reference/adbc_diagnostics.md)
  : Report optional ADBC dependency status

- [`con_to_adbi()`](https://iangow.github.io/db2pqr/reference/con_to_adbi.md)
  :

  Create an ADBC PostgreSQL connection from an `RPostgres` connection

- [`tbl_to_pq_debug()`](https://iangow.github.io/db2pqr/reference/tbl_to_pq_debug.md)
  :

  Debug the ADBC chunk fetch path for a lazy `dbplyr` table
