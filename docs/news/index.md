# Changelog

## db2pq (development version)

- Minimal manifests can contain only `[[wrds]]` download groups. Omit
  the dataset to check, fetch or update every listed table, matching the
  Python API. Named selection sections and helper tables retain their
  existing behavior.

- Release coordination: development `farr` 1.2.0.9000 requires
  development `db2pq` \>= 0.0.5.9001, which is not yet on CRAN. For the
  planned early-2027 updates, release `db2pq` first and wait for its
  Windows binaries before releasing the dependent `farr`. The older
  `farr` 1.2.0 source at `7da3adb` remains compatible with CRAN `db2pq`
  0.0.5 and the newer `db2pq` API.

- [`check_data()`](https://iangow.github.io/db2pqr/reference/check_data.md),
  [`fetch_data()`](https://iangow.github.io/db2pqr/reference/check_data.md)
  and
  [`update_data()`](https://iangow.github.io/db2pqr/reference/check_data.md)
  select project WRDS inputs from a TOML manifest. They accept exact
  dataset keys, support custom selection sections, and offer offline
  checks and previews. `RcppTOML` is now required.

- `chunk_size` accepts byte targets such as `"64 MiB"` as well as row
  counts. DBI now estimates the fetch size from the first 1,024 rows and
  targets 64 MiB by default. ADBC uses the driver’s default fetch hint
  (16 MiB in PostgreSQL driver 1.13) unless given an explicit byte
  target. ADBC exports now share the WRDS default of 250,000 rows per
  Parquet row group. Numeric overrides retain their previous meaning.

- [`wrds_fetch_pq()`](https://iangow.github.io/db2pqr/reference/wrds_fetch_pq.md)
  accepts `chunk_size` for missing-table downloads.

- With PostgreSQL ADBC driver 1.13 or later, set
  `DB2PQ_ADBC_POSTGRES_TYPE_RESOLVER_MODE=builtin` to skip catalog
  discovery for queries that use only built-in types.

## db2pq 0.0.5

CRAN release: 2026-12-20

- [`pq_check()`](https://iangow.github.io/db2pqr/reference/pq_check.md)
  and
  [`pq_inventory()`](https://iangow.github.io/db2pqr/reference/pq_check.md)
  inspect local Parquet footers and report file status, dimensions, size
  and source metadata.
- [`pq_data_dir_info()`](https://iangow.github.io/db2pqr/reference/pq_data_dir_info.md)
  and
  [`wrds_doctor()`](https://iangow.github.io/db2pqr/reference/wrds_doctor.md)
  report local settings offline.
- [`wrds_fetch_pq()`](https://iangow.github.io/db2pqr/reference/wrds_fetch_pq.md)
  downloads missing tables only. Use `dry_run = TRUE` to preview the
  destinations without connecting to WRDS.
- DBI and Arrow transfers now check the completed file and row count
  before replacing active data. WRDS updates defer archiving until the
  transfer succeeds. Repeated archives with the same source date keep
  each version.

## db2pq 0.0.4

CRAN release: 2026-06-02

- Added first-class WRDS credential helpers:
  [`wrds_get_username()`](https://iangow.github.io/db2pqr/reference/wrds_get_username.md),
  [`wrds_conninfo()`](https://iangow.github.io/db2pqr/reference/wrds_conninfo.md),
  and
  [`wrds_check_credentials()`](https://iangow.github.io/db2pqr/reference/wrds_check_credentials.md).
- Added Parquet-first public helpers for schema/table listing and WRDS
  SQL exports:
  [`db_schema_tables()`](https://iangow.github.io/db2pqr/reference/db_schema_tables.md),
  [`wrds_get_tables()`](https://iangow.github.io/db2pqr/reference/wrds_get_tables.md),
  [`db_schema_to_pq()`](https://iangow.github.io/db2pqr/reference/db_schema_to_pq.md),
  and
  [`wrds_sql_to_pq()`](https://iangow.github.io/db2pqr/reference/wrds_sql_to_pq.md).
- Added
  [`pq_data_dir()`](https://iangow.github.io/db2pqr/reference/pq_data_dir.md)
  to inspect or resolve the default Parquet repository directory.
- Added `rename` support to
  [`db_to_pq()`](https://iangow.github.io/db2pqr/reference/db_to_pq.md)
  and
  [`wrds_update_pq()`](https://iangow.github.io/db2pqr/reference/wrds_update_pq.md).
- Added `pkgdown` site configuration and workflow-oriented vignettes.
- Added ADBC diagnostics and clearer SSL-related error messages for the
  optional ADBC PostgreSQL path.
