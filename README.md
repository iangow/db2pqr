# db2pq: export PostgreSQL and WRDS data to Parquet

`db2pq` is an R package for moving data from PostgreSQL into Apache Parquet files.
It is designed for both general PostgreSQL sources and the WRDS PostgreSQL service.

## What it does

- Export a single PostgreSQL table to Parquet.
- Export all tables in a PostgreSQL schema to Parquet.
- Update WRDS Parquet files only when the source table is newer.
- Read and manage `last_modified` metadata embedded in Parquet files.
- Archive and restore historical versions of Parquet files.

## Installation

```r
# install.packages("pak")
pak::pak("iangow/db2pqr")
```

## Quickstart

### Check local files and download missing tables

Set `DATA_DIR` to the folder that contains your schema folders.
If you already have a repository, keep using it.
For a new repository in the current project, you can use
`Sys.setenv(DATA_DIR = "./data")` for this R session.

```r
library(db2pq)

tables <- c("crsp.dsi", "comp.funda")
pq_data_dir_info()
pq_check(tables)
wrds_fetch_pq(tables, dry_run = TRUE)
```

These calls work offline. A file with a readable Parquet footer is
`present` even if it has no recorded source date.
If files are missing, check the folder before downloading them.
`pq_inventory("crsp")` lists the local CRSP tables and their dimensions.

`wrds_doctor()` checks local settings. To test your login or set up
credentials interactively, run `wrds_check_credentials()` in the R console.
Then fetch the missing tables and check again.

```r
wrds_fetch_pq(tables)
pq_check(tables)
```

A repeat fetch leaves existing files alone, including any marked
`unreadable`. Inspect those files separately.
Use `wrds_update_pq("dsi", "crsp", archive = TRUE)` to check for a newer
version of `crsp.dsi` and keep the previous file when replacing it.

### Update a WRDS table

You can pass a WRDS username directly for a first call:

```r
library(db2pq)

wrds_update_pq("dsi", "crsp", wrds_id = "your_wrds_id")
```

For repeated use, configure the WRDS username and PostgreSQL password outside
the call. The [authentication
article](https://iangow.github.io/db2pqr/articles/authentication.html)
documents the `WRDS_ID`, `.pgpass`, and `wrds::wrds_set_credentials()` paths.
The remaining WRDS examples assume that setup is in place.

### Force a re-download

```r
wrds_update_pq("dsi", "crsp", force = TRUE)
```

### Use SAS metadata to check for updates

```r
wrds_update_pq("dsi", "crsp", use_sas = TRUE)
```

SSH setup is only needed for this SAS metadata path. See the
[WRDS SSH setup article](https://iangow.github.io/db2pqr/articles/wrds-ssh.html)
for the key-based setup used by that option.

### Update all tables in a schema

```r
wrds_schema_to_pq("crsp")
```

### Export a custom WRDS SQL query

```r
wrds_sql_to_pq(
  "SELECT permno, date, ret FROM crsp.dsf WHERE date >= '2024-01-01'",
  table_name = "dsf_recent",
  schema = "crsp"
)
```

### Export a local PostgreSQL table

```r
db_to_pq(
  table_name = "company",
  schema = "comp",
  keep = c("gvkey", "conm"),
  rename = c(conm = "company_name")
)
```

### Check when local Parquet files were last updated

```r
pq_last_modified(schema = "crsp")
```

## Choosing a chunk size

DBI targets 64 MiB of R data per fetch. It measures the first 1,024 rows
of the query result, writes them, and uses that estimate for the remaining
fetches, up to 100,000 rows each. The estimate can be less accurate if
later rows are wider. Peak RAM also includes conversion and writing.

ADBC uses the PostgreSQL driver's batch size hint (16 MiB by default in
driver 1.13). A larger hint can improve throughput on wide tables.

```r
wrds_update_pq("funda", "comp", chunk_size = "32 MiB")
wrds_update_pq("funda", "comp", transfer_method = "adbc", chunk_size = "64 MiB")
```

For either backend, a number such as `chunk_size = 5000L` sets the maximum
rows per Parquet row group. It also sets the DBI fetch size. ADBC still
fetches batches of the size chosen by the driver.

## ADBC backend

The stable default transfer path uses DBI/RPostgres. The optional ADBC path can
be selected with `transfer_method = "adbc"` when `adbi` and a PostgreSQL ADBC
driver are installed:

```r
adbc_diagnostics()
wrds_update_pq("dsi", "crsp", transfer_method = "adbc")
```

If ADBC reports an SSL/libpq error, use `transfer_method = "dbi"` or install a
current SSL-capable `adbcpostgresql` build.

For tables that use only built-in PostgreSQL types, driver 1.13 or later
can skip the initial scan of the PostgreSQL type catalog. Set
`DB2PQ_ADBC_POSTGRES_TYPE_RESOLVER_MODE=builtin` before connecting.
Leave this unset for composite or user-defined types.
See the [ADBC vignette](vignettes/adbc.qmd) for driver selection.

## Parquet layout

Files are organized as:

```
<DATA_DIR>/<schema>/<table>.parquet
```

For example:

```
~/pq_data/crsp/dsi.parquet
```

The `DATA_DIR` environment variable sets the root directory. It can also be
passed directly as `data_dir` to any function.

When `archive = TRUE`, replaced files are moved to:

```
<DATA_DIR>/<schema>/archive/<table>_<timestamp>.parquet
```

## License

MIT License. See `LICENSE.md`.

## Project manifests

A minimal `data_manifest.toml` needs no chapter or dataset section:

```toml
[[wrds]]
tables = ["comp.funda", "crsp.dsi"]
```

```r
db2pq::check_data(data_dir = "./data")
db2pq::fetch_data(data_dir = "./data", dry_run = TRUE)
```

Omitting the dataset selects all download groups in their declared order.
Checks and previews are offline; they do not create files or contact WRDS.
After checking the destination and configuring access, use
`fetch_data(data_dir = "./data")` to download missing files. For a deliberate
refresh, use `update_data(data_dir = "./data", archive = TRUE)`.
Existing unreadable files are left unchanged. A readable footer does not prove
completeness or freshness.

For optional named selections, add `[datasets]` and, if needed, `[helpers]`.
Use `section = "chapters"` with a book manifest. Explicit selections require
their section to exist; filenames and suffixes are not transformed.
Minimal manifests require the development version of `db2pq` (>= 0.0.5.9002).
