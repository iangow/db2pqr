# Export all tables in a WRDS schema to Parquet

Iterates over tables in a WRDS PostgreSQL schema and calls
[`wrds_update_pq`](https://iangow.github.io/db2pqr/reference/wrds_update_pq.md)
for each table.

## Usage

``` r
wrds_schema_to_pq(
  schema,
  data_dir = NULL,
  force = FALSE,
  tables = NULL,
  views = FALSE,
  chunk_size = NULL,
  wrds_id = NULL,
  transfer_method = c("dbi", "adbc"),
  numeric_mode = c("decimal", "float64", "text", "raw"),
  ...
)
```

## Arguments

- schema:

  WRDS schema name.

- data_dir:

  Root directory of the local Parquet data repository.

- force:

  If `TRUE`, re-download tables even if local files appear current.

- tables:

  Optional subset of table names to process.

- views:

  If `TRUE`, include views as well as base tables.

- chunk_size:

  A positive row count or a byte target such as `"64 MiB"`. With `NULL`,
  DBI targets `64 MiB` of R data per fetch and ADBC uses the PostgreSQL
  driver's default batch hint (16 MiB in driver 1.13). For byte targets
  DBI measures the first 1,024 rows, writes them, then fetches up to
  100,000 rows at a time. ADBC passes an explicit byte target to the
  driver. Supported units are B, KiB, MiB, GiB, KB, MB and GB. Byte
  targets do not limit total memory. A row count sets the DBI fetch size
  and the maximum Parquet row group size. For ADBC a row count only sets
  the row group limit (250,000 rows by default).

- wrds_id:

  Optional WRDS username override.

- transfer_method:

  Transfer backend passed to
  [`wrds_update_pq`](https://iangow.github.io/db2pqr/reference/wrds_update_pq.md).

- numeric_mode:

  Numeric handling mode passed to
  [`wrds_update_pq`](https://iangow.github.io/db2pqr/reference/wrds_update_pq.md).

- ...:

  Additional arguments passed to
  [`wrds_update_pq`](https://iangow.github.io/db2pqr/reference/wrds_update_pq.md).

## Value

Invisibly returns a named list of output paths or `NULL` values for
skipped/failed tables.

## Examples

``` r
if (wrds_credentials_available(prompt = FALSE)) {
  wrds_schema_to_pq("crsp", data_dir = "~/pq_data")

  # Process a specific subset of tables
  wrds_schema_to_pq("crsp", data_dir = "~/pq_data",
                    tables = c("dsi", "dsf"))
}
```
