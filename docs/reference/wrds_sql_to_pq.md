# Export a WRDS SQL query to Parquet

Runs SQL against WRDS PostgreSQL and writes the result to a Parquet file
using the same DBI or ADBC transfer paths as
[`wrds_update_pq`](https://iangow.github.io/db2pqr/reference/wrds_update_pq.md).

## Usage

``` r
wrds_sql_to_pq(
  sql,
  table_name,
  schema,
  wrds_id = NULL,
  data_dir = NULL,
  out_file = NULL,
  modified = NULL,
  alt_table_name = NULL,
  chunk_size = NULL,
  transfer_method = c("dbi", "adbc"),
  archive = FALSE,
  archive_dir = "archive",
  col_types = NULL
)
```

## Arguments

- sql:

  SQL query to execute against WRDS PostgreSQL.

- table_name:

  Logical table name used for the output basename.

- schema:

  Logical schema name used for the output directory.

- wrds_id:

  Optional WRDS username override.

- data_dir:

  Root directory of the local Parquet data repository.

- out_file:

  Optional full output path.

- modified:

  Optional last-modified metadata string to embed.

- alt_table_name:

  Optional output basename when `out_file` is omitted.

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

- transfer_method:

  Transfer backend: `"dbi"` or `"adbc"`.

- archive:

  Whether an existing output file should be archived before replacement.

- archive_dir:

  Archive directory name.

- col_types:

  Optional named list of Arrow output type overrides.

## Value

Invisibly returns the output file path.

## Examples

``` r
if (wrds_credentials_available(prompt = FALSE)) {
  wrds_sql_to_pq(
    "SELECT * FROM crsp.dsi WHERE date >= '2020-01-01'",
    table_name = "dsi_recent", schema = "crsp",
    data_dir = "~/pq_data"
  )
}
```
