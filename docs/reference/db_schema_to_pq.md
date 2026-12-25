# Export all tables in a PostgreSQL schema to Parquet

Export all tables in a PostgreSQL schema to Parquet

## Usage

``` r
db_schema_to_pq(
  schema,
  data_dir = NULL,
  force = FALSE,
  tables = NULL,
  chunk_size = NULL,
  transfer_method = c("dbi", "adbc"),
  numeric_mode = c("decimal", "float64", "text", "raw"),
  archive = FALSE,
  archive_dir = "archive",
  con = NULL,
  ...
)
```

## Arguments

- schema:

  PostgreSQL schema name.

- data_dir:

  Root directory of the local Parquet data repository.

- force:

  If `FALSE`, existing output files are skipped.

- tables:

  Optional subset of table names to export.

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

  Transfer backend passed to
  [`db_to_pq`](https://iangow.github.io/db2pqr/reference/db_to_pq.md).

- numeric_mode:

  Numeric handling mode passed to
  [`db_to_pq`](https://iangow.github.io/db2pqr/reference/db_to_pq.md).

- archive:

  Whether existing output files should be archived before replacement.

- archive_dir:

  Archive directory name.

- con:

  Optional existing DBI connection.

- ...:

  Additional arguments passed to
  [`db_to_pq`](https://iangow.github.io/db2pqr/reference/db_to_pq.md).

## Value

Invisibly returns a named list of output paths.

## Examples

``` r
if (FALSE) { # \dontrun{
# Requires a PostgreSQL connection with the target schema
db_schema_to_pq("crsp", data_dir = "~/pq_data")
} # }
```
