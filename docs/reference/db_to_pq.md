# Export a PostgreSQL table to Parquet

Exports a table from PostgreSQL to a Parquet file, with optional row
filtering, column filtering, column renaming, Arrow type overrides, and
timestamp normalization.

## Usage

``` r
db_to_pq(
  table_name,
  schema,
  host = Sys.getenv("PGHOST", "localhost"),
  database = Sys.getenv("PGDATABASE", unset = Sys.getenv("PGUSER")),
  user = Sys.getenv("PGUSER", Sys.info()[["user"]]),
  password = Sys.getenv("PGPASSWORD", ""),
  port = as.integer(Sys.getenv("PGPORT", 5432)),
  data_dir = NULL,
  out_file = NULL,
  where = NULL,
  obs = NULL,
  keep = NULL,
  drop = NULL,
  rename = NULL,
  alt_table_name = NULL,
  chunk_size = NULL,
  transfer_method = c("dbi", "adbc"),
  numeric_mode = c("decimal", "float64", "text", "raw"),
  con = NULL,
  metadata = NULL,
  use_comment = TRUE,
  col_types = NULL,
  tz = NULL
)
```

## Arguments

- table_name:

  Name of the source PostgreSQL table.

- schema:

  Name of the source PostgreSQL schema.

- host, database, user, password, port:

  PostgreSQL connection parameters used when `con` is not supplied.

- data_dir:

  Root directory of the local Parquet data repository. Defaults to the
  `DATA_DIR` environment variable, with interactive setup when needed.

- out_file:

  Optional full output path. Overrides `data_dir`, `schema`, and
  `table_name`.

- where:

  Optional SQL `WHERE` clause without the `WHERE` keyword.

- obs:

  Optional integer row limit.

- keep, drop:

  Optional character vectors of regex patterns used to select source
  columns. `drop` is applied before `keep`.

- rename:

  Optional named character vector or list mapping source column names to
  output column names, e.g. `c(conm = "company_name")`.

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

  Transfer backend: `"dbi"` for the stable DBI path or `"adbc"` for the
  optional Arrow/ADBC path.

- numeric_mode:

  Numeric handling mode for PostgreSQL `numeric` columns. The default
  `"decimal"` transfers them as text and writes bounded `numeric(p, s)`
  columns as Arrow decimal Parquet columns. `"float64"` casts them to
  `DOUBLE PRECISION` before transfer. `"text"` transfers them as text
  without recreating decimal types. `"raw"` keeps the backend default.

- con:

  Optional existing DBI connection.

- metadata:

  Optional named list of Parquet schema metadata.

- use_comment:

  If `TRUE` (the default), the PostgreSQL table comment is fetched and
  stored as `last_modified` in the Parquet schema metadata. Has no
  effect when the table has no comment. A `last_modified` key already
  present in `metadata` takes precedence.

- col_types:

  Optional named list of Arrow output type overrides. Names refer to
  output column names after `rename`.

- tz:

  Time zone used to interpret `TIMESTAMP WITHOUT TIME ZONE` columns.

## Value

Invisibly returns the output file path.

## Examples

``` r
if (FALSE) { # \dontrun{
# Requires a PostgreSQL connection with the target schema and table
db_to_pq("dsi", "crsp", data_dir = "~/pq_data")

# Limit rows for a quick test
db_to_pq("dsf", "crsp", data_dir = "~/pq_data",
          obs = 1000, keep = c("permno", "date", "ret"))
} # }
```
