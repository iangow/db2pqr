# Download only missing WRDS tables

Checks local files first with
[`pq_check()`](https://iangow.github.io/db2pqr/reference/pq_check.md).
Existing files, including unreadable ones, are left alone. For a
deliberate refresh of an existing file, use
[`wrds_update_pq()`](https://iangow.github.io/db2pqr/reference/wrds_update_pq.md).
A dry run or a request with no missing files needs no credentials and
makes no connection.

## Usage

``` r
wrds_fetch_pq(
  tables,
  data_dir = NULL,
  dry_run = FALSE,
  wrds_id = NULL,
  col_types = NULL,
  chunk_size = NULL
)
```

## Arguments

- tables:

  Character vector of names such as `c("crsp.dsi", "comp.funda")`. Use
  [`character()`](https://rdrr.io/r/base/character.html) when no tables
  are required.

- data_dir:

  Repository root. Set `DATA_DIR` or supply a path explicitly before
  downloading. Dry runs can preview paths in the working directory.

- dry_run:

  If `TRUE`, show which files would be downloaded without connecting to
  WRDS or creating files.

- wrds_id:

  Optional WRDS username override.

- col_types:

  Named list of type overrides as in
  [`wrds_update_pq()`](https://iangow.github.io/db2pqr/reference/wrds_update_pq.md).
  Supply this only when requesting a single table.

- chunk_size:

  DBI fetch size in rows or a byte target such as `"64 MiB"` (the
  default). Each table is sized separately. See
  [`db_to_pq()`](https://iangow.github.io/db2pqr/reference/db_to_pq.md).

## Value

A tibble with `schema`, `table`, `status` and `path`. Status is
`"present"`, `"unreadable"`, `"planned"` (dry run) or `"downloaded"`.

## Details

Downloads use a single DBI connection without prompting or saving
credentials. Configure access first with
[`wrds_check_credentials()`](https://iangow.github.io/db2pqr/reference/wrds_check_credentials.md).
If a transfer fails, the function stops. Rerun it to fetch the remaining
files. Downloads use a temporary file in the destination directory.
Avoid running an update and a fetch for the same table at the same time.

## Examples

``` r
wrds_fetch_pq(c("crsp.dsi", "comp.funda"), data_dir = tempfile(), dry_run = TRUE)
```
