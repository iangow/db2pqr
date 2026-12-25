# Inspect local Parquet files without connecting to a database

`pq_check()` checks the requested tables in order, once per distinct
name. `pq_inventory()` lists active files immediately inside each schema
directory. Neither function prompts, creates files or checks for newer
versions. A readable footer gives the recorded dimensions. It cannot
establish that every data page is intact or that a download includes the
full source table.

## Usage

``` r
pq_check(tables, data_dir = NULL)

pq_inventory(schema = NULL, data_dir = NULL)
```

## Arguments

- tables:

  Character vector of names such as `c("crsp.dsi", "comp.funda")`. Use
  [`character()`](https://rdrr.io/r/base/character.html) when no tables
  are required.

- data_dir:

  Root directory. Defaults to `DATA_DIR`, then the working directory.
  See
  [`pq_data_dir_info()`](https://iangow.github.io/db2pqr/reference/pq_data_dir_info.md).

- schema:

  Optional schema to list, for example `"crsp"`.

## Value

A tibble with `schema`, `table`, `status` (`"present"`, `"missing"` or
`"unreadable"`), `path`, `size_bytes`, `n_rows`, `n_columns`, the raw
`last_modified` string and any `error`. Unavailable metadata is `NA`.

## Examples

``` r
root <- tempfile()
pq_check(c("crsp.dsi", "comp.funda"), data_dir = root)
pq_inventory("crsp", data_dir = root)
```
