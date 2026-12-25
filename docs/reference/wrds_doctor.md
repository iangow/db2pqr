# Inspect local WRDS settings without connecting

Checks for a username supplied directly or through `WRDS_ID` or
`WRDS_USER`, a matching PostgreSQL password file entry and a password in
`WRDS_PASSWORD` or `PGPASSWORD`. Does not query the keyring, prompt,
modify credentials or display WRDS usernames or passwords. Use
[`wrds_check_credentials()`](https://iangow.github.io/db2pqr/reference/wrds_check_credentials.md)
for a live login test.

## Usage

``` r
wrds_doctor(data_dir = NULL, wrds_id = NULL, passfile = NULL)
```

## Arguments

- data_dir:

  Optional root of the Parquet repository.

- wrds_id:

  Optional WRDS username override.

- passfile:

  PostgreSQL password-file path. Defaults to `PGPASSFILE` when set,
  otherwise the platform default password-file path.

## Value

The one-row tibble from
[`pq_data_dir_info()`](https://iangow.github.io/db2pqr/reference/pq_data_dir_info.md)
with logical columns `wrds_id_set`, `wrds_pgpass_entry` and
`wrds_password_set`. The entry flag is `NA` if a password file exists
but cannot be read.

## Examples

``` r
wrds_doctor(data_dir = tempdir(), passfile = tempfile())
```
