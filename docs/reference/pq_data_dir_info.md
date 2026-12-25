# Inspect the data directory without prompting

Uses the same precedence as `pq_data_dir(prompt = FALSE)`. R reads
`.Renviron` at startup. This function only inspects the current session.
It never creates a directory or changes settings.

## Usage

``` r
pq_data_dir_info(data_dir = NULL)
```

## Arguments

- data_dir:

  Optional root of the Parquet repository.

## Value

A one-row tibble with the absolute `data_dir`, its `source`
(`"argument"`, `"DATA_DIR"` or `"cwd"`), and whether the directory
`exists`.

## Examples

``` r
pq_data_dir_info(tempdir())
```
