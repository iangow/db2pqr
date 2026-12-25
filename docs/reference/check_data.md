# Check, fetch or update a project's WRDS tables

Select inputs by exact keys in a TOML manifest. `check_data()` inspects
local Parquet files offline. `fetch_data()` downloads missing tables
only. `update_data()` checks WRDS for newer versions of existing tables
and fetches missing ones. All three functions leave unreadable files
alone.

## Usage

``` r
check_data(dataset = NULL, data_dir = Sys.getenv("DATA_DIR"),
  manifest = "data_manifest.toml", section = "datasets")

fetch_data(dataset = NULL, dry_run = FALSE, data_dir = Sys.getenv("DATA_DIR"),
  manifest = "data_manifest.toml", wrds_id = NULL, section = "datasets")

update_data(dataset = NULL, archive = FALSE, dry_run = FALSE,
  data_dir = Sys.getenv("DATA_DIR"), manifest = "data_manifest.toml",
  wrds_id = NULL, section = "datasets")
```

## Arguments

- dataset:

  Character vector of exact keys in the manifest's selection section.
  Omit to select all keys, or all download groups in a minimal manifest
  with no selection section. Filenames and suffixes are not transformed.

- data_dir:

  Root of the Parquet repository. Defaults to `DATA_DIR`. A nonempty
  path is required when the selection contains WRDS tables.

- manifest:

  Path to the project's TOML manifest.

- section:

  Selection section in the manifest, default `"datasets"`. For example,
  use `"chapters"` with an existing book manifest.

- dry_run:

  If `TRUE`, preview without contacting WRDS or writing files. An update
  preview cannot establish whether existing files are current.

- wrds_id:

  Optional WRDS username. Configure credentials locally with
  [`wrds_check_credentials()`](https://iangow.github.io/db2pqr/reference/wrds_check_credentials.md)
  before downloading.

- archive:

  If `TRUE`, archive replaced files as in
  [`wrds_update_pq()`](https://iangow.github.io/db2pqr/reference/wrds_update_pq.md).

## Value

A tibble with columns `schema`, `table`, `status` and `path`, in
manifest download order. Checks and completed updates report `present`,
`missing` or `unreadable`. Fetches report `downloaded` for new files.
Fetch previews mark missing files `planned`; update previews mark all
readable or missing files `planned`. Empty selections return zero rows.

## Details

A minimal manifest needs only `[[wrds]]` groups with `tables` arrays.
Omit `dataset` and keep the default `section = "datasets"` to select
every download group without requiring a chapter or dataset section.
Named selections and `[helpers]` are optional; nonempty helper entries
require matching keys in the selection section.

The selection section maps keys to arrays of `schema.table` names.
Optional `[helpers]` entries add tables for those same keys. Each
`[[wrds]]` group lists `tables` in download order. Tables are
deduplicated across selected keys. A single-table group may specify
`options = ["--col-type", "column=int32"]`. Only column type options are
supported; the manifest cannot supply executable commands. Every table
in the selection and helper sections must have a unique download
definition.

Empty selections need no data directory or credentials. Checks and
previews are offline; a readable footer does not establish completeness
or freshness. These functions cover WRDS tables only, not other project
inputs.

## Examples

``` r
manifest <- tempfile(fileext = ".toml")
writeLines(c('[[wrds]]', 'tables = ["comp.funda", "crsp.dsi"]'), manifest)
fetch_data(manifest = manifest, data_dir = tempfile(), dry_run = TRUE)
# Optionally add named selections.
writeLines(c('[[wrds]]', 'tables = ["comp.funda", "crsp.dsi"]',
             '[datasets]', 'analysis = ["comp.funda"]', 'intro = []',
             '[helpers]', 'analysis = ["crsp.dsi"]'), manifest)
check_data("intro", manifest = manifest)
fetch_data("analysis", manifest = manifest, data_dir = tempfile(), dry_run = TRUE)
unlink(manifest)
```
