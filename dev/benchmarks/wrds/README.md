# WRDS exports in R and Python

On 21 December 2026, Python with DuckDB had the lowest median wall time on the wide Compustat sample.
R with ADBC and the built-in resolver was fastest on the long CRSP sample.
For R users with limited RAM, DBI with smaller chunks worked particularly well on Compustat.

For the R comparison of the default and larger ADBC batches, see the [batch size experiment](batch-sizes.md).

## End-to-end results

Each row shows medians of three fresh processes.
Wall time covers launch through exit, including imports, authentication, metadata, transfer, conversion, Parquet writing and cleanup.
Call time covers just `wrds_update_pq()`, including connections opened inside it.
Peak RSS is the high-water mark of the client process, including native libraries.
All runs were serial. See [individual results in execution order](runs.csv) for variation, CPU time, file sizes and row groups.

| All columns | Client and path | Wall (s) | Call (s) | Peak RSS (MiB) |
|---|---|---:|---:|---:|
| comp.funda | R DBI, 100,000 rows | 7.731 | 7.603 | 1,781 |
| | R DBI, 5,000 rows | 6.836 | 6.742 | 548 |
| | R ADBC, built-in | 7.811 | 5.873 | 744 |
| | Python DuckDB | 5.394 | 5.342 | 591 |
| | Python ADBC, built-in | 5.515 | 5.409 | 686 |
| crsp.dsf | R DBI, 100,000 rows | 10.294 | 10.188 | 446 |
| | R ADBC, built-in | 8.179 | 8.079 | 766 |
| | Python DuckDB | 8.887 | 8.814 | 490 |
| | Python ADBC, built-in | 9.255 | 9.108 | 611 |

- **Wide sample.** The default R DBI chunk held the entire extract. Setting `chunk_size = 5000L` cut peak RSS by 69% and wall time by 12%, with a 12.5% larger Parquet file. R ADBC had the shortest R call time. About 1.94 seconds fell outside the call in each R ADBC process on this table.
- **Long sample.** R ADBC took 21% less wall time than R DBI and used 72% more peak RAM. Python DuckDB used about 490 MiB and was 0.71 seconds slower than R ADBC.
- **Uncertainty.** These are two slices on one machine and network. The first Python ADBC run on CRSP took 14.675 seconds, followed by 9.255 and 9.139. Runs include normal server and network variability. Small differences provide little evidence about relative speed on full tables.

## What skipping type discovery changes

The same PostgreSQL ADBC 1.13.0 shared library served both clients.
The [built-in resolver](https://arrow.apache.org/adbc/current/driver/postgresql.html#resolving-composite-and-user-defined-types) skips initial database-wide type discovery.
The two WRDS views used only built-in types. Composite and user-defined types need catalog discovery.
The package still reads column definitions and decimal precision. Python's table export also counts the filtered rows.
Fresh processes prevent reuse of Python's cached ADBC database handle.

| Table | Client | Catalog connect (s) | Built-in connect (s) | Catalog wall (s) | Catalog peak RSS (MiB) |
|---|---|---:|---:|---:|---:|
| comp.funda | R | 14.356 | 0.447 | 21.857 | 1,959 |
| comp.funda | Python | 16.686 | 0.412 | 21.806 | 1,901 |
| crsp.dsf | R | 14.824 | 0.444 | 23.054 | 1,963 |
| crsp.dsf | Python | 14.414 | 0.422 | 23.010 | 1,810 |

Catalog controls ran once per table and client. Built-in connection times are medians of three.
Connection times cover the ADBC connector only. Other authentication and metadata calls remain in the export times.
R sets `DB2PQ_ADBC_POSTGRES_TYPE_RESOLVER_MODE=builtin` before connecting.
The first two rounds set the same database option in the R worker directly. The third exercised the new package setting.
Python 0.4.1 lacks a resolver argument, so [the worker](worker.py) supplies `db_kwargs` at database creation only in that process.
The quality checks and export code are identical for both resolver modes.

## Samples and checks

- `comp.funda` had 41,427 rows, 949 columns and 904 decimals for `datadate` in 2022–23. The WRDS source date was 2026-12-21.
- `crsp.dsf` had 2,353,845 rows, 20 columns and nine decimals for `date` in 2023. The WRDS source date was 2025-02-08.
- Both date predicates had index scans in PostgreSQL's `EXPLAIN`. We used all columns, `force = TRUE`, `numeric_mode = "decimal"` and separate destinations. The explicit decimal mode matters because Python ADBC otherwise defaults to text. Each package retained its own batching and Snappy writer. The smaller DBI chunk was an additional test on Compustat.
- [Verification](verify.py) compared all 31 files outside the timed processes. It established unique keys on the DBI references, sorted by those keys and compared every value and null, column order, decimal precision and scale, and source metadata. There were zero differences after allowing for integer width, decimal storage width and Arrow string offsets. R DBI widened small integers to 32 bits, R used 64-bit storage for eligible decimals, and DuckDB used large strings. The files have different physical schemas.
- Independent WRDS queries confirmed both row counts, date ranges and the non-null counts and exact sums of `at`, `sale`, `ni`, `ret`, `prc` and `vol`.

## Reproduction

The host was an arm64 Mac with 24 GiB of memory. R 4.6.1 used `db2pqr` at `ab12813` plus the resolver change, Arrow 25.0.1, RPostgres 1.4.10, adbi 0.1.3, adbcdrivermanager 0.24.0.3 and nanoarrow 0.9.0.
Python 3.11.11 used `db2pq` 0.4.1 at `9f217cf`, DuckDB 1.5.0, PyArrow 23.0.1, psycopg 3.3.3 and ADBC driver and manager 1.13.0.
The runner uses Unix `wait4` and accounts for the different RSS units on macOS and Linux.

Run from the root of this R repository with the R dependencies installed, a working WRDS password file and `WRDS_ID` set in the shell.
The example uses an isolated R library and the sibling Python checkout's existing environment.
It installs only the ADBC wheels in a temporary directory.
A full replay sends 31 exports to WRDS and writes about 1.8 GiB locally.
Keep the output private and outside any active Parquet library.

```sh
work=$(mktemp -d)
export R_LIBS_USER="$work/rlib"
mkdir "$R_LIBS_USER"
R CMD INSTALL --library="$R_LIBS_USER" .
python_bin="$(cd ../db2pq && pwd)/.venv/bin/python"
uv pip install --python "$python_bin" --target "$work/driver" --no-deps \
    adbc-driver-postgresql==1.13.0 adbc-driver-manager==1.13.0
export PYTHONPATH="$work/driver:$(cd ../db2pq && pwd)"
bench=dev/benchmarks/wrds
"$python_bin" "$bench/run.py" "$work/results" replay
"$python_bin" "$bench/verify.py" "$work/results" --wrds
```

Omit `--wrds` for offline comparisons. For a shorter comparison, replace `replay` with labels such as `1.funda.r-dbi 1.funda.r-builtin 1.funda.py-duckdb 1.funda.py-builtin` and use offline verification.
The runner requires a new output directory. Each export has its own subdirectory.
The [ADBC vignette](../../../vignettes/adbc.qmd) explains how to select a driver in an ordinary R session.
