# Choosing a batch size for R exports from WRDS

The 64 MiB ADBC hint helped on the wide table. The driver default used less memory on both tables and finished the long table a little sooner.
I would keep the ADBC driver default for general use, offer 64 MiB for wide tables, and use a 64 MiB target for the DBI data frame.
These are recommendations based on two samples. The results below predate implementation of the new defaults.

## Results

Each entry is the median of three runs. Batch MiB measures the incoming Arrow buffers, and file MiB measures the completed Parquet file.

| Table | Fetch method | Wall (s) | R call (s) | Peak RSS (MiB) | Batch MiB | Batches | Row groups | File MiB |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| funda | ADBC default (16 MiB) | 8.575 | 6.613 | 737.0 | 16.24 | 13 | 13 | 24.93 |
| funda | ADBC 32 MiB | 6.612 | 6.387 | 859.6 | 32.48 | 7 | 7 | 23.51 |
| funda | ADBC 64 MiB | 5.918 | 5.349 | 884.4 | 64.95 | 4 | 4 | 22.60 |
| funda | DBI 64 MiB pilot | 6.647 | 6.532 | 517.5 | 23.78 | 10 | 10 | 24.23 |
| dsf | ADBC default (16 MiB) | 8.105 | 7.988 | 769.5 | 13.03 | 29 | 29 | 104.23 |
| dsf | ADBC 32 MiB | 8.152 | 8.042 | 785.6 | 26.05 | 15 | 15 | 95.02 |
| dsf | ADBC 64 MiB | 8.581 | 8.461 | 848.7 | 52.10 | 8 | 15 | 94.10 |
| dsf | DBI 64 MiB pilot | 10.242 | 10.131 | 418.6 | 14.83 | 27 | 27 | 102.65 |

- **Compustat.** Raising the ADBC hint from 16 to 64 MiB cut elapsed time by 31% and raised peak RSS by 20%. The time inside the R function fell by 19%. The rest of the wall-time difference occurred outside the call. The 64 MiB DBI estimate selected about 5,000 rows per fetch and used less memory than any ADBC run.
- **CRSP.** The 64 MiB hint used 10% more peak RAM than the driver default. It took about half a second longer. This gap is small for a network benchmark. A typical 64 MiB fetch returned 325,125 rows. The writer split each of the first seven batches at 250,000 rows and wrote the final partial batch in one group. The 32 MiB setting avoided this split and finished within 0.05 seconds of the default, with 16 MiB more peak RAM.
- **File size.** With the larger 64 MiB hint the ADBC Parquet files were about 9–10% smaller than the driver-default files. The number and size of row groups changed even though the row limit was held fixed.

## Method

The experiment used the same Mac, R packages and WRDS views as the [original comparison](README.md) on 21 December 2026.
All 949 columns of `comp.funda` for 2022–23 and all 20 columns of `crsp.dsf` for 2023 were exported with `numeric_mode = "decimal"`.
Each export called `wrds_update_pq()` in a fresh R process. We rotated the order of the two main ADBC settings and the DBI comparison over three rounds.
We ran the 32 MiB follow-up last, so its timings may also reflect changes in WRDS or network conditions.

The original runs used experimental fetch functions inside each worker process.
The [R worker](worker.R) now calls the package implementation, with [instrumentation](batches.R) to measure the batches passed to the writer.
ADBC used the built-in type resolver with the same PostgreSQL 1.13.0 driver for every trial.
With no explicit hint the driver reported 16,777,216 bytes on a local connection.
The [statement hint](https://arrow.apache.org/adbc/current/python/api/adbc_driver_postgresql.html#adbc_driver_postgresql.StatementOptions.BATCH_SIZE_HINT_BYTES) sets a target for fetching.
We kept the package's Parquet row group limit of 250,000 rows for ADBC and 100,000 for DBI.
For DBI we measured the R data frame from the first 1,024 rows with `object.size()`, wrote those rows and estimated how many subsequent rows would fit in 64 MiB, up to 100,000.
The two targets refer to different representations of the data. Neither limits peak RAM.

We measured each incoming Arrow table with `nbytes()` before decimal conversion.
The typical batch size excludes the initial DBI pilot and the last partial batch.
We measured wall time from process launch through exit, call time inside R, and peak resident memory using `wait4`.
The [raw measurements](batch-runs.csv) include individual results, CPU time, connection time, row counts and maximum observed batch size.

## Checks

All 24 exports matched the corresponding DBI reference on every value, null, column name, decimal precision and scale, and source date after sorting on the unique keys.
DBI widened small integers to 32 bits. All nine ADBC outputs for each table had the same Arrow schema and metadata.
The 41,427 Compustat rows and 2,353,845 CRSP rows also matched direct WRDS checks on row counts, date ranges, and non-null counts and sums for three columns per table.
The recorded batch lengths accounted for every row, and splitting at the writer's row limit reproduced all Parquet row group sizes.

## Reproduction

Follow the [environment setup](README.md#reproduction) up to and including the assignment to `bench`.
These two commands run all 24 exports into a new directory and compare the files and selected WRDS aggregates.

```sh
"$python_bin" "$bench/run.py" "$work/batch-results" batches
"$python_bin" "$bench/verify.py" "$work/batch-results" --wrds
```

For local verification only, omit `--wrds`. Keep the temporary Parquet files private.
