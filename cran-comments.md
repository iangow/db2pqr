This is a regular update from db2pq 0.0.4. It adds offline Parquet
inventory and diagnostics, a missing-only WRDS fetch with an offline
dry run, and validation before replacing active Parquet files.
There is no maintainer change.

The source tarball passed R CMD check --as-cran on macOS arm64
(R 4.6.1): 0 errors, 0 warnings, 0 notes; 313 test assertions passed.
R 4.6.1 is the available installed version; the separate R-patched
framework could not be checked without changing that installation.
The checks ran without WRDS credentials.
