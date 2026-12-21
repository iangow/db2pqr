"""One fresh Python process per export."""

import os
import sys
from pathlib import Path
from time import perf_counter

import db2pq

mode, schema, table, where, dest = sys.argv[1:]
assert not (Path(dest) / schema / f"{table}.parquet").exists()
if mode in ("builtin", "catalog"):
    import adbc_driver_postgresql as pg
    import db2pq.postgres.adbc as backend

    assert pg._driver_path() == os.environ["ADBC_POSTGRESQL_DRIVER"]
    if mode == "builtin":
        # Set this before db2pq caches the database handle.
        original = pg.connect

        def connect(uri):
            return original(
                uri, db_kwargs={"adbc.postgresql.type_resolver_mode": "builtin"}
            )

        pg.connect = connect

    open_connection = backend._adbc_connection

    def timed_connection(uri):
        start = perf_counter()
        con = open_connection(uri)
        print(f"CONNECT {perf_counter() - start:.4f}", flush=True)
        return con

    backend._adbc_connection = timed_connection

start = perf_counter()
result = db2pq.wrds_update_pq(
    table_name=table,
    schema=schema,
    wrds_id=os.environ["WRDS_ID"],
    data_dir=dest,
    where=where,
    force=True,
    numeric_mode="decimal",
    engine="duckdb" if mode == "duckdb" else "adbc",
)
print(f"CALL {perf_counter() - start:.4f}")
assert result.status == "written" and Path(result.path).is_file(), result.status
