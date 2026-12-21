"""Check complete extracts outside the timed processes. No data values are logged."""

import argparse
import csv
import os
import sys
from collections import Counter
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

KEYS = {
    "funda": ["gvkey", "datadate", "indfmt", "consol", "popsrc", "datafmt"],
    "dsf": ["permno", "date"],
}


def logical_type(t):
    if pa.types.is_decimal(t):
        return pa.decimal128(t.precision, t.scale)
    if pa.types.is_int16(t):
        return pa.int32()
    if pa.types.is_large_string(t):
        return pa.string()
    return t


def load(path, keys):
    data = pq.read_table(path)
    order = pc.sort_indices(
        data.select(keys), sort_keys=[(k, "ascending") for k in keys]
    )
    return data, order


def column(data, order, name):
    col = data[name]
    return pc.take(col.cast(logical_type(col.type)), order)


def reference(table, files):
    # The batch-size experiment uses a DBI pilot instead of a fixed row count.
    for method in ("r-dbi", "r-auto64"):
        for path in files:
            if path.parent.parent.name == f"1.{table}.{method}":
                return path
    return files[0]


def check(root, table, keys):
    files = sorted(root.glob(f"*.{table}.*/*/{table}.parquet"))
    if not files:
        raise ValueError(f"No exports for {table}")
    first = reference(table, files)
    base, order = load(first, keys)
    same = None
    for name in keys:
        col = column(base, order, name)
        assert col.null_count == 0
        equal = pc.equal(col[:-1], col[1:])
        same = equal if same is None else pc.and_(same, equal)
    assert not pc.any(same).as_py(), "Keys are not unique"
    vintage = base.schema.metadata[b"last_modified"]
    print(table, len(base), base.num_columns, "unique keys", vintage, flush=True)
    status = True
    for path in files:
        data, idx = load(path, keys)
        assert data.column_names == base.column_names and data.num_rows == base.num_rows
        assert data.schema.metadata[b"last_modified"] == vintage
        widths = Counter()
        wrong = {}
        for name in base.column_names:
            a, b = base[name].type, data[name].type
            assert logical_type(a) == logical_type(b), (name, a, b)
            if a != b:
                widths[f"{a} -> {b}"] += 1
            x, y = column(base, order, name), column(data, idx, name)
            if not x.equals(y):
                neq = pc.fill_null(pc.not_equal(x, y), False)
                nulls = pc.not_equal(pc.is_null(x), pc.is_null(y))
                wrong[name] = pc.sum(pc.or_(neq, nulls)).as_py()
        label = path.parent.parent.name
        print(
            label,
            "different cells",
            sum(wrong.values()),
            "columns",
            len(wrong),
            dict(widths),
            flush=True,
        )
        if wrong:
            print("First ten affected columns", list(wrong.items())[:10], flush=True)
            status = False
        del data, idx
    with (root / "runs.csv").open() as f:
        recorded = {
            "{rep}.{table}.{method}".format(**row)
            for row in csv.DictReader(f)
            if row["table"] == table
        }
        assert {f.parent.parent.name for f in files} == recorded
    return status


def source_checks(root):
    """Compare counts, date ranges and selected exact sums with live WRDS."""
    import psycopg
    from run import SAMPLES

    with psycopg.connect(
        host="wrds-pgdata.wharton.upenn.edu",
        port=9737,
        dbname="wrds",
        user=os.environ["WRDS_ID"],
        sslmode="require",
        connect_timeout=10,
    ) as conn:
        conn.read_only = True
        assert (
            conn.execute("select current_user").fetchone()[0] == os.environ["WRDS_ID"]
        )
        for table, date, checks in [
            ("funda", "datadate", ["at", "sale", "ni"]),
            ("dsf", "date", ["ret", "prc", "vol"]),
        ]:
            schema, where = SAMPLES[table]
            cols = [date] + checks
            files = sorted(root.glob(f"*.{table}.*/{schema}/{table}.parquet"))
            data = pq.read_table(reference(table, files), columns=cols)
            sql = ["count(*)", f'min("{date}")', f'max("{date}")']
            vals = [len(data), pc.min(data[date]).as_py(), pc.max(data[date]).as_py()]
            for name in checks:
                sql.extend([f'count("{name}")', f'sum("{name}")'])
                arr = data[name]
                vals.extend(
                    [
                        len(arr) - arr.null_count,
                        pc.sum(arr.cast(pa.decimal128(38, arr.type.scale))).as_py(),
                    ]
                )
            expected = conn.execute(
                f"select {','.join(sql)} from {schema}.{table} where {where}"
            ).fetchone()
            assert list(expected) == vals, [
                sql[i] for i in range(len(vals)) if expected[i] != vals[i]
            ]
            print(table, sql, "all match")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument(
        "--wrds", action="store_true", help="Also check WRDS after a full replay"
    )
    args = parser.parse_args()
    with (args.directory / "runs.csv").open() as f:
        tables = {row["table"] for row in csv.DictReader(f)}
    valid = [check(args.directory, table, KEYS[table]) for table in sorted(tables)]
    if not valid or not all(valid):
        sys.exit("Missing exports or unequal data")
    if args.wrds:
        source_checks(args.directory)
