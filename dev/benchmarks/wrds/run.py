"""Run matched WRDS exports serially in fresh processes."""

import argparse
import csv
import os
import re
import subprocess
import sys
import time
from pathlib import Path
from statistics import median

from adbc_driver_postgresql import _driver_path
from pyarrow import parquet as pq

HERE = Path(__file__).resolve().parent
SAMPLES = {
    "funda": ("comp", "datadate >= DATE '2022-01-01' AND datadate < DATE '2024-01-01'"),
    "dsf": ("crsp", "date >= DATE '2023-01-01' AND date < DATE '2024-01-01'"),
}
METHODS = [
    "r-dbi",
    "py-duckdb",
    "r-builtin",
    "py-builtin",
    "r-catalog",
    "py-catalog",
    "r-small",
]
BATCH_METHODS = ["r-auto64", "r-nohint", "r-hint64", "r-hint32"]


def benchmark(root, label):
    rep, table, method = label.split(".")
    if (
        not rep.isdecimal()
        or table not in SAMPLES
        or method not in METHODS + BATCH_METHODS
    ):
        raise ValueError(f"Invalid benchmark label {label!r}")
    language, kind = method.split("-")
    dest = root / label
    dest.mkdir()
    schema, where = SAMPLES[table]
    cmd = (
        ["Rscript", "--vanilla", str(HERE / "worker.R")]
        if language == "r"
        else [sys.executable, str(HERE / "worker.py")]
    )
    print(time.strftime("%T"), label, flush=True)
    log = dest / "run.log"
    with log.open("w") as out:
        started = time.perf_counter()
        child = subprocess.Popen(
            cmd + [kind, schema, table, where, str(dest)],
            stdout=out,
            stderr=subprocess.STDOUT,
            cwd=root,
        )
        _, status, usage = os.wait4(child.pid, 0)
        wall = time.perf_counter() - started
        child.returncode = os.waitstatus_to_exitcode(status)
    if child.returncode:
        raise RuntimeError(f"Export exited {child.returncode}, see {log}")
    timings = dict(re.findall(r"^(CONNECT|CALL) ([0-9.]+)", log.read_text(), re.M))
    path = dest / schema / f"{table}.parquet"
    meta = pq.read_metadata(path)
    rss = usage.ru_maxrss / (1024**2 if sys.platform == "darwin" else 1024)
    result = dict(
        rep=rep,
        table=table,
        method=method,
        wall_s=round(wall, 3),
        call_s=timings["CALL"],
        connect_s=timings.get("CONNECT", ""),
        cpu_s=round(usage.ru_utime + usage.ru_stime, 3),
        peak_mib=round(rss, 1),
        rows=meta.num_rows,
        cols=meta.num_columns,
        groups=meta.num_row_groups,
        codec=meta.row_group(0).column(0).compression,
        bytes=path.stat().st_size,
    )
    if method in BATCH_METHODS:
        batches = re.findall(r"^BATCH (\d+) (\d+)", log.read_text(), re.M)
        assert sum(int(n) for n, _ in batches) == meta.num_rows
        # Omit the small DBI pilot and the final partial batch from typical sizes.
        start = 1 if kind == "auto64" else 0
        full = batches[start:-1] or batches
        result.update(
            batches=len(batches),
            batch_rows=median(int(n) for n, _ in full),
            batch_mib=round(median(int(b) for _, b in full) / 1024**2, 3),
            max_mib=round(max(int(b) for _, b in batches) / 1024**2, 3),
        )
    print(result, flush=True)
    output = root / "runs.csv"
    with output.open("a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(result), lineterminator="\n")
        if f.tell() == 0:
            writer.writeheader()
        writer.writerow(result)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path, help="New private output directory")
    parser.add_argument(
        "tasks", nargs="+", help="ROUND.TABLE.METHOD labels, 'replay' or 'batches'"
    )
    args = parser.parse_args()
    if not os.environ.get("WRDS_ID"):
        parser.error("Set WRDS_ID before downloading")
    if not Path(_driver_path()).is_file():
        parser.error("Install the PostgreSQL ADBC wheel with its shared library")
    os.environ.update(
        DB2PQ_ADBC_POSTGRES_DRIVER_BACKEND="drivermanager",
        ADBC_POSTGRESQL_DRIVER=_driver_path(),
        DB2PQ_NONINTERACTIVE="1",
        PGCONNECT_TIMEOUT="15",
    )
    os.umask(0o077)
    root = args.directory.resolve()
    root.mkdir(parents=True)
    tasks = args.tasks
    if tasks in (["replay"], ["batches"]):
        recipe = "batch-runs.csv" if tasks == ["batches"] else "runs.csv"
        with (HERE / recipe).open() as f:
            tasks = [
                "{rep}.{table}.{method}".format(**row) for row in csv.DictReader(f)
            ]
    is_batch = {task.split(".")[-1] in BATCH_METHODS for task in tasks}
    if len(is_batch) > 1:
        parser.error("Run instrumented batch methods separately")
    for task in tasks:
        benchmark(root, task)


if __name__ == "__main__":
    main()
