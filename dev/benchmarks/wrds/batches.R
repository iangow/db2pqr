# Measure what the package fetches, before the writer converts decimal columns.
instrument_batches <- function() {
  write_chunks <- db2pq:::.write_parquet_chunks
  measured <- function(fetch, ...) {
    report <- function() {
      tab <- fetch()
      if (!is.null(tab)) cat(sprintf("BATCH %d %.0f\n", tab$num_rows, tab$nbytes()))
      tab
    }
    write_chunks(report, ...)
  }
  assignInNamespace(".write_parquet_chunks", measured, ns = "db2pq")
}
