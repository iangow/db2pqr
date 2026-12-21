# One fresh R process per export. All modifications are process-local.
args <- commandArgs(trailingOnly = TRUE)
mode <- args[[1]]
schema <- args[[2]]
table <- args[[3]]
where <- args[[4]]
dest <- args[[5]]
account <- Sys.getenv("WRDS_ID")
stopifnot(nzchar(account), !file.exists(file.path(dest, schema, paste0(table, ".parquet"))))
library(db2pq)
# The original DBI baseline used a fixed fetch size.
size <- switch(mode, dbi = 100000L, small = 5000L, hint64 = "64 MiB",
               hint32 = "32 MiB", NULL)
if (mode %in% c("auto64", "nohint", "hint64", "hint32")) {
  script <- sub("^--file=", "", grep("^--file=", commandArgs(), value = TRUE)[1L])
  source(file.path(dirname(script), "batches.R"))
  instrument_batches()
  mode <- if (mode == "auto64") "dbi" else "builtin"
}
elapsed <- function() unname(proc.time()[["elapsed"]])
if (mode %in% c("builtin", "catalog")) {
  Sys.unsetenv("DB2PQ_ADBC_POSTGRES_TYPE_RESOLVER_MODE")
  if (mode == "builtin") {
    Sys.setenv(DB2PQ_ADBC_POSTGRES_TYPE_RESOLVER_MODE = "builtin")
  }
  # Time the package connector without changing its options or return value.
  original <- db2pq:::.connect_adbc_postgres
  stopifnot(any(grepl("DB2PQ_ADBC_POSTGRES_TYPE_RESOLVER_MODE", deparse(body(original)))))
  connect <- function(uri) {
    start <- elapsed()
    con <- original(uri)
    cat(sprintf("CONNECT %.4f\n", elapsed() - start))
    con
  }
  assignInNamespace(".connect_adbc_postgres", connect, ns = "db2pq")
}
start <- elapsed()
path <- wrds_update_pq(
  table_name = table, schema = schema, wrds_id = account, data_dir = dest,
  where = where, force = TRUE, numeric_mode = "decimal",
  chunk_size = size,
  transfer_method = if (mode %in% c("dbi", "small")) "dbi" else "adbc"
)
cat(sprintf("CALL %.4f\n", elapsed() - start))
stopifnot(file.exists(path))
