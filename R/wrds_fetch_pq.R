#' Download only missing WRDS tables
#'
#' Checks local files first with [pq_check()]. Existing files, including
#' unreadable ones, are left alone. For a deliberate refresh of an existing
#' file, use [wrds_update_pq()]. A dry run or a request with no missing
#' files needs no credentials and makes no connection.
#'
#' Downloads use a single DBI connection without prompting or saving
#' credentials. Configure access first with [wrds_check_credentials()].
#' If a transfer fails, the function stops. Rerun it to fetch the remaining
#' files. Downloads use a temporary file in the destination directory. Avoid
#' running an update and a fetch for the same table at the same time.
#'
#' @inheritParams pq_check
#' @param data_dir Repository root. Set `DATA_DIR` or supply a path explicitly
#'   before downloading. Dry runs can preview paths in the working directory.
#' @param dry_run If `TRUE`, show which files would be downloaded without
#'   connecting to WRDS or creating files.
#' @param wrds_id Optional WRDS username override.
#' @param col_types Named list of type overrides as in [wrds_update_pq()].
#'   Supply this only when requesting a single table.
#' @param chunk_size DBI fetch size in rows or a byte target such as
#'   `"64 MiB"` (the default). Each table is sized separately. See [db_to_pq()].
#' @return A tibble with `schema`, `table`, `status` and `path`. Status is
#'   `"present"`, `"unreadable"`, `"planned"` (dry run) or `"downloaded"`.
#' @examples
#' wrds_fetch_pq(c("crsp.dsi", "comp.funda"), data_dir = tempfile(), dry_run = TRUE)
#' @export
wrds_fetch_pq <- function(tables, data_dir = NULL, dry_run = FALSE,
                          wrds_id = NULL, col_types = NULL, chunk_size = NULL) {
  if (!is.logical(dry_run) || length(dry_run) != 1L || is.na(dry_run)) {
    stop("Supply TRUE or FALSE for `dry_run`.", call. = FALSE)
  }
  chunk_size <- .resolve_chunk_size(chunk_size, "dbi")
  info <- pq_data_dir_info(data_dir)
  plan <- pq_check(tables, data_dir = info$data_dir)
  plan <- plan[c("schema", "table", "status", "path")]
  if (!nrow(plan)) return(plan)
  if (any(!grepl("^[A-Za-z_][A-Za-z_0-9]*$", c(plan$schema, plan$table)))) {
    stop("Use simple WRDS identifiers of the form schema.table.", call. = FALSE)
  }
  if (!is.null(col_types)) {
    if (nrow(plan) != 1L) {
      stop("Use `col_types` with one table at a time.", call. = FALSE)
    }
    col_types <- .normalize_arrow_col_types(col_types)
  }
  if (info$source == "cwd") {
    if (!dry_run) {
      stop("Set DATA_DIR or supply `data_dir` before downloading.", call. = FALSE)
    }
    message("DATA_DIR is unset. Previewing paths in the working directory.")
  }
  if (!info$exists && file.exists(info$data_dir)) {
    stop("The data directory points to a file.", call. = FALSE)
  }
  missing <- which(plan$status == "missing")
  if (dry_run || !length(missing)) {
    plan$status[missing] <- "planned"
    return(plan)
  }

  con <- wrds_connect_dbi(wrds_id, prompt = FALSE, save = FALSE)
  on.exit(DBI::dbDisconnect(con))
  for (i in missing) {
    message("Downloading ", plan$schema[i], ".", plan$table[i], ".")
    .fetch_table(con, plan$schema[i], plan$table[i], info$data_dir, plan$path[i],
                 col_types, chunk_size)
    plan$status[i] <- "downloaded"
  }
  plan
}

.fetch_table <- function(con, schema, table, data_dir, path, col_types, chunk_size = NULL) {
  # Publish with create-if-absent semantics, even if a second writer
  # finishes between our initial check and the end of the transfer.
  staged <- tempfile(".db2pq-fetch-", tmpdir = dirname(path))
  on.exit(unlink(staged, expand = FALSE))
  db_to_pq(table, schema, data_dir = data_dir, out_file = staged,
           con = con, col_types = col_types, tz = "UTC", chunk_size = chunk_size)
  if (suppressWarnings(file.link(staged, path))) return(invisible(path))
  .install_without_links(staged, path)
}

# Some shared drives do not support hard links. Serialize the final
# existence check and rename between fetches on those filesystems.
.install_without_links <- function(staged, path) {
  lock <- file.path(dirname(path), paste0(".", basename(path), ".lock"))
  if (!dir.create(lock, showWarnings = FALSE)) {
    stop("Could not create ", lock, ". Check for another fetch and write permissions.")
  }
  on.exit(unlink(lock, recursive = TRUE, expand = FALSE))
  if (file.exists(path) || utils::file_test("-L", path)) {
    stop("A competing download created ", path, ". Leaving the file unchanged.")
  }
  if (!file.rename(staged, path)) stop("Could not install ", path)
  invisible(path)
}
