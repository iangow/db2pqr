#' Inspect the data directory without prompting
#'
#' Uses the same precedence as `pq_data_dir(prompt = FALSE)`. R reads
#' `.Renviron` at startup. This function only inspects the current session.
#' It never creates a directory or changes settings.
#'
#' @param data_dir Optional root of the Parquet repository.
#' @return A one-row tibble with the absolute `data_dir`, its `source`
#'   (`"argument"`, `"DATA_DIR"` or `"cwd"`), and whether the directory `exists`.
#' @examples
#' pq_data_dir_info(tempdir())
#' @export
pq_data_dir_info <- function(data_dir = NULL) {
  setting <- .data_dir_setting(data_dir)
  path <- path.expand(setting$path)
  if (!startsWith(path, "/") &&
      !(.Platform$OS.type == "windows" && grepl("^([A-Za-z]:)?[/\\\\]", path))) {
    path <- file.path(getwd(), path)
  }
  path <- normalizePath(path, winslash = "/", mustWork = FALSE)
  tibble::tibble(data_dir = path, source = setting$source, exists = dir.exists(path))
}

#' Inspect local Parquet files without connecting to a database
#'
#' `pq_check()` checks the requested tables in order, once per distinct name.
#' `pq_inventory()` lists active files immediately inside each schema directory.
#' Neither function prompts, creates files or checks for newer versions.
#' A readable footer gives the recorded dimensions. It cannot establish that
#' every data page is intact or that a download includes the full source table.
#'
#' @param tables Character vector of names such as `c("crsp.dsi", "comp.funda")`.
#'   Use `character()` when no tables are required.
#' @param schema Optional schema to list, for example `"crsp"`.
#' @param data_dir Root directory. Defaults to `DATA_DIR`, then the working
#'   directory. See [pq_data_dir_info()].
#' @return A tibble with `schema`, `table`, `status` (`"present"`, `"missing"`
#'   or `"unreadable"`), `path`, `size_bytes`, `n_rows`, `n_columns`, the raw
#'   `last_modified` string and any `error`. Unavailable metadata is `NA`.
#' @examples
#' root <- tempfile()
#' pq_check(c("crsp.dsi", "comp.funda"), data_dir = root)
#' pq_inventory("crsp", data_dir = root)
#' @export
pq_check <- function(tables, data_dir = NULL) {
  if (!is.character(tables) || !is.null(dim(tables)) || anyNA(tables) ||
      any(!grepl("^[^.]+[.][^.]+$", tables))) {
    stop("Supply a character vector of schema.table names.", call. = FALSE)
  }
  tables <- unique(tables)
  schema <- sub("[.].*$", "", tables)
  table <- sub("^[^.]+[.]", "", tables)
  .check_components(c(schema, table))
  .inspect_files(pq_data_dir_info(data_dir)$data_dir, schema, table)
}

#' @rdname pq_check
#' @export
pq_inventory <- function(schema = NULL, data_dir = NULL) {
  root <- pq_data_dir_info(data_dir)$data_dir
  if (is.null(schema)) {
    dirs <- list.files(root, full.names = TRUE)
    schema <- basename(dirs[dir.exists(dirs)])
  } else {
    if (!is.character(schema) || length(schema) != 1L || is.na(schema)) {
      stop("Supply one schema name.", call. = FALSE)
    }
    .check_components(schema)
  }
  files <- lapply(schema, function(name) {
    list.files(file.path(root, name), pattern = "[.]parquet$")
  })
  filenames <- as.character(unlist(files, use.names = FALSE))
  .inspect_files(root, rep(schema, lengths(files)), sub("[.]parquet$", "", filenames))
}

.check_components <- function(x) {
  if (any(!nzchar(trimws(x)) | x != trimws(x) | startsWith(x, ".") |
          grepl("[/\\\\:[:cntrl:]]", x))) {
    stop("Supply schema and table names without paths.", call. = FALSE)
  }
}

# Close the file before a later rename, including on Windows.
.parquet_footer <- function(path) {
  file <- arrow::ReadableFile$create(path)
  on.exit(file$close())
  reader <- arrow::ParquetFileReader$create(file)
  schema <- reader$GetSchema()
  list(n_rows = as.numeric(reader$num_rows), n_columns = schema$num_fields,
       last_modified = schema$metadata[["last_modified"]] %||% NA_character_)
}

.inspect_files <- function(root, schema, table) {
  n <- length(table)
  paths <- file.path(root, schema, paste0(table, ".parquet"))
  result <- tibble::tibble(
    schema = schema, table = table, status = rep("missing", n), path = paths,
    size_bytes = file.size(paths), n_rows = rep(NA_real_, n),
    n_columns = rep(NA_integer_, n), last_modified = rep(NA_character_, n),
    error = rep(NA_character_, n)
  )
  for (i in seq_len(n)) {
    path <- paths[i]
    if (!file.exists(path) && !utils::file_test("-L", path)) next
    footer <- tryCatch({
      if (!utils::file_test("-f", path)) stop("Expected a regular file.")
      .parquet_footer(path)
    }, error = identity)
    if (inherits(footer, "error")) {
      result$status[i] <- "unreadable"
      result$error[i] <- conditionMessage(footer)
    } else {
      result$status[i] <- "present"
      result$n_rows[i] <- footer$n_rows
      result$n_columns[i] <- footer$n_columns
      result$last_modified[i] <- footer$last_modified
    }
  }
  result
}
