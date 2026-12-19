# WRDS writers normally install their own validated output directly.
# For an archived update, keep the active file in place during the transfer.
.write_with_archive <- function(out_file, archive, archive_dir, write) {
  if (!archive || !file.exists(out_file)) return(write(out_file))
  if (dir.exists(out_file) || utils::file_test("-L", out_file)) {
    stop("Cannot archive a directory or symbolic link: ", out_file)
  }
  staged <- tempfile(".db2pq-update-", tmpdir = dirname(out_file))
  on.exit(unlink(staged, expand = FALSE))
  write(staged)
  suspendInterrupts({
    previous <- pq_archive(file_name = out_file, archive_dir = archive_dir)
    if (is.null(previous)) stop("Could not archive ", out_file)
    .install_or_restore(staged, out_file, previous)
  })
  invisible(out_file)
}

.install_or_restore <- function(source, dest, previous) {
  if (suppressWarnings(file.rename(source, dest))) return(invisible(dest))
  if (!is.null(previous) && !file.exists(dest) &&
      !suppressWarnings(file.rename(previous, dest))) {
    stop("Could not replace ", dest, ". Previous file retained at ", previous)
  }
  stop("Could not install Parquet file at ", dest)
}

#' Remove a Parquet file from active or archive storage
#'
#' Deletes a Parquet file. By default the active file (in the schema directory)
#' is removed. Set \code{archive = TRUE} to remove a file from the archive
#' subdirectory instead.
#'
#' Either \code{file_name} or both \code{table_name} and \code{schema} must be
#' provided.
#'
#' @param table_name Name of the table. Required if \code{file_name} is not
#'   provided.
#' @param schema Schema name. Required if \code{file_name} is not provided.
#' @param data_dir Root directory of the Parquet data repository. Defaults to
#'   the `DATA_DIR` environment variable, with interactive setup when needed.
#' @param file_name Full path to the Parquet file to remove. If provided,
#'   \code{table_name}, \code{schema}, \code{data_dir}, and \code{archive} are
#'   ignored.
#' @param archive If \code{TRUE}, resolve the file from the archive
#'   subdirectory rather than the active schema directory.
#' @param archive_dir Name of the archive subdirectory relative to the schema
#'   directory. Defaults to \code{"archive"}.
#'
#' @return Invisibly returns the path of the removed file, or \code{NULL} if
#'   the file was not found or could not be deleted.
#'
#' @examples
#' \dontrun{
#' # These examples require an existing local Parquet data repository
#' pq_remove("company", "comp")
#' pq_remove("company_20251109T072042Z", "comp", archive = TRUE)
#' pq_remove(file_name = "~/pq_data/comp/company.parquet")
#' }
#'
#' @seealso \code{\link{pq_archive}}, \code{\link{pq_restore}}
#' @export
pq_remove <- function(table_name = NULL,
                      schema = NULL,
                      data_dir = NULL,
                      file_name = NULL,
                      archive = FALSE,
                      archive_dir = "archive") {
  if (!is.null(file_name)) {
    pq_file <- normalizePath(file_name, mustWork = FALSE)
  } else {
    data_dir <- pq_data_dir(data_dir)
    if (is.null(table_name) || is.null(schema)) {
      stop("table_name and schema are required when file_name is not provided.")
    }
    fname <- paste0(table_name, ".parquet")
    if (archive) {
      pq_file <- file.path(data_dir, schema, archive_dir, fname)
    } else {
      pq_file <- file.path(data_dir, schema, fname)
    }
  }

  if (!file.exists(pq_file)) {
    message("Parquet file not found: ", pq_file)
    return(invisible(NULL))
  }

  ok <- tryCatch({
    file.remove(pq_file)
  }, error = function(e) {
    message("Could not remove Parquet file: ", conditionMessage(e))
    FALSE
  })

  if (!ok) return(invisible(NULL))
  message("Removed: ", pq_file)
  invisible(pq_file)
}


#' Archive a Parquet file into the archive subdirectory
#'
#' Moves a Parquet file into an archive subdirectory, appending a timestamp
#' suffix derived from the file's \code{last_modified} metadata. The archived
#' filename takes the form \code{<table>_<YYYYMMDDTHHMMSSZ>.parquet}.
#' If the name is taken, a sequence number such as `_2` is added before the
#' extension. Files without source dates use `unknown_modified`.
#'
#' Either \code{file_name} or both \code{table_name} and \code{schema} must be
#' provided.
#'
#' @param table_name Name of the table. Required if \code{file_name} is not
#'   provided.
#' @param schema Schema name. Required if \code{file_name} is not provided.
#' @param data_dir Root directory of the Parquet data repository. Defaults to
#'   the `DATA_DIR` environment variable, with interactive setup when needed.
#' @param file_name Full path to the Parquet file to archive. If provided,
#'   \code{table_name}, \code{schema}, and \code{data_dir} are ignored.
#' @param archive_dir Name of the archive subdirectory relative to the schema
#'   directory. Defaults to \code{"archive"}.
#'
#' @return Invisibly returns the path to the archived file, or \code{NULL} if
#'   the source file does not exist.
#'
#' @examples
#' \dontrun{
#' # These examples require an existing local Parquet data repository
#' pq_archive("company", "comp")
#' pq_archive(file_name = "~/pq_data/comp/company.parquet")
#' }
#'
#' @seealso \code{\link{pq_restore}}, \code{\link{wrds_update_pq}}
#' @export
pq_archive <- function(table_name = NULL,
                       schema = NULL,
                       data_dir = NULL,
                       file_name = NULL,
                       archive_dir = "archive") {
  if (!is.null(file_name)) {
    pq_file      <- normalizePath(file_name, mustWork = FALSE)
    table_basename <- tools::file_path_sans_ext(basename(pq_file))
  } else {
    data_dir <- pq_data_dir(data_dir)
    if (is.null(table_name) || is.null(schema)) {
      stop("table_name and schema are required when file_name is not provided.")
    }
    pq_file       <- file.path(data_dir, schema, paste0(table_name, ".parquet"))
    table_basename <- table_name
  }

  if (!file.exists(pq_file)) {
    message("File not found: ", pq_file)
    return(invisible(NULL))
  }

  raw  <- .get_pq_raw(pq_file)
  dttm <- .parse_wrds_datetime(raw)
  suffix <- if (!is.null(dttm)) {
    format(dttm, "%Y%m%dT%H%M%SZ", tz = "UTC")
  } else {
    "unknown_modified"
  }

  archive_path <- file.path(dirname(pq_file), archive_dir)
  dir.create(archive_path, recursive = TRUE, showWarnings = FALSE)

  dest <- file.path(archive_path, paste0(table_basename, "_", suffix, ".parquet"))
  # Forced updates can share a source timestamp. Retain every vintage.
  index <- 1L
  while (file.exists(dest) || utils::file_test("-L", dest)) {
    index <- index + 1L
    dest <- file.path(archive_path, paste0(table_basename, "_", suffix, "_", index, ".parquet"))
  }
  if (!file.rename(pq_file, dest)) stop("Could not archive ", pq_file, " at ", dest)
  message("Archived to: ", dest)
  invisible(dest)
}


#' Restore an archived Parquet file to the active schema directory
#'
#' Moves an archived Parquet file back into the schema directory, stripping
#' the timestamp suffix to recover the original filename. If a current file
#' already exists at the destination, it is archived first (when
#' \code{archive = TRUE}) or the function stops (when \code{archive = FALSE}).
#'
#' @param file_basename Basename of the archived file (with or without the
#'   \code{.parquet} extension), e.g. \code{"company_20251109T072042Z"}.
#' @param schema Schema name.
#' @param data_dir Root directory of the Parquet data repository. Defaults to
#'   the `DATA_DIR` environment variable, with interactive setup when needed.
#' @param archive If \code{TRUE} (default), any existing file at the
#'   destination is archived before the restore. If \code{FALSE}, the function
#'   stops if the destination already exists.
#' @param archive_dir Name of the archive subdirectory. Defaults to
#'   \code{"archive"}.
#'
#' @return Invisibly returns the restored path, or `NULL` if the source is
#'   missing, the name is unrecognised or replacement is disabled. A failed
#'   move raises an error after attempting to restore the previous file.
#'
#' @examples
#' \dontrun{
#' # Requires an existing archived file in a local Parquet data repository
#' pq_restore("company_20251109T072042Z", "comp")
#' }
#'
#' @seealso \code{\link{pq_archive}}, \code{\link{pq_last_modified}}
#' @export
pq_restore <- function(file_basename,
                       schema,
                       data_dir = NULL,
                       archive = TRUE,
                       archive_dir = "archive") {
  archive_dir  <- archive_dir %||% "archive"
  data_dir <- pq_data_dir(data_dir)
  schema_dir   <- file.path(data_dir, schema)
  archive_path <- file.path(schema_dir, archive_dir)

  # Normalise: strip .parquet if present, then re-add
  stem         <- tools::file_path_sans_ext(basename(file_basename))
  archived_file <- file.path(archive_path, paste0(stem, ".parquet"))

  if (!file.exists(archived_file)) {
    message("Archived file not found: ", archived_file)
    return(invisible(NULL))
  }

  table_basename <- .restore_table_basename(stem)
  if (is.null(table_basename)) {
    message("Could not determine destination table name from archived file: ",
            basename(archived_file))
    return(invisible(NULL))
  }

  dest_file     <- file.path(schema_dir, paste0(table_basename, ".parquet"))
  if (file.exists(dest_file) && !archive) {
    message("Destination file already exists (", dest_file,
            "). Set archive = TRUE to archive it first.")
    return(invisible(NULL))
  }

  suspendInterrupts({
    previous <- if (file.exists(dest_file)) {
      pq_archive(file_name = dest_file, archive_dir = archive_dir)
    }
    .install_or_restore(archived_file, dest_file, previous)
  })
  message("Restored to: ", dest_file)
  invisible(dest_file)
}
