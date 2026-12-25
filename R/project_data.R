#' Check, fetch or update a project's WRDS tables
#'
#' Select inputs by exact keys in a TOML manifest. [check_data()] inspects local
#' Parquet files offline. [fetch_data()] downloads missing tables only.
#' [update_data()] checks WRDS for newer versions of existing tables and fetches
#' missing ones. All three functions leave unreadable files alone.
#'
#' @param dataset Character vector of exact keys in the manifest's selection
#'   section. Omit to select all keys, or all download groups in a minimal
#'   manifest with no selection section. Filenames and suffixes are not transformed.
#' @param data_dir Root of the Parquet repository. Defaults to `DATA_DIR`.
#'   A nonempty path is required when the selection contains WRDS tables.
#' @param manifest Path to the project's TOML manifest.
#' @param section Selection section in the manifest, default `"datasets"`.
#'   For example, use `"chapters"` with an existing book manifest.
#' @param dry_run If `TRUE`, preview without contacting WRDS or writing files.
#'   An update preview cannot establish whether existing files are current.
#' @param wrds_id Optional WRDS username. Configure credentials locally with
#'   [wrds_check_credentials()] before downloading.
#' @param archive If `TRUE`, archive replaced files as in [wrds_update_pq()].
#'
#' @details
#' A minimal manifest needs only `[[wrds]]` groups with `tables` arrays.
#' Omit `dataset` and keep the default `section = "datasets"` to select every
#' download group without requiring a chapter or dataset section. Named
#' selections and `[helpers]` are optional; nonempty helper entries require
#' matching keys in the selection section.
#'
#' The selection section maps keys to arrays of `schema.table` names. Optional
#' `[helpers]` entries add tables for those same keys. Each `[[wrds]]` group lists
#' `tables` in download order. Tables are deduplicated across selected keys.
#' A single-table group may specify
#' `options = ["--col-type", "column=int32"]`. Only column type options are
#' supported; the manifest cannot supply executable commands. Every table in
#' the selection and helper sections must have a unique download definition.
#'
#' Empty selections need no data directory or credentials. Checks and previews
#' are offline; a readable footer does not establish completeness or freshness.
#' These functions cover WRDS tables only, not other project inputs.
#'
#' @return A tibble with columns `schema`, `table`, `status` and `path`, in
#'   manifest download order. Checks and completed updates report `present`,
#'   `missing` or `unreadable`. Fetches report `downloaded` for new files.
#'   Fetch previews mark missing files `planned`; update previews mark all
#'   readable or missing files `planned`. Empty selections return zero rows.
#' @examples
#' manifest <- tempfile(fileext = ".toml")
#' writeLines(c('[[wrds]]', 'tables = ["comp.funda", "crsp.dsi"]'), manifest)
#' fetch_data(manifest = manifest, data_dir = tempfile(), dry_run = TRUE)
#' # Optionally add named selections.
#' writeLines(c('[[wrds]]', 'tables = ["comp.funda", "crsp.dsi"]',
#'              '[datasets]', 'analysis = ["comp.funda"]', 'intro = []',
#'              '[helpers]', 'analysis = ["crsp.dsi"]'), manifest)
#' check_data("intro", manifest = manifest)
#' fetch_data("analysis", manifest = manifest, data_dir = tempfile(), dry_run = TRUE)
#' unlink(manifest)
#' @export
check_data <- function(dataset = NULL, data_dir = Sys.getenv("DATA_DIR"),
                       manifest = "data_manifest.toml", section = "datasets") {
    plan <- .manifest_plan(dataset, manifest, data_dir, section)
    if (!length(plan$tables)) return(.manifest_empty())
    result <- .manifest_files(plan)
    if (any(result$status == "missing")) {
        preview <- substitute(db2pq::fetch_data(dataset = DATASET, data_dir = ROOT,
                                                manifest = MANIFEST, section = SECTION,
                                                dry_run = TRUE),
                              list(DATASET = dataset, ROOT = plan$root,
                                   MANIFEST = manifest, SECTION = section))
        message("Missing tables in ", plan$root, ". Check the folder, then preview with\n",
                paste(deparse(preview), collapse = "\n"))
    }
    result
}

#' @rdname check_data
#' @export
fetch_data <- function(dataset = NULL, dry_run = FALSE, data_dir = Sys.getenv("DATA_DIR"),
                       manifest = "data_manifest.toml", wrds_id = NULL,
                       section = "datasets") {
    .manifest_check_flag(dry_run, "dry_run")
    plan <- .manifest_plan(dataset, manifest, data_dir, section)
    if (!length(plan$tables)) return(.manifest_empty())
    result <- do.call(rbind, lapply(plan$groups, function(group) {
        wrds_fetch_pq(group$tables, data_dir = plan$root, dry_run = dry_run,
                             wrds_id = wrds_id, col_types = group$col_types)
    }))
    .manifest_report_unreadable(result)
    result
}

#' @rdname check_data
#' @export
update_data <- function(dataset = NULL, archive = FALSE, dry_run = FALSE,
                        data_dir = Sys.getenv("DATA_DIR"), manifest = "data_manifest.toml",
                        wrds_id = NULL, section = "datasets") {
    .manifest_check_flag(archive, "archive")
    .manifest_check_flag(dry_run, "dry_run")
    plan <- .manifest_plan(dataset, manifest, data_dir, section)
    if (!length(plan$tables)) return(.manifest_empty())
    files <- .manifest_files(plan)
    eligible <- files$status != "unreadable"
    if (dry_run) {
        files$status[eligible] <- "planned"
        return(files)
    }
    for (group in plan$groups) {
        for (i in which(eligible & plan$tables %in% group$tables)) {
            wrds_update_pq(files$table[i], files$schema[i], data_dir = plan$root,
                                  archive = archive, wrds_id = wrds_id,
                                  col_types = group$col_types)
        }
    }
    # wrds_update_pq() returns the same path for a skip and a replacement.
    # Recheck the actual files instead of inferring a transfer from the path.
    .manifest_files(plan, report = FALSE)
}

.manifest_check_flag <- function(value, name) {
    if (!is.logical(value) || length(value) != 1L || is.na(value)) {
        stop("`", name, "` must be TRUE or FALSE.", call. = FALSE)
    }
}

.manifest_empty <- function() {
    message("No WRDS tables required.")
    tibble::tibble(schema = character(), table = character(),
                   status = character(), path = character())
}

.manifest_files <- function(plan, report = TRUE) {
    files <- pq_check(plan$tables, data_dir = plan$root)
    if (report) .manifest_report_unreadable(files)
    files[c("schema", "table", "status", "path")]
}

.manifest_report_unreadable <- function(files) {
    bad <- files$status == "unreadable"
    if (any(bad)) {
        message("Unreadable files left unchanged: ",
                paste(paste(files$schema[bad], files$table[bad], sep = "."), collapse = ", "))
    }
}

.manifest_plan <- function(dataset, manifest, data_dir, section) {
    groups <- .manifest_groups(dataset, manifest, section)
    tables <- unlist(lapply(groups, `[[`, "tables"), use.names = FALSE)
    if (!length(tables)) return(list(tables = character()))
    if (!is.character(data_dir) || length(data_dir) != 1L || is.na(data_dir) ||
        !nzchar(trimws(data_dir))) {
        stop("Set DATA_DIR or supply a nonempty `data_dir` for these WRDS tables.",
             call. = FALSE)
    }
    root <- pq_data_dir_info(data_dir)$data_dir
    if (file.exists(root) && !dir.exists(root)) {
        stop("The data directory points to a file.", call. = FALSE)
    }
    list(groups = groups, tables = tables, root = root)
}
