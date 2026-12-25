# Read the project's current manifest on each call. Empty TOML arrays are
# returned as NULL by RcppTOML, so check dataset names before looking up values.
.manifest_groups <- function(dataset, manifest, section) {
    if (!is.character(manifest) || length(manifest) != 1L || is.na(manifest) ||
        !file.exists(manifest) || dir.exists(manifest)) {
        stop("Open the project containing data_manifest.toml or supply its path in `manifest`.",
             call. = FALSE)
    }
    if (!is.character(section) || length(section) != 1L || is.na(section) ||
        !nzchar(trimws(section)) || section %in% c("wrds", "helpers")) {
        stop("Supply a section name other than wrds or helpers.", call. = FALSE)
    }
    data <- tryCatch(RcppTOML::parseTOML(manifest), error = function(e) {
        stop("Cannot parse ", manifest, ": ", conditionMessage(e), call. = FALSE)
    })
    datasets <- data[[section]]
    helpers <- data[["helpers"]]
    if ("helpers" %in% names(data) &&
        (!is.list(helpers) || (length(helpers) && is.null(names(helpers))))) {
        stop("Use a [helpers] section mapping dataset keys to tables.", call. = FALSE)
    }
    minimal <- !section %in% names(data)
    if (minimal) {
        if (!is.null(dataset) || section != "datasets") {
            stop("The manifest needs a [", section, "] section with named datasets.",
                 call. = FALSE)
        }
        if (length(helpers)) {
            stop("Each [helpers] entry must name a dataset in [", section, "].",
                 call. = FALSE)
        }
        if (!"wrds" %in% names(data)) {
            stop("The manifest needs [[wrds]] downloads or a named selection section.",
                 call. = FALSE)
        }
        wanted <- NULL
    } else {
        if (!is.list(datasets) || !length(names(datasets)) || any(!nzchar(names(datasets)))) {
            stop("The manifest needs a [", section, "] section with named datasets.", call. = FALSE)
        }
        if (!all(names(helpers) %in% names(datasets))) {
            stop("Each [helpers] entry must name a dataset in [", section, "].", call. = FALSE)
        }
        if (is.null(dataset)) {
            dataset <- names(datasets)
        } else {
            if (!is.character(dataset) || !length(dataset) || anyNA(dataset) || any(!nzchar(dataset))) {
                stop("Supply one or more dataset names.", call. = FALSE)
            }
            unknown <- setdiff(dataset, names(datasets))
            if (length(unknown)) {
                stop("Unknown dataset: ", paste(unknown, collapse = ", "),
                     ". Use a name from [", section, "].", call. = FALSE)
            }
        }
        for (tables in c(datasets, helpers)) {
            if (!is.null(tables)) .manifest_check_tables(tables)
        }
        wanted <- unique(unlist(c(datasets[dataset], helpers[dataset]), use.names = FALSE))
    }
    downloads <- data[["wrds"]]
    # RcppTOML represents an empty array as NULL and a table as a named list.
    if (!is.null(downloads) &&
        (!is.list(downloads) || !length(downloads) || !is.null(names(downloads)))) {
        stop("Use [[wrds]] download groups, not a [wrds] section.", call. = FALSE)
    }
    groups <- list()
    defined <- character()
    for (group in downloads) {
        if (!is.list(group) || !all(names(group) %in% c("tables", "options"))) {
            stop("Use only tables and options in each [[wrds]] group.", call. = FALSE)
        }
        tables <- group[["tables"]]
        .manifest_check_tables(tables)
        if (anyDuplicated(tables) || any(tables %in% defined)) {
            stop("Define each WRDS table in only one download group.", call. = FALSE)
        }
        defined <- c(defined, tables)
        types <- .manifest_col_types(tables, group[["options"]])
        selected <- if (minimal) tables else tables[tables %in% wanted]
        if (length(selected)) {
            groups[[length(groups) + 1L]] <- list(tables = selected, col_types = types)
        }
    }
    missing <- setdiff(unique(unlist(c(datasets, helpers), use.names = FALSE)), defined)
    if (length(missing)) {
        stop("No [[wrds]] download defined for ", paste(missing, collapse = ", "), ".",
             call. = FALSE)
    }
    groups
}

.manifest_check_tables <- function(tables) {
    if (!is.character(tables) || !length(tables) || anyNA(tables) ||
        any(!grepl("^[A-Za-z_][A-Za-z0-9_]*[.][A-Za-z_][A-Za-z0-9_]*$", tables))) {
        stop("Use schema.table names in the WRDS manifest.", call. = FALSE)
    }
}

# Translate the Python manifest's column declarations into an R named list.
# Never pass arbitrary options from a project to a downloader.
.manifest_col_types <- function(tables, options) {
    if (is.null(options)) return(NULL)
    if (length(tables) != 1L || !is.character(options) || length(options) %% 2L ||
        any(options[seq(1L, length(options), 2L)] != "--col-type")) {
        stop("Only --col-type column=type pairs on a single table are supported.",
             call. = FALSE)
    }
    pairs <- options[seq(2L, length(options), 2L)]
    if (any(!grepl("^[A-Za-z_][A-Za-z0-9_]*=[A-Za-z][A-Za-z0-9_]*$", pairs))) {
        stop("Expected --col-type column=type.", call. = FALSE)
    }
    columns <- sub("=.*", "", pairs)
    if (anyDuplicated(columns)) stop("Duplicate column type override.", call. = FALSE)
    types <- stats::setNames(as.list(sub(".*=", "", pairs)), columns)
    invisible(.normalize_arrow_col_types(types))
    types
}
