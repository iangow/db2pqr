project_manifest <- function(root, lines = NULL) {
    if (is.null(lines)) lines <- c(
        '[[wrds]]',
        'tables = ["crsp.ccmxpf_lnkhist"]',
        'options = ["--col-type", "lpermno=int32", "--col-type", "lpermco=int32"]',
        '[[wrds]]',
        'tables = ["comp.funda", "crsp.dsi", "comp.company", "crsp.unused"]',
        '[helpers]',
        'pead = ["crsp.dsi", "comp.funda"]',
        '[datasets]',
        'r-intro = []',
        'pead = ["comp.funda", "crsp.ccmxpf_lnkhist"]',
        'fin-state = ["comp.company", "comp.funda"]'
    )
    path <- file.path(root, "data_manifest.toml")
    writeLines(lines, path)
    path
}

test_that("datasets without WRDS tables need only a manifest", {
    root <- withr::local_tempdir()
    withr::local_dir(root)
    withr::local_envvar(DATA_DIR = NA_character_)
    project_manifest(root)
    for (fun in list(check_data, fetch_data, update_data)) {
        expect_message(empty <- fun("r-intro"), "No WRDS tables")
        expect_equal(nrow(empty), 0)
        expect_identical(names(empty), c("schema", "table", "status", "path"))
    }
    expect_identical(list.files(), "data_manifest.toml")
    project_manifest(root, c("[datasets]", "only = []"))
    expect_message(check_data(), "No WRDS tables")
    expect_error(check_data("r-intro"), "Unknown dataset")
})

test_that("a missing manifest and unknown datasets give actionable errors", {
    expect_error(check_data(manifest = tempfile()), "data_manifest.toml")
    manifest <- project_manifest(withr::local_tempdir())
    expect_error(fetch_data(c("pead", "unknown"), manifest = manifest), "Unknown dataset: unknown")
    expect_error(update_data(character(), manifest = manifest), "dataset names")
    expect_error(check_data(NA_character_, manifest = manifest), "dataset names")
    expect_error(update_data(archive = NA), "archive")
    expect_error(fetch_data(dry_run = 1), "dry_run")
    expect_error(update_data(dry_run = NA), "dry_run")
})

test_that("invalid manifest entries fail before any transfer", {
    root <- withr::local_tempdir()
    bad <- function(lines) {
        fetch_data(manifest = project_manifest(root, lines), data_dir = root)
    }
    dataset <- c("[datasets]", 'a = ["comp.funda"]')
    wrds <- c("[[wrds]]", 'tables = ["comp.funda"]')
    expect_error(bad("[datasets"), "Cannot parse")
    expect_error(bad(character()), "manifest needs")
    expect_error(bad(dataset), "No .*download defined")
    expect_error(bad(c(dataset, "[helpers]", 'b = ["crsp.dsi"]')), "helpers")
    expect_error(bad(c(wrds, wrds, dataset)), "only one")
    expect_error(bad(c("[datasets]", 'a = ["../data.funda"]')), "schema.table")
    expect_error(bad(c(wrds, "force = true", dataset)), "only tables")
    expect_error(bad(c(wrds, 'options = ["--force", "x=int32"]', dataset)), "col-type")
    expect_error(bad(c(wrds, 'options = ["--col-type", "x"]', dataset)), "column=type")
    expect_error(bad(c(wrds, 'options = ["--col-type", "x=not_a_type"]', dataset)),
                 "[Tt]ype")
    expect_error(bad(c(wrds, 'options = ["--col-type", "x=int32", "--col-type", "x=int8"]',
                       dataset)), "Duplicate column")
    expect_error(bad(c("[[wrds]]", 'tables = ["comp.funda", "crsp.dsi"]',
                       'options = ["--col-type", "x=int32"]', dataset)), "single table")
})

test_that("previews combine direct and helper tables once and preserve group order", {
    root <- withr::local_tempdir()
    withr::local_dir(root)
    project_manifest(root)
    withr::local_envvar(DATA_DIR = NA_character_)
    for (fun in list(check_data, fetch_data, update_data)) {
        expect_error(fun("pead"), "Set DATA_DIR")
    }
    expect_error(fetch_data("pead", data_dir = "data_manifest.toml"), "points to a file")
    withr::local_envvar(DATA_DIR = "./data")
    local_mocked_bindings(wrds_connect_dbi = function(...) stop("unexpected login"),
                          wrds_update_pq = function(...) stop("unexpected update"),
                          .package = "db2pq")
    expect_message(files <- check_data("pead"), "db2pq::fetch_data", fixed = TRUE)
    expect_identical(files$table, c("ccmxpf_lnkhist", "funda", "dsi"))
    expect_true(all(files$status == "missing"))
    expect_error(check_data("pead.qmd"), "Unknown dataset")
    expect_error(check_data("pead-pq.qmd"), "Unknown dataset")
    whole <- fetch_data(dry_run = TRUE)
    expect_identical(whole$table, c(files$table, "company"))
    expect_true(all(whole$status == "planned"))
    several <- update_data(c("pead", "fin-state", "pead"), dry_run = TRUE)
    expect_identical(several, whole)
    expect_false(dir.exists("data"))
})

test_that("local files determine what fetches and updates will touch", {
    root <- withr::local_tempdir()
    withr::local_dir(root)
    withr::local_envvar(DATA_DIR = tempfile())
    project_manifest(root)
    dir.create("comp")
    arrow::write_parquet(data.frame(id = 1L), "comp/funda.parquet")
    writeLines("bad", "comp/company.parquet")
    local_mocked_bindings(wrds_connect_dbi = function(...) stop("unexpected login"),
                          .package = "db2pq")
    expect_message(files <- check_data("fin-state", data_dir = root), "comp.company")
    expect_identical(files$status, c("present", "unreadable"))
    expect_message(fetched <- fetch_data("fin-state", data_dir = root), "comp.company")
    expect_identical(files, fetched)
    expect_message(planned <- update_data("fin-state", data_dir = root, dry_run = TRUE),
                   "comp.company")
    expect_identical(planned$status, c("planned", "unreadable"))
    expect_message(mixed <- fetch_data(dry_run = TRUE, data_dir = root), "comp.company")
    expect_identical(mixed$status, c("planned", "present", "planned", "unreadable"))
    expect_identical(readLines("comp/company.parquet"), "bad")
})

test_that("downloads receive the intended column types and updates respect archive", {
    root <- withr::local_tempdir()
    withr::local_dir(root)
    withr::local_envvar(DATA_DIR = root)
    project_manifest(root)
    dir.create("comp")
    writeLines("keep", "comp/company.parquet")
    types <- list(lpermno = "int32", lpermco = "int32")
    fetched <- list()
    updated <- list()
    local_mocked_bindings(
        wrds_fetch_pq = function(tables, data_dir, dry_run, wrds_id, col_types) {
            expect_identical(wrds_id, "test")
            expect_false(dry_run)
            fetched[[length(fetched) + 1L]] <<- list(tables, col_types)
            tibble::tibble(schema = sub("[.].*", "", tables), table = sub(".*[.]", "", tables),
                           status = "downloaded", path = data_dir)
        },
        wrds_update_pq = function(table_name, schema, data_dir, archive, wrds_id, col_types) {
            expect_true(archive)
            expect_identical(wrds_id, "test")
            updated[[length(updated) + 1L]] <<- list(paste(schema, table_name, sep = "."), col_types)
            dir.create(file.path(data_dir, schema), showWarnings = FALSE)
            path <- file.path(data_dir, schema, paste0(table_name, ".parquet"))
            arrow::write_parquet(data.frame(id = 1L), path)
            invisible(path)
        }, .package = "db2pq"
    )
    result <- fetch_data("pead", wrds_id = "test")
    expect_identical(fetched, list(list("crsp.ccmxpf_lnkhist", types),
                                   list(c("comp.funda", "crsp.dsi"), NULL)))
    expect_identical(result$status, rep("downloaded", 3))
    expect_message(result <- update_data(archive = TRUE, wrds_id = "test"), "comp.company")
    expect_identical(updated, list(list("crsp.ccmxpf_lnkhist", types),
                                   list("comp.funda", NULL), list("crsp.dsi", NULL)))
    expect_identical(result$status, c(rep("present", 3), "unreadable"))
    expect_identical(readLines("comp/company.parquet"), "keep")
})

test_that("custom selection sections use exact keys, including literal filenames", {
    root <- withr::local_tempdir()
    path <- project_manifest(root, c('[[wrds]]', 'tables = ["comp.funda"]',
                                    '[tasks]', 'analysis = ["comp.funda"]',
                                    '"analysis-pq.qmd" = []'))
    local_mocked_bindings(wrds_connect_dbi = function(...) stop("unexpected login"))
    expect_error(check_data("analysis", manifest = path), "datasets")
    expect_error(check_data("analysis.qmd", manifest = path, section = "tasks"),
                 "Unknown dataset")
    expect_message(empty <- check_data("analysis-pq.qmd", manifest = path,
                                       section = "tasks", data_dir = NA_character_),
                   "No WRDS tables")
    expect_equal(nrow(empty), 0L)
    files <- fetch_data("analysis", manifest = path, section = "tasks",
                        data_dir = file.path(root, "data"), dry_run = TRUE)
    expect_identical(files$table, "funda")
    expect_identical(files$status, "planned")
    expect_false(dir.exists(file.path(root, "data")))
    for (bad in list(NULL, NA_character_, "", "helpers", "wrds", c("a", "b"))) {
        expect_error(check_data(manifest = path, section = bad), "section name")
    }
})

test_that("the whole manifest is validated before any transfer", {
    root <- withr::local_tempdir()
    path <- project_manifest(root, c('[[wrds]]', 'tables = ["comp.funda"]',
                                    '[datasets]', 'ok = ["comp.funda"]',
                                    'bad = ["crsp.dsi"]'))
    local_mocked_bindings(wrds_fetch_pq = function(...) stop("unexpected transfer"),
                          wrds_update_pq = function(...) stop("unexpected update"))
    for (fun in list(check_data, fetch_data, update_data)) {
        expect_error(fun("ok", manifest = path, data_dir = root), "No .*download defined")
    }
})

test_that("missing-file guidance contains an executable preview with actual values", {
    root <- withr::local_tempdir()
    path <- project_manifest(root)
    hints <- character()
    withCallingHandlers(check_data("pead", manifest = path, data_dir = root),
                        message = function(m) {
                            hints <<- c(hints, conditionMessage(m))
                            invokeRestart("muffleMessage")
                        })
    preview <- sub(".*preview with\\n", "", hints[[1]])
    result <- eval(parse(text = preview))
    expect_identical(result$table, c("ccmxpf_lnkhist", "funda", "dsi"))
    expect_true(all(result$status == "planned"))
})

test_that("minimal manifests select every download group without named selections", {
    root <- withr::local_tempdir()
    path <- project_manifest(root, c('[[wrds]]', 'tables = ["crsp.ccmxpf_lnkhist"]',
                                    'options = ["--col-type", "lpermno=int32"]',
                                    '[[wrds]]', 'tables = ["comp.funda", "crsp.dsi"]'))
    data <- file.path(root, "data")
    withr::local_envvar(DATA_DIR = NA_character_)
    local_mocked_bindings(wrds_connect_dbi = function(...) stop("unexpected login"),
                          wrds_update_pq = function(...) stop("unexpected update"))
    for (fun in list(check_data, fetch_data, update_data)) {
        expect_error(fun(manifest = path), "Set DATA_DIR")
        expect_error(fun("analysis", manifest = path, data_dir = data), "named datasets")
        expect_error(fun(manifest = path, section = "chapters", data_dir = data), "chapters")
    }
    expect_message(files <- check_data(manifest = path, data_dir = data), "db2pq::fetch_data")
    expect_identical(files$table, c("ccmxpf_lnkhist", "funda", "dsi"))
    expect_identical(files$schema, c("crsp", "comp", "crsp"))
    expect_true(all(files$status == "missing"))
    preview <- fetch_data(manifest = path, data_dir = data, dry_run = TRUE)
    expect_identical(preview$table, files$table)
    expect_true(all(preview$status == "planned"))
    expect_identical(update_data(manifest = path, data_dir = data, dry_run = TRUE), preview)
    expect_false(dir.exists(data))
})

test_that("empty minimal manifests need no directory or credentials", {
    root <- withr::local_tempdir()
    withr::local_envvar(DATA_DIR = NA_character_)
    for (lines in list("wrds = []", c("wrds = []", "[helpers]"))) {
        path <- project_manifest(root, lines)
        for (fun in list(check_data, fetch_data, update_data)) {
            expect_message(result <- fun(manifest = path), "No WRDS tables")
            expect_equal(nrow(result), 0L)
            expect_identical(names(result), c("schema", "table", "status", "path"))
        }
    }
    expect_identical(list.files(root), "data_manifest.toml")
})

test_that("minimal manifests keep validation before any transfer", {
    root <- withr::local_tempdir()
    data <- file.path(root, "data")
    local_mocked_bindings(wrds_fetch_pq = function(...) stop("unexpected transfer"),
                          wrds_update_pq = function(...) stop("unexpected update"))
    invalid <- list(
        list(character(), "manifest needs"),
        list(c('[wrds]', 'tables = ["comp.funda"]'), "download groups"),
        list('wrds = {}', "download groups"),
        list(c('[[wrds]]', 'tables = ["comp.funda"]', '[datasets]'), "named datasets"),
        list(c('[[wrds]]', 'tables = ["comp.funda"]', '[[wrds]]',
               'tables = ["comp.funda"]'), "only one"),
        list(c('[[wrds]]', 'tables = ["../comp.funda"]'), "schema.table"),
        list(c('[[wrds]]', 'tables = ["comp.funda"]', 'force = true'), "only tables"),
        list(c('[[wrds]]', 'tables = ["comp.funda"]',
               'options = ["--force", "true"]'), "col-type"),
        list(c('[[wrds]]', 'tables = ["comp.funda"]',
               'options = ["--col-type", "x=not_a_type"]'), "[Tt]ype"),
        list(c('[[wrds]]', 'tables = ["comp.funda"]',
               '[helpers]', 'analysis = []'), "helpers"),
        list(c('helpers = []', '[[wrds]]', 'tables = ["comp.funda"]'), "helpers")
    )
    for (case in invalid) {
        path <- project_manifest(root, case[[1]])
        expect_error(fetch_data(manifest = path, data_dir = data), case[[2]])
        expect_error(update_data(manifest = path, data_dir = data), case[[2]])
    }
    expect_false(dir.exists(data))
})

test_that("empty helper sections remain valid with named selections", {
    root <- withr::local_tempdir()
    path <- project_manifest(root, c('[[wrds]]', 'tables = ["comp.funda"]',
                                    '[datasets]', 'intro = []', '[helpers]'))
    withr::local_envvar(DATA_DIR = NA_character_)
    local_mocked_bindings(wrds_fetch_pq = function(...) stop("unexpected transfer"),
                          wrds_update_pq = function(...) stop("unexpected update"))
    expect_message(result <- check_data("intro", manifest = path), "No WRDS tables")
    expect_equal(nrow(result), 0L)
    # An empty named selection must not fall back to all download groups.
    expect_message(result <- fetch_data(manifest = path), "No WRDS tables")
    expect_equal(nrow(result), 0L)
    expect_message(result <- update_data(manifest = path), "No WRDS tables")
    expect_equal(nrow(result), 0L)
})

test_that("minimal fetches and updates preserve download order and type overrides", {
    root <- withr::local_tempdir()
    path <- project_manifest(root, c('[[wrds]]', 'tables = ["crsp.ccmxpf_lnkhist"]',
                                    'options = ["--col-type", "lpermno=int32"]',
                                    '[[wrds]]', 'tables = ["comp.funda", "crsp.dsi"]'))
    types <- list(lpermno = "int32")
    fetched <- updated <- list()
    local_mocked_bindings(
        wrds_fetch_pq = function(tables, data_dir, dry_run, wrds_id, col_types) {
            expect_false(dry_run)
            expect_identical(wrds_id, "test")
            expect_identical(normalizePath(data_dir), normalizePath(root))
            fetched[[length(fetched) + 1L]] <<- list(tables, col_types)
            tibble::tibble(schema = sub("[.].*", "", tables), table = sub(".*[.]", "", tables),
                           status = "downloaded", path = data_dir)
        },
        wrds_update_pq = function(table_name, schema, data_dir, archive, wrds_id, col_types) {
            expect_true(archive)
            expect_identical(wrds_id, "test")
            updated[[length(updated) + 1L]] <<- list(paste(schema, table_name, sep = "."), col_types)
            dir.create(file.path(data_dir, schema), showWarnings = FALSE)
            arrow::write_parquet(data.frame(id = 1L),
                                 file.path(data_dir, schema, paste0(table_name, ".parquet")))
            invisible(NULL) # Verify status from files, not the updater's return value.
        }
    )
    result <- fetch_data(manifest = path, data_dir = root, wrds_id = "test")
    expect_identical(fetched, list(list("crsp.ccmxpf_lnkhist", types),
                                   list(c("comp.funda", "crsp.dsi"), NULL)))
    expect_identical(result$status, rep("downloaded", 3))
    result <- update_data(manifest = path, data_dir = root, wrds_id = "test", archive = TRUE)
    expect_identical(updated, list(list("crsp.ccmxpf_lnkhist", types),
                                   list("comp.funda", NULL), list("crsp.dsi", NULL)))
    expect_identical(result$status, rep("present", 3))
})

test_that("minimal manifests leave readable and unreadable local files intact", {
    root <- withr::local_tempdir()
    path <- project_manifest(root, c('[[wrds]]', 'tables = ["comp.funda", "comp.company"]'))
    dir.create(file.path(root, "comp"))
    arrow::write_parquet(data.frame(id = 1L), file.path(root, "comp", "funda.parquet"))
    broken <- file.path(root, "comp", "company.parquet")
    writeLines("keep", broken)
    local_mocked_bindings(wrds_connect_dbi = function(...) stop("unexpected login"),
                          wrds_update_pq = function(...) stop("unexpected update"))
    expect_message(result <- fetch_data(manifest = path, data_dir = root), "comp.company")
    expect_identical(result$status, c("present", "unreadable"))
    expect_message(preview <- update_data(manifest = path, data_dir = root, dry_run = TRUE),
                   "comp.company")
    expect_identical(preview$status, c("planned", "unreadable"))
    expect_identical(readLines(broken), "keep")
})
