test_that("stream failures leave the active file intact and remove temporary output", {
  root <- withr::local_tempdir()
  path <- file.path(root, "active.parquet")
  expect_error(.write_parquet_chunks(function() NULL, path, 1L, NULL, NULL), "0 rows")
  expect_false(file.exists(path))
  writeLines("original", path)
  calls <- 0L
  fail_after_first <- function() {
    calls <<- calls + 1L
    if (calls > 1L) stop("transfer interrupted")
    arrow::Table$create(data.frame(id = 1L))
  }
  expect_error(.write_parquet_chunks(fail_after_first, path, 1L, NULL, NULL), "interrupted")
  expect_identical(readLines(path), "original")
  expect_identical(list.files(root, all.files = TRUE, no.. = TRUE), "active.parquet")

  local_mocked_bindings(.parquet_footer = function(path) list(n_rows = 0))
  once <- function() {
    calls <<- calls + 1L
    if (calls == 3L) arrow::Table$create(data.frame(id = 2L))
  }
  expect_error(.write_parquet_chunks(once, path, 1L, NULL, NULL), "row count")
  expect_identical(readLines(path), "original")
  expect_identical(list.files(root, all.files = TRUE, no.. = TRUE), "active.parquet")
})

test_that("DBI and Arrow transfers validate complete results before publication", {
  skip_if_not_installed("duckdb")
  skip_if_not_installed("nanoarrow")
  root <- withr::local_tempdir()
  con <- DBI::dbConnect(duckdb::duckdb(),
                        config = list(threads = 1, home_directory = root))
  on.exit(DBI::dbDisconnect(con, shutdown = TRUE))
  path <- file.path(root, "result.parquet")
  for (writer in list(sql_to_pq, sql_to_pq_adbc)) {
    writer(con, "SELECT * FROM range(10000) AS t(id)", path, chunk_size = 1000L,
           metadata = list(last_modified = "example"), col_types = list(id = "int32"))
    footer <- .parquet_footer(path)
    expect_equal(footer$n_rows, 10000)
    expect_identical(footer$last_modified, "example")
    expect_identical(arrow::read_parquet(path)$id, 0:9999)
    expect_error(writer(con, "SELECT 1 WHERE FALSE", path), "0 rows")
    expect_identical(arrow::read_parquet(path)$id, 0:9999)
  }
})

test_that("WRDS archives are made after a successful transfer and can be restored", {
  skip_if_not_installed("duckdb")
  root <- withr::local_tempdir()
  local_mocked_bindings(.wrds_connect_dbi = function(...) {
    DBI::dbConnect(duckdb::duckdb(), config = list(threads = 1, home_directory = root))
  })
  run <- function(sql) {
    suppressMessages(wrds_sql_to_pq(sql, "daily", "demo", data_dir = root, archive = TRUE,
                                   modified = "Last modified: 03/15/2024 14:30:00"))
  }
  path <- run("SELECT 1 AS id")
  archive <- file.path(root, "demo", "archive")
  expect_error(run("SELECT 2 AS id WHERE FALSE"), "0 rows")
  expect_false(dir.exists(archive))
  expect_identical(arrow::read_parquet(path)$id, 1L)
  expect_identical(run("SELECT 2 AS id"), path)
  expect_identical(run("SELECT 3 AS id"), path)
  expect_identical(arrow::read_parquet(path)$id, 3L)
  files <- pq_last_modified("daily", "demo", data_dir = root, archive = TRUE)
  expect_setequal(files$file_name, c("daily_20240315T183000Z", "daily_20240315T183000Z_2"))
  suppressMessages(pq_restore("daily_20240315T183000Z_2", "demo", data_dir = root))
  expect_identical(arrow::read_parquet(path)$id, 2L)
  expect_length(list.files(archive), 2L)
  expect_identical(arrow::read_parquet(file.path(archive, "daily_20240315T183000Z.parquet"))$id, 1L)
})

test_that("an unsuccessful replacement restores the previous file", {
  root <- withr::local_tempdir()
  path <- file.path(root, "active.parquet")
  writeLines("original", path)
  expect_error(suppressMessages(.write_with_archive(path, TRUE, "archive", function(...) NULL)),
               "Could not install")
  expect_identical(readLines(path), "original")
  expect_length(list.files(file.path(root, "archive")), 0)
  expect_identical(.restore_table_basename("data_unknown_modified_2"), "data")
  expect_identical(.restore_table_basename("data_unknown"), "data")
})

test_that("failed WRDS table updates leave the active file in place", {
  dir <- withr::local_tempdir()
  path <- file.path(dir, "current.parquet")
  arrow::write_parquet(data.frame(id = 1L), path)
  local_mocked_bindings(
    .wrds_connect_dbi = function(...) "test connection",
    db_to_pq = function(..., out_file) {
      expect_false(identical(out_file, path))
      expect_true(file.exists(path))
      writeLines("incomplete", out_file)
      stop("connection lost")
    }
  )
  local_mocked_bindings(dbDisconnect = function(...) TRUE,
                        dbGetQuery = function(...) data.frame(comment = NA_character_),
                        .package = "DBI")
  expect_error(suppressMessages(wrds_update_pq("current", "demo", data_dir = dir,
                                             out_file = path, force = TRUE, archive = TRUE)),
               "connection lost")
  expect_identical(arrow::read_parquet(path)$id, 1L)
  expect_identical(list.files(dir, all.files = TRUE, no.. = TRUE), "current.parquet")
})
