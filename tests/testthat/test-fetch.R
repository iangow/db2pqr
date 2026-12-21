test_that("planning and skipping files need no login or directory creation", {
  local_mocked_bindings(wrds_connect_dbi = function(...) stop("unexpected connection"))
  withr::local_envvar(DATA_DIR = NA_character_)
  expect_equal(nrow(wrds_fetch_pq(character())), 0)
  expect_error(wrds_fetch_pq("crsp.dsi"), "DATA_DIR")
  expect_error(wrds_fetch_pq("crsp.dsi", dry_run = NA), "dry_run")
  root <- tempfile()
  tables <- c("crsp.dsi", "comp.funda")
  expect_error(wrds_fetch_pq(tables, root, TRUE, col_types = list(x = "int32")), "one table")
  expect_error(wrds_fetch_pq("crsp.*", root, TRUE), "identifiers")
  plan <- wrds_fetch_pq(tables, root, dry_run = TRUE)
  expect_identical(plan$status, c("planned", "planned"))
  expect_false(dir.exists(root))
  file.create(root)
  expect_error(wrds_fetch_pq(tables, root), "points to a file")
})

test_that("fetch downloads missing files once and never refreshes or repairs", {
  root <- withr::local_tempdir()
  dir.create(file.path(root, "demo"))
  path <- file.path(root, "demo", "bad.parquet")
  writeLines("unreadable", path)
  arrow::write_parquet(data.frame(x = 1), file.path(root, "demo", "old.parquet"))
  logins <- 0L
  local_mocked_bindings(
    wrds_connect_dbi = function(wrds_id, prompt, save) {
      expect_identical(wrds_id, "example")
      expect_false(prompt)
      expect_false(save)
      logins <<- logins + 1L
      "test connection"
    },
    db_to_pq = function(table_name, schema, data_dir, out_file, con, col_types, tz,
                        chunk_size) {
      expect_identical(chunk_size, "8 MiB")
      expect_identical(con, "test connection")
      expect_true(table_name %in% c("new1", "new2"))
      expect_identical(tz, "UTC")
      dir.create(dirname(out_file), recursive = TRUE, showWarnings = FALSE)
      arrow::write_parquet(data.frame(x = 1:3), out_file)
    }
  )
  local_mocked_bindings(dbDisconnect = function(...) TRUE, .package = "DBI")
  tables <- c("demo.old", "demo.bad", "demo.new1", "other.new2")
  expect_identical(wrds_fetch_pq(tables, root, TRUE)$status,
                   c("present", "unreadable", "planned", "planned"))
  expect_identical(logins, 0L)
  result <- suppressMessages(wrds_fetch_pq(tables, root, wrds_id = "example",
                                            chunk_size = "8 MiB"))
  expect_identical(result$status, c("present", "unreadable", "downloaded", "downloaded"))
  expect_identical(wrds_fetch_pq(tables, root)$status,
                   c("present", "unreadable", "present", "present"))
  expect_identical(logins, 1L)
  expect_identical(readLines(path), "unreadable")
  expect_equal(pq_check(tables, root)$n_rows, c(1, NA, 3, 3))
})

test_that("fetch protects a file that appeared during a transfer", {
  dir <- withr::local_tempdir()
  path <- file.path(dir, "data.parquet")
  local_mocked_bindings(db_to_pq = function(..., out_file, col_types) {
    expect_identical(col_types, list(id = "int32"))
    writeLines("winner", path)
    writeLines("loser", out_file)
  })
  expect_error(.fetch_table(NULL, "demo", "data", dir, path, list(id = "int32")),
               "competing download")
  expect_identical(readLines(path), "winner")
  expect_identical(list.files(dir, all.files = TRUE, no.. = TRUE), "data.parquet")
})

test_that("fetch can publish on volumes without hard links", {
  dir <- withr::local_tempdir()
  path <- file.path(dir, "test.parquet")
  source <- file.path(dir, "staged")
  lock <- file.path(dir, ".test.parquet.lock")
  writeLines("complete", source)
  dir.create(lock)
  expect_error(.install_without_links(source, path), "another fetch")
  expect_false(file.exists(path))
  expect_true(dir.exists(lock))
  unlink(lock, recursive = TRUE)
  expect_identical(.install_without_links(source, path), path)
  expect_identical(readLines(path), "complete")
  expect_false(dir.exists(lock))
  expect_false(file.exists(source))
})
