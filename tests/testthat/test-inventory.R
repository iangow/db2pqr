test_that("directory diagnostics report the active setting without changing it", {
  withr::local_envvar(DATA_DIR = NA_character_)
  expect_identical(pq_data_dir_info()$source, "cwd")
  expect_identical(pq_data_dir_info()$data_dir, normalizePath(getwd(), winslash = "/"))
  root <- tempfile()
  withr::local_envvar(DATA_DIR = root)
  expect_identical(pq_data_dir_info()$source, "DATA_DIR")
  expect_false(pq_data_dir_info()$exists)
  expect_identical(pq_data_dir_info(".")$source, "argument")
  expect_true(pq_data_dir_info(".")$exists)
  expect_identical(Sys.getenv("DATA_DIR"), root)
  expect_false(dir.exists(root))
  expect_error(pq_data_dir_info(NA_character_), "single path")
})

test_that("inventory and checks distinguish missing files, bad footers and missing dates", {
  root <- withr::local_tempdir()
  dir.create(file.path(root, "comp", "archive"), recursive = TRUE)
  dir.create(file.path(root, "crsp"))
  df <- data.frame(x = 1:3, y = letters[1:3])
  tab <- arrow::Table$create(df)
  modified <- "Last modified: 03/15/2024 14:30:00"
  dated <- tab$ReplaceSchemaMetadata(list(last_modified = modified))
  arrow::write_parquet(dated, file.path(root, "crsp", "dsi.parquet"))
  arrow::write_parquet(df, file.path(root, "comp", "funda.parquet"))
  writeLines("broken", file.path(root, "comp", "bad.parquet"))
  file.create(file.path(root, "comp", "archive", "old.parquet"))
  file.create(file.path(root, "comp", ".hidden.parquet"))
  file.create(file.path(root, "comp", "other.txt"))

  check <- pq_check(c("comp.funda", "comp.company", "comp.bad", "crsp.dsi", "crsp.dsi"), root)
  expect_identical(check$status, c("present", "missing", "unreadable", "present"))
  expect_identical(check$table, c("funda", "company", "bad", "dsi"))
  expect_equal(check$n_rows, c(3, NA, NA, 3))
  expect_equal(check$n_columns, c(2, NA, NA, 2))
  expect_true(check$size_bytes[1] > 0)
  expect_identical(which(!is.na(check$error)), 3L)
  expect_identical(check$last_modified, c(NA_character_, NA, NA, modified))

  expect_identical(pq_inventory(data_dir = root)$table, c("bad", "funda", "dsi"))
  expect_identical(pq_inventory("crsp", root), check[4, ])
  expect_identical(pq_check(character(), root), pq_inventory("empty", root))
  expect_identical(pq_check(character(), root), pq_inventory(data_dir = tempfile()))
})

test_that("path components and incomplete specifications are rejected", {
  for (name in c("foo", ".foo", "a.", "a.b.c", "a./b", "a.b\\c", "a. b", NA)) {
    expect_error(pq_check(name, tempdir()))
  }
  expect_error(pq_inventory("..", tempdir()))
  expect_error(pq_inventory(c("x", "y"), tempdir()))
})

test_that("directories and dangling links are left alone", {
  root <- withr::local_tempdir()
  dir.create(file.path(root, "demo", "data.parquet"), recursive = TRUE)
  expect_identical(pq_check("demo.data", root)$status, "unreadable")
  skip_on_os("windows")
  path <- file.path(root, "demo", "link.parquet")
  expect_true(file.symlink(tempfile(), path))
  expect_identical(wrds_fetch_pq("demo.link", root)$status, "unreadable")
  expect_true(utils::file_test("-L", path))
})

test_that("WRDS diagnostics are offline and omit credentials", {
  withr::local_envvar(WRDS_ID = NA_character_, WRDS_USER = NA_character_,
                     WRDS_PASSWORD = NA_character_, PGPASSWORD = NA_character_)
  file <- tempfile()
  writeLines("*:9737:wrds:example_id:private_value", file)
  local_mocked_bindings(wrds_get_username = function(...) stop("keyring lookup"),
                        wrds_connect_dbi = function(...) stop("connection"))
  first <- wrds_doctor(tempdir(), passfile = file)
  expect_false(first$wrds_id_set)
  expect_false(first$wrds_pgpass_entry)
  expect_false(first$wrds_password_set)
  withr::local_envvar(WRDS_ID = "example_id", PGPASSFILE = file, PGPASSWORD = "private_value")
  info <- wrds_doctor(tempdir())
  expect_true(info$wrds_id_set)
  expect_true(info$wrds_pgpass_entry)
  expect_true(info$wrds_password_set)
  expect_false(wrds_doctor(tempdir(), "another_user")$wrds_pgpass_entry)
  expect_false(any(grepl("example_id|private_value", unlist(info))))
  expect_identical(readLines(file), "*:9737:wrds:example_id:private_value")
})
