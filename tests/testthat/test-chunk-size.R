test_that("chunk sizes distinguish byte targets from row counts", {
  expect_identical(.resolve_chunk_size(NULL, "dbi"), "64 MiB")
  expect_identical(.resolve_chunk_size(NULL, "adbc"), 250000L)
  for (method in c("dbi", "adbc")) {
    expect_identical(.resolve_chunk_size(120000, method), 120000L)
    expect_identical(.resolve_chunk_size("32 MiB", method), "32 MiB")
  }
  expect_equal(.chunk_bytes("64 MiB"), 64 * 1024^2)
  expect_equal(.chunk_bytes(" 1.5kib "), 1536)
  expect_equal(.chunk_bytes("2 GiB"), 2 * 1024^3)
  expect_equal(.chunk_bytes("1 B"), 1)
  expect_equal(.chunk_bytes("2 KB"), 2000)
  expect_equal(.chunk_bytes("3 MB"), 3e6)
  expect_equal(.chunk_bytes("4 GB"), 4e9)
})

test_that("invalid sizes fail before connection, discovery or output creation", {
  root <- tempfile()
  for (bad in list(0, -1, 2.5, NA, Inf, NaN, TRUE, 2^31, integer(), 1:2,
                   list(5000L), matrix(20L),
                   "", "42", "0 MiB", "0.2 B", "5 MB extra", "2 XB", "1e2 KiB",
                   "999999999999 GB", c("1 MiB", "2 MiB"), NA_character_)) {
    expect_error(wrds_update_pq("dsi", "crsp", data_dir = root, chunk_size = bad),
                 "chunk_size")
  }
  expect_error(wrds_sql_to_pq("SELECT 1", "one", "demo", chunk_size = "3",
                             transfer_method = "adbc"), "chunk_size")
  expect_error(wrds_schema_to_pq("demo", chunk_size = "bad"), "chunk_size")
  expect_error(db_schema_to_pq("demo", chunk_size = "bad"), "chunk_size")
  expect_error(db_to_pq("dsi", "crsp", chunk_size = "bad"), "chunk_size")
  expect_error(wrds_fetch_pq("crsp.dsi", root, chunk_size = "bad"), "chunk_size")
  expect_false(dir.exists(root))
})

test_that("DBI sizes subsequent fetches from the first batch of a single query", {
  root <- withr::local_tempdir()
  path <- file.path(root, "example.parquet")
  data <- data.frame(id = 1:2300, name = sprintf("name-%08d", 1:2300))
  sent <- cleared <- 0L
  offset <- 0L
  sizes <- integer()
  local_mocked_bindings(
    dbSendQuery = function(conn, statement, ...) {
      sent <<- sent + 1L
      "result"
    },
    dbFetch = function(res, n, ...) {
      sizes <<- c(sizes, n)
      index <- offset + seq_len(min(n, nrow(data) - offset))
      offset <<- offset + length(index)
      data[index, , drop = FALSE]
    },
    dbClearResult = function(...) cleared <<- cleared + 1L,
    .package = "DBI"
  )
  pilot <- data[1:1024, , drop = FALSE]
  target <- floor(32 * 1024 * 1024 / as.numeric(object.size(pilot)))
  expect_gt(target, 1)
  expect_lt(target, 1024)
  sql_to_pq(NULL, "SELECT * FROM demo", path, chunk_size = "32 KiB")
  expect_identical(sent, 1L)
  expect_identical(cleared, 1L)
  expect_identical(sizes[1], 1024L)
  expect_true(all(sizes[-1] == target))
  expect_equal(as.data.frame(arrow::read_parquet(path)), data)
  expect_identical(.dbi_fetch_rows(pilot, 1), 1L)
  expect_identical(.dbi_fetch_rows(pilot, 1024^3), 100000L)
})

test_that("DBI defaults retain short results and numeric limits bypass sampling", {
  skip_if_not_installed("duckdb")
  root <- withr::local_tempdir()
  con <- DBI::dbConnect(duckdb::duckdb(), config = list(home_directory = root))
  on.exit(DBI::dbDisconnect(con, shutdown = TRUE))
  path <- file.path(root, "out.parquet")
  sql <- "SELECT i::INTEGER AS id FROM range(30) t(i)"
  sql_to_pq(con, sql, path)
  expect_identical(arrow::read_parquet(path)$id, 0:29)
  sql_to_pq(con, sql, path, chunk_size = 7L)
  expect_equal(arrow::ParquetFileReader$create(path)$num_row_groups, 5)
  expect_identical(arrow::read_parquet(path)$id, 0:29)
  expect_error(sql_to_pq(con, "SELECT 1 WHERE FALSE", path), "0 rows")
  expect_identical(arrow::read_parquet(path)$id, 0:29)
})

test_that("ADBC only sets explicit hints and sets them before fetching", {
  events <- character()
  limit <- NULL
  local_mocked_bindings(
    dbSendQueryArrow = function(...) "result",
    dbFetchArrowChunk = function(...) {
      events <<- c(events, "fetch")
      NULL
    },
    dbClearResult = function(...) events <<- c(events, "clear"),
    .package = "DBI"
  )
  local_mocked_bindings(
    .nanoarrow_num_rows = function(...) 0L,
    .set_adbc_batch_hint = function(res, bytes) {
      expect_identical(res, "result")
      expect_equal(bytes, 32 * 1024^2)
      events <<- c(events, "hint")
    },
    .write_parquet_chunks = function(fetch, out_file, chunk_size, ...) {
      limit <<- chunk_size
      fetch()
    }
  )
  sql_to_pq_adbc(NULL, "query", "out")
  expect_identical(events, c("fetch", "clear"))
  expect_identical(limit, 250000L)
  events <- character()
  sql_to_pq_adbc(NULL, "query", "out", chunk_size = 5000L)
  expect_identical(events, c("fetch", "clear"))
  expect_identical(limit, 5000L)
  events <- character()
  sql_to_pq_adbc(NULL, "query", "out", chunk_size = "32 MiB")
  expect_identical(events, c("hint", "fetch", "clear"))
  expect_identical(limit, 250000L)
})

test_that("a rejected ADBC size hint clears the result before any fetch", {
  cleared <- FALSE
  local_mocked_bindings(
    dbSendQueryArrow = function(...) "result",
    dbFetchArrowChunk = function(...) stop("unexpected fetch"),
    dbClearResult = function(...) cleared <<- TRUE,
    .package = "DBI"
  )
  local_mocked_bindings(.set_adbc_batch_hint = function(...) stop("unsupported hint"))
  expect_error(sql_to_pq_adbc(NULL, "query", "out", chunk_size = "64 MiB"),
               "unsupported hint")
  expect_true(cleared)
})
