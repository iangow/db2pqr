# Keep authentication unit tests independent of the machine running them.
# Tests override these guards when exercising a mocked connection or keyring.
local_auth_environment <- function(env = parent.frame()) {
  root <- withr::local_tempdir(.local_envir = env)
  withr::local_envvar(
    WRDS_ID = NA_character_, WRDS_USER = NA_character_,
    WRDS_PASSWORD = NA_character_, PGPASSWORD = NA_character_,
    PGPASSFILE = file.path(root, "pgpass"), .local_envir = env
  )
  testthat::local_mocked_bindings(
    key_get = function(...) stop("Unexpected keyring lookup in authentication test"),
    .package = "keyring", .env = env
  )
  testthat::local_mocked_bindings(
    dbConnect = function(...) stop("Unexpected database connection in authentication test"),
    .package = "DBI", .env = env
  )
  testthat::local_mocked_bindings(
    wrds_connect = function(...) stop("Unexpected WRDS connection in authentication test"),
    .package = "wrds", .env = env
  )
}

test_that("wrds_get_username honors explicit and environment values", {
  local_auth_environment()

  Sys.unsetenv("WRDS_ID")
  Sys.unsetenv("WRDS_USER")
  expect_identical(db2pq::wrds_get_username("explicit"), "explicit")

  Sys.setenv(WRDS_ID = "from_id", WRDS_USER = "from_user")
  expect_identical(db2pq::wrds_get_username(), "from_id")

  Sys.unsetenv("WRDS_ID")
  expect_identical(db2pq::wrds_get_username(), "from_user")
})

test_that("wrds_conninfo builds uri and dbi args", {
  local_auth_environment()
  uri <- db2pq::wrds_conninfo("ian", format = "uri")
  expect_identical(
    uri,
    "postgresql://wrds-pgdata.wharton.upenn.edu:9737/wrds?user=ian&sslmode=require"
  )

  args <- db2pq::wrds_conninfo("ian", format = "dbi")
  expect_identical(args$host, "wrds-pgdata.wharton.upenn.edu")
  expect_identical(args$port, 9737L)
  expect_identical(args$dbname, "wrds")
  expect_identical(args$user, "ian")
  expect_identical(args$sslmode, "require")
})

test_that("DBI WRDS connections prefer explicit and environment usernames", {
  local_auth_environment()

  local_con <- structure(list(), class = "TestConnection")
  users <- character()

  local_mocked_bindings(
    wrds_connect = function(...) stop("Unexpected wrds fallback"),
    .package = "wrds"
  )

  local_mocked_bindings(
    dbConnect = function(drv, ...) {
      info <- list(...)
      users <<- c(users, info$user)
      local_con
    },
    .package = "DBI"
  )

  Sys.setenv(WRDS_ID = "from_id", WRDS_USER = "from_user")
  expect_identical(db2pq:::.wrds_connect_dbi(), local_con)
  expect_identical(db2pq:::.wrds_connect_dbi("explicit"), local_con)

  Sys.unsetenv("WRDS_ID")
  expect_identical(db2pq:::.wrds_connect_dbi(), local_con)
  expect_identical(users, c("from_id", "explicit", "from_user"))
})

test_that("public DBI WRDS connection uses db2pq authentication", {
  local_auth_environment()
  passfile <- tempfile()
  unlink(passfile)
  local_con <- structure(list(), class = "TestConnection")
  users <- character()

  local_mocked_bindings(
    dbConnect = function(drv, ...) {
      info <- list(...)
      users <<- c(users, info$user)
      local_con
    },
    .package = "DBI"
  )

  expect_identical(
    db2pq::wrds_connect_dbi("explicit", prompt = FALSE, passfile = passfile),
    local_con
  )
  expect_identical(users, "explicit")
})

test_that("DBI WRDS connections fall back to wrds keyring connection", {
  local_auth_environment()
  Sys.unsetenv("WRDS_ID")
  Sys.unsetenv("WRDS_USER")

  fallback_con <- structure(list(), class = "TestConnection")

  local_mocked_bindings(
    key_get = function(...) "keyring-user",
    .package = "keyring"
  )

  local_mocked_bindings(
    wrds_connect = function(...) fallback_con,
    .package = "wrds"
  )

  local_mocked_bindings(
    dbConnect = function(...) stop("Unexpected direct DBI connection"),
    .package = "DBI"
  )

  expect_identical(db2pq:::.wrds_connect_dbi(), fallback_con)
})

test_that("wrds_get_username prompts after configured sources fail", {
  local_auth_environment()
  Sys.unsetenv("WRDS_ID")
  Sys.unsetenv("WRDS_USER")

  local_mocked_bindings(
    key_get = function(...) stop("No keyring username"),
    .package = "keyring"
  )

  local_mocked_bindings(
    .wrds_prompt_username = function() "prompted-user",
    .package = "db2pq"
  )

  expect_identical(
    db2pq::wrds_get_username(prompt = TRUE),
    "prompted-user"
  )
})

test_that(".Renviron WRDS_ID persistence replaces duplicates", {
  local_auth_environment()
  renviron <- tempfile()
  writeLines(c(
    "DATA_DIR=~/pq_data",
    "WRDS_ID=old-user",
    "WRDS_USER=compat-user",
    "WRDS_ID=duplicate-user"
  ), renviron)

  expect_message(
    db2pq:::.wrds_set_renviron_id("new-user", renviron = renviron),
    "Stored WRDS_ID"
  )
  expect_identical(
    readLines(renviron, warn = FALSE),
    c(
      "DATA_DIR=~/pq_data",
      "WRDS_ID=new-user",
      "WRDS_USER=compat-user"
    )
  )
})

test_that("pgpass_path honors PGPASSFILE", {
  local_auth_environment()

  Sys.setenv(PGPASSFILE = "~/db2pq-test-pgpass")
  expect_identical(
    db2pq:::pgpass_path(),
    path.expand("~/db2pq-test-pgpass")
  )
})

test_that("pgpass entries escape and replace exact targets", {
  local_auth_environment()
  passfile <- tempfile()
  writeLines(c(
    "# existing entries",
    "wrds-pgdata.wharton.upenn.edu:9737:wrds:ian:old-secret",
    "wrds-pgdata.wharton.upenn.edu:9737:wrds:ian:duplicate-secret",
    "localhost:5432:demo:ian:demo-secret"
  ), passfile)

  expect_message(
    db2pq:::.pgpass_set_entry(
      host = "wrds-pgdata.wharton.upenn.edu",
      port = 9737,
      database = "wrds",
      user = "ian",
      password = "new:secret\\value",
      passfile = passfile
    ),
    "Saved WRDS PostgreSQL credentials"
  )

  wrds <- db2pq:::pgpass_find(
    "wrds-pgdata.wharton.upenn.edu",
    9737,
    "wrds",
    "ian",
    passfile = passfile
  )
  expect_identical(wrds$password, "new:secret\\value")
  expect_length(grep("^wrds-pgdata", readLines(passfile, warn = FALSE)), 1L)
})

test_that("direct WRDS connections save prompted passwords after success", {
  local_auth_environment()
  passfile <- tempfile()
  unlink(passfile)
  local_con <- structure(list(), class = "TestConnection")

  local_mocked_bindings(
    .wrds_prompt_password = function(wrds_id) {
      expect_identical(wrds_id, "ian")
      "prompted-password"
    },
    .package = "db2pq"
  )

  local_mocked_bindings(
    dbConnect = function(drv, ...) {
      info <- list(...)
      expect_identical(info$user, "ian")
      expect_identical(info$password, "prompted-password")
      local_con
    },
    .package = "DBI"
  )

  expect_message(
    con <- db2pq:::.wrds_connect_dbi_user(
      "ian",
      prompt = TRUE,
      passfile = passfile
    ),
    "Saved WRDS PostgreSQL credentials"
  )
  expect_identical(con, local_con)
  expect_true(db2pq:::pgpass_has_entry(
    host = "wrds-pgdata.wharton.upenn.edu",
    port = 9737,
    database = "wrds",
    user = "ian",
    passfile = passfile
  ))
})

test_that("direct WRDS connections consume WRDS_PASSWORD and save pgpass", {
  local_auth_environment()
  Sys.setenv(WRDS_PASSWORD = "env-password")

  passfile <- tempfile()
  unlink(passfile)
  local_con <- structure(list(), class = "TestConnection")

  local_mocked_bindings(
    .wrds_prompt_password = function(...) stop("Unexpected password prompt"),
    .package = "db2pq"
  )

  local_mocked_bindings(
    dbConnect = function(drv, ...) {
      info <- list(...)
      expect_identical(info$user, "ian")
      expect_identical(info$password, "env-password")
      local_con
    },
    .package = "DBI"
  )

  expect_message(
    con <- db2pq:::.wrds_connect_dbi_user(
      "ian",
      prompt = TRUE,
      passfile = passfile
    ),
    "Saved WRDS PostgreSQL credentials"
  )
  expect_identical(con, local_con)
  expect_identical(
    db2pq:::pgpass_find(
      host = "wrds-pgdata.wharton.upenn.edu",
      port = 9737,
      database = "wrds",
      user = "ian",
      passfile = passfile
    )$password,
    "env-password"
  )
})

test_that("wrds_check_credentials reports saved prompted passwords", {
  local_auth_environment()
  passfile <- tempfile()
  unlink(passfile)
  local_con <- structure(list(), class = "TestConnection")

  local_mocked_bindings(
    .wrds_prompt_password = function(wrds_id) "prompted-password",
    .package = "db2pq"
  )

  local_mocked_bindings(
    dbConnect = function(drv, ...) local_con,
    .package = "DBI"
  )

  local_mocked_bindings(
    dbDisconnect = function(conn, ...) invisible(TRUE),
    .package = "DBI"
  )

  local_mocked_bindings(
    dbGetQuery = function(conn, statement, ...) data.frame(ok = 1L),
    .package = "DBI"
  )

  expect_message(
    result <- db2pq::wrds_check_credentials(
      wrds_id = "ian",
      prompt = TRUE,
      passfile = passfile
    ),
    "Saved WRDS PostgreSQL credentials"
  )
  expect_true(result$ok)
  expect_identical(result$method, ".pgpass/libpq")
})

test_that("wrds_check_credentials is safe when username is unavailable", {
  local_auth_environment()
  Sys.unsetenv("WRDS_ID")
  Sys.unsetenv("WRDS_USER")

  local_mocked_bindings(
    key_get = function(...) stop("no keyring username"),
    .package = "keyring"
  )

  result <- db2pq::wrds_check_credentials(prompt = FALSE, save = FALSE)
  expect_false(result$ok)
  expect_false(db2pq::wrds_credentials_available(prompt = FALSE))
})

test_that("pgpass_find matches wildcard and escaped entries", {
  local_auth_environment()
  passfile <- tempfile()
  writeLines(c(
    "localhost:5432:demo:ian:secret",
    "wrds-pgdata.wharton.upenn.edu:9737:wrds:*:wrds-secret",
    "host\\:name:1111:db:user:colon-secret"
  ), passfile)

  local <- db2pq:::pgpass_find("localhost", 5432, "demo", "ian", passfile = passfile)
  expect_identical(local$password, "secret")

  wrds <- db2pq:::pgpass_find(
    "wrds-pgdata.wharton.upenn.edu",
    9737,
    "wrds",
    "anyone",
    passfile = passfile
  )
  expect_identical(wrds$password, "wrds-secret")

  expect_true(db2pq:::pgpass_has_entry("host:name", 1111, "db", "user", passfile = passfile))
})
