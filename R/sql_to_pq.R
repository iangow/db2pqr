sql_to_pq <- function(con, sql, out_file, chunk_size = "64 MiB", metadata = NULL,
                      col_types = NULL) {
  res <- DBI::dbSendQuery(con, sql)
  on.exit(DBI::dbClearResult(res))
  n <- chunk_size
  target <- NULL
  if (is.character(chunk_size)) {
    target <- .chunk_bytes(chunk_size)
    n <- 1024L
    chunk_size <- 100000L
  }

  fetch <- function() {
    chunk <- DBI::dbFetch(res, n = n)
    if (!nrow(chunk)) return(NULL)
    if (!is.null(target)) {
      n <<- .dbi_fetch_rows(chunk, target)
      target <<- NULL
    }
    arrow::Table$create(chunk)
  }
  .write_parquet_chunks(fetch, out_file, chunk_size, metadata, col_types)
}

# Only publish a file after both the Arrow writer and stream have closed
# successfully and the footer agrees with the number of rows transferred.
.write_parquet_chunks <- function(fetch, out_file, chunk_size, metadata, col_types) {
  col_types <- .normalize_arrow_col_types(col_types)
  staged <- tempfile(".db2pq-write-", tmpdir = dirname(out_file))
  on.exit(unlink(staged, expand = FALSE))
  sink <- arrow::FileOutputStream$create(staged)
  writer <- NULL
  on.exit({
    if (!is.null(writer)) try(writer$Close(), silent = TRUE)
    if (!is.null(sink)) try(sink$close(), silent = TRUE)
  }, add = TRUE, after = FALSE)

  n_total <- 0
  repeat {
    tab <- fetch()
    if (is.null(tab)) break
    if (is.null(writer)) {
      schemas <- .build_arrow_schemas(tab$schema, col_types = col_types, metadata = metadata)
      writer <- .create_parquet_writer_from_schema(schemas$writer_schema, sink)
    }
    tab <- .coerce_arrow_table(tab, schemas$data_schema)
    writer$WriteTable(tab, chunk_size = chunk_size)
    n_total <- n_total + tab$num_rows
    rm(tab)
  }
  if (!n_total) stop("Query returned 0 rows. No Parquet file written.")
  writer$Close()
  writer <- NULL
  sink$close()
  sink <- NULL
  if (.parquet_footer(staged)$n_rows != n_total) {
    stop("Parquet row count differs from the number of rows transferred.")
  }
  if (!file.rename(staged, out_file)) stop("Could not install Parquet file at ", out_file)
  invisible(out_file)
}

.normalize_arrow_col_types <- function(col_types) {
  if (is.null(col_types)) {
    return(NULL)
  }

  if (!is.list(col_types) || is.null(names(col_types))) {
    stop("`col_types` must be a named list, ",
         "e.g. list(permno = \"int32\") or list(permno = arrow::int32()).")
  }

  if (!all(vapply(col_types, inherits, logical(1), what = "DataType"))) {
    col_types <- lapply(col_types, arrow_type)
  }

  col_types
}

.cast_arrow_table <- function(tab, col_types) {
  if (is.null(col_types)) {
    return(tab)
  }

  .coerce_arrow_table(tab, .build_arrow_schemas(tab$schema, col_types = col_types)$data_schema)
}

.create_parquet_writer <- function(tab, sink, metadata = NULL) {
  writer_schema <- .build_arrow_schemas(tab$schema, metadata = metadata)$writer_schema
  .create_parquet_writer_from_schema(writer_schema, sink)
}

.coerce_arrow_table <- function(tab, schema) {
  if (is.null(schema) || tab$schema$Equals(schema, check_metadata = FALSE)) {
    return(tab)
  }

  tab$cast(schema)
}

.build_arrow_schemas <- function(schema, col_types = NULL, metadata = NULL) {
  fields <- lapply(schema$names, function(col) {
    idx <- match(col, schema$names)
    field <- schema$GetFieldByName(col)
    if (!is.null(col_types) && col %in% names(col_types)) {
      arrow::field(
        col,
        col_types[[col]],
        nullable = field$nullable
      )
    } else {
      field
    }
  })

  data_schema <- arrow::schema(fields)
  writer_schema <- data_schema
  if (!is.null(metadata)) {
    existing <- if (is.null(writer_schema$metadata)) list() else writer_schema$metadata
    writer_schema <- writer_schema$WithMetadata(c(existing, metadata))
  }

  list(
    data_schema = data_schema,
    writer_schema = writer_schema
  )
}

.create_parquet_writer_from_schema <- function(schema, sink) {
  props <- arrow::ParquetWriterProperties$create(
    column_names = schema$names
  )
  arrow::ParquetFileWriter$create(
    schema = schema,
    sink = sink,
    properties = props
  )
}
