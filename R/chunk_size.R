# Keep row counts numeric and byte targets explicit as they pass through the
# table and schema wrappers. Validate before opening a connection or archiving.
.resolve_chunk_size <- function(chunk_size, transfer_method) {
  if (is.null(chunk_size)) {
    # ADBC already fetches with the driver's byte hint. This is the writer limit.
    if (transfer_method == "adbc") return(250000L)
    return("64 MiB")
  }

  if (is.atomic(chunk_size) && length(chunk_size) == 1L &&
      is.null(dim(chunk_size)) && !is.na(chunk_size)) {
    if (is.numeric(chunk_size) && is.finite(chunk_size) &&
        chunk_size >= 1 && chunk_size <= .Machine$integer.max &&
        chunk_size == trunc(chunk_size)) {
      return(as.integer(chunk_size))
    }
    if (is.character(chunk_size) && !is.null(.chunk_bytes(chunk_size))) {
      return(chunk_size)
    }
  }
  stop("Supply a positive whole row count or a size such as '64 MiB' for chunk_size.",
       call. = FALSE)
}

.chunk_bytes <- function(size) {
  units <- c(B = 1, KB = 1000, MB = 1000^2, GB = 1000^3,
             KIB = 1024, MIB = 1024^2, GIB = 1024^3)
  pattern <- "^([0-9]+(?:\\.[0-9]+)?)\\s*([KMG]I?B|B)$"
  value <- toupper(trimws(size))
  parts <- regmatches(value, regexec(pattern, value, perl = TRUE))[[1L]]
  if (!length(parts)) return(NULL)
  bytes <- floor(as.numeric(parts[2L]) * units[[parts[3L]]])
  if (is.finite(bytes) && bytes >= 1 && bytes < 2^63) bytes
}

# Measure the actual DBI representation, including text-backed decimals.
.dbi_fetch_rows <- function(chunk, bytes) {
  row_bytes <- as.numeric(utils::object.size(chunk)) / nrow(chunk)
  as.integer(max(1, min(100000, floor(bytes / row_bytes))))
}
