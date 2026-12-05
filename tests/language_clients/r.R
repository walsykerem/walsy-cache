send_request <- function(method, path, headers = list(), body = NULL) {
  addr <- Sys.getenv("WALSY_ADDR", unset = "127.0.0.1:8123")
  parts <- strsplit(addr, ":", fixed = TRUE)[[1]]
  host <- parts[1]
  num <- as.integer(parts[2])
  con <- socketConnection(host, num, open = "r+b", timeout = 5)
  lines <- c(
    paste(method, path, "HTTP/1.1"),
    "Host: local",
    "Connection: close"
  )
  if (!is.null(body)) {
    lines <- c(lines, "Content-Type: application/json")
    lines <- c(lines, paste0("Content-Length: ", nchar(body, type = "bytes")))
  }
  for (nm in names(headers)) {
    lines <- c(lines, paste0(nm, ": ", headers[[nm]]))
  }
  request <- paste(c(lines, "", if (is.null(body)) "" else body), collapse = "\r\n")
  writeChar(request, con, eos = NULL)
  flush(con)
  response <- readChar(con, nchars = 1000000)
  close(con)
  parts_out <- strsplit(response, "\r\n\r\n", fixed = TRUE)[[1]]
  head <- parts_out[1]
  body_text <- if (length(parts_out) > 1) parts_out[2] else ""
  head_lines <- strsplit(head, "\r\n", fixed = TRUE)[[1]]
  status <- as.integer(strsplit(head_lines[1], " ", fixed = TRUE)[[1]][2])
  parsed <- list()
  for (line in head_lines[-1]) {
    kv <- strsplit(line, ":", fixed = TRUE)[[1]]
    parsed[[tolower(trimws(kv[1]))]] <- trimws(paste(kv[-1], collapse = ":"))
  }
  list(status = status, headers = parsed, body = body_text)
}

res <- send_request("PUT", "/k/lang-r", body = '{"value":"r"}')
if (res$status %/% 100 != 2) stop(paste("put failed:", res$status))

res <- send_request("GET", "/k/lang-r")
if (res$status != 200) stop(paste("get failed:", res$status))
etag <- res$headers[["etag"]]
if (is.null(etag) || etag == "") stop("missing etag")

res <- send_request("GET", "/k/lang-r", headers = list("If-None-Match" = etag))
if (res$status != 304) stop(paste("conditional get failed:", res$status))

cat("r ok\n")
