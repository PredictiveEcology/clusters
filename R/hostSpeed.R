## How fast is each host? DEoptimIterative() summarises each fit's per-host evaluation speeds, with the
## workers the fit had on each host, to calibrate .workerSpeed() against. What is kept is one row per host
## (hostSpeedSummary.rds beside the core-reservation ledger): the decayed sum of the evidence, see
## .speedEvidence(). The raw per-chunk rows (hostSpeed.rds, 1.47M rows and 31.6 MB after two months) are
## only read once, to build the summary, and then deleted.

.hostSpeedFile <- function(path = getOption("clusters.reservationsPath"))
  file.path(dirname(reservationsPath(path)), "hostSpeedSummary.rds")

## The raw per-chunk file that clusters before 0.0.103 wrote; a summary is built from it when there is none
.hostSpeedRawFile <- function(path = getOption("clusters.reservationsPath"))
  file.path(dirname(reservationsPath(path)), "hostSpeed.rds")

.hostSpeedColumns <- c("host", "n", "median", "p90", "ratio", "time", "id", "workers", "booked")

## `speeds` rows newer than the window (`days` is getOption("clusters.hostSpeedDays", 30))
.hostSpeedRecent <- function(speeds, days = getOption("clusters.hostSpeedDays", 30), now = Sys.time())
  speeds[as.numeric(difftime(now, speeds$time, units = "days")) <= days, , drop = FALSE]

## The evaluation records that say which host ran them
.withHost <- function(evaluations)
  Filter(function(x) is.data.frame(x) && "host" %in% names(x), evaluations)

## Write `x` to `file` through a temporary file in the same folder, so a reader never sees half of it
.saveAtomic <- function(x, file) {
  tmp <- tempfile("summary", tmpdir = dirname(file), fileext = ".tmp")
  on.exit(unlink(tmp), add = TRUE)
  saveRDS(x, tmp)
  if (!file.rename(tmp, file)) stop("could not write ", file)
  invisible(file)
}

## Read the summary in `file`, one lock for the read and the write. `update` (a function of the summary read,
## or NULL for none) gives the summary to write. With no summary yet and a raw file of an older clusters
## (`rawFile`), the summary is first built from it with `build(raw, hardware)`, written, and the raw file
## deleted: once. A raw file that an older process recreates beside an existing summary is ignored.
## Returns the summary (NULL when there is none). `hardware`: see .hostHardware().
.updateSummary <- function(file, rawFile, build, hardware = NULL, update = NULL) {
  .withReservationLock(file, {
    old <- if (file.exists(file)) tryCatch(readRDS(file), error = function(e) NULL)
    migrate <- !file.exists(file) && file.exists(rawFile)
    if (migrate) old <- tryCatch(build(readRDS(rawFile), hardware), error = function(e) NULL)
    new <- if (is.null(update)) old else update(old)
    if (!is.null(new) && (migrate || !is.null(update))) .saveAtomic(new, file)
    if (migrate && !is.null(old)) unlink(rawFile)
    new
  })
}

## Add `new` rows to the summary in `file` (hostSpeedSummary.rds, fitMemorySummary.rds) now, or, when `pending`
## (an environment, see .flushRecords()) is given, keep them in memory until the fit flushes. A fit writing
## the shared file after every chunk kept every worker waiting (the whole file read and rewritten, 2.9 s
## with 367k rows, 8 s at a full window). `merge(old, new, hardware)` gives the summary; `build(raw,
## hardware)` the summary of an older clusters' raw file.
.replaceRecords <- function(file, rawFile, new, merge, build, pending = NULL, hardware = NULL) {
  if (is.environment(pending)) {
    pending[[file]] <- list(new = rbind(pending[[file]]$new, new), rawFile = rawFile, merge = merge, build = build)
    return(invisible(NULL))
  }
  .updateSummary(file, rawFile, build, hardware, function(old) merge(old, new, hardware))
  invisible(NULL)
}

## Write the rows a fit kept in `pending` (see .replaceRecords()) into the shared summaries, one write per
## file, under the lock, and empty `pending`. `hardware`: see .hostHardware(). A fit that dies loses the rows
## since its last flush. Never fails the fit.
.flushRecords <- function(pending, hardware = NULL) {
  for (file in ls(pending, all.names = TRUE)) {
    entry <- pending[[file]]
    rm(list = file, envir = pending)
    tryCatch(.replaceRecords(file, entry$rawFile, entry$new, entry$merge, entry$build, hardware = hardware),
             error = function(e) warning("Could not record host speeds: ", conditionMessage(e), call. = FALSE))
  }
  invisible(NULL)
}

## What .speedEvidence() needs of the hosts: `nodes` (`nodename`, `cores_total`, `cores_physical`, `dimms`) and
## `beta`. plan_psock_min() sets it as the "hostHardware" attribute of its cluster, beside "hostNodenames".
.hostHardware <- function(nodes, beta)
  list(nodes = nodes[intersect(c("host", "nodename", "cores_total", "cores_physical", "dimms"), names(nodes))],
       beta = beta)

## The evidence that `rows` (raw per-chunk rows: `host`, `n`, `ratio`, `time`, `id`, `workers`, `booked`) give
## about each host, aged to `now`: a data frame of `host`, `W` (the weights, `n` evaluations halving every
## `halfLifeDays`), `S` (the weights times the log of the measured ratio over the model's) and `time` (`now`).
## See .hostSpeedFactor() for what they mean. The weights decay exponentially, so (W, S) can be carried
## forward and added to (see .mergeEvidence()) with the same result as keeping every row. The model's
## ratio is worked out per chunk (`id`), so `rows` must hold whole chunks. `hardware`: see .hostHardware();
## a row for a host not in it is compared with 1.
.speedEvidence <- function(rows, hardware = NULL, days = getOption("clusters.hostSpeedDays", 30),
                           halfLifeDays = getOption("clusters.hostSpeedHalfLifeDays", 1), now = Sys.time()) {
  none <- data.frame(host = character(0), W = numeric(0), S = numeric(0), time = .POSIXct(numeric(0)),
                     stringsAsFactors = FALSE)
  if (!is.data.frame(rows) || !all(c("host", "n", "ratio", "time", "id") %in% names(rows))) return(none)
  s <- .hostSpeedRecent(rows, days, now)
  s <- s[is.finite(s$ratio) & s$ratio > 0 & is.finite(s$n) & s$n > 0, , drop = FALSE]
  if (!NROW(s)) return(none)
  nodes <- hardware$nodes
  nodeNames <- if ("nodename" %in% names(nodes)) nodes$nodename else nodes$host
  i <- match(s$host, nodeNames)
  ## predicted evaluation time of each row at the workers booked on the host, else this fit's workers;
  ## 1 (no prediction) without either or for a host not in `nodes`
  workers <- if ("workers" %in% names(s)) as.numeric(s$workers) else rep(NA_real_, NROW(s))
  if ("booked" %in% names(s)) workers <- ifelse(is.na(s$booked), workers, as.numeric(s$booked))
  col <- function(name) if (name %in% names(nodes)) as.numeric(nodes[[name]])[i] else rep(NA_real_, NROW(s))
  predTime <- rep(1, NROW(s))
  known <- !is.na(i) & !is.na(workers) & !is.na(col("cores_total"))
  predTime[known] <- 1 / .workerSpeed(workers[known], col("dimms")[known], col("cores_physical")[known],
                                      col("cores_total")[known], hardware$beta)
  wmedian <- function(x, w) { o <- order(x); x <- x[o]; w <- w[o]; x[which(cumsum(w) >= sum(w) / 2)[1]] }
  byChunk <- split(seq_len(NROW(s)), s$id)
  chunkMedian <- vapply(byChunk, function(j) wmedian(predTime[j], s$n[j]), numeric(1))
  predRatio <- predTime / chunkMedian[as.character(s$id)]
  logError <- log(s$ratio) - log(predRatio)
  weight <- s$n * 2^(-pmax(as.numeric(difftime(now, s$time, units = "days")), 0) / halfLifeDays)
  ok <- is.finite(weight) & is.finite(logError)
  if (!any(ok)) return(none)
  W <- rowsum(weight[ok], s$host[ok])
  S <- rowsum((weight * logError)[ok], s$host[ok])
  data.frame(host = rownames(W), W = W[, 1], S = S[rownames(W), 1], time = now, row.names = NULL,
             stringsAsFactors = FALSE)
}

## Add the evidence `new` to the summary `old` (NULL, or unreadable: none): each host's rows are decayed to
## the latest time of that host, then added. Hosts whose evidence is older than the window are dropped.
.mergeEvidence <- function(old, new, days = getOption("clusters.hostSpeedDays", 30),
                           halfLifeDays = getOption("clusters.hostSpeedHalfLifeDays", 1)) {
  ev <- if (is.data.frame(old) && all(names(new) %in% names(old))) rbind(old[names(new)], new) else new
  latest <- tapply(as.numeric(ev$time), ev$host, max)
  decay <- 2^(-pmax(as.numeric(latest[ev$host]) - as.numeric(ev$time), 0) / 86400 / halfLifeDays)
  W <- rowsum(ev$W * decay, ev$host)
  S <- rowsum(ev$S * decay, ev$host)
  out <- data.frame(host = rownames(W), W = W[, 1], S = S[rownames(W), 1],
                    time = .POSIXct(as.numeric(latest[rownames(W)])), row.names = NULL, stringsAsFactors = FALSE)
  .hostSpeedRecent(out, days)
}


## The workers every live cluster has booked on each host, named as the evaluation records name the hosts
## (`nodename`), for `cl` built by plan_psock_min() (its "hostNodenames" attribute maps its ssh aliases);
## NULL for any other cluster, or when the ledger cannot be read. This is the load .workerSpeed() was
## calibrated against (booked workers, 2026-10-02), so .hostSpeedFactor() compares each measured ratio
## with the model at this count. A fit's own `workers` on a host says little about the host's load: in
## FireSense 13 fits share each host, 1-6 workers each, 14 on a 16-thread host.
.bookedByNodename <- function(cl, path = getOption("clusters.reservationsPath")) {
  tryCatch({
    map <- attr(cl, "hostNodenames", exact = TRUE)
    if (is.null(map) || !isTRUE(getOption("clusters.useReservations", TRUE))) return(NULL)
    res <- liveReservations(path)
    res$nodename <- unname(map[res$host])
    res <- res[!is.na(res$nodename), , drop = FALSE]
    if (!NROW(res)) return(NULL)
    c(tapply(as.integer(res$workers), res$nodename, sum))
  }, error = function(e) NULL)
}

## Add the per-host speeds of one chunk of evaluations to the summary (hostSpeedSummary.rds, see
## .speedEvidence()). Called after every computed chunk. `id` names the chunk (runName and chunk number); a
## chunk computed again after its rows were summarised counts twice. `evaluations` is a list of
## `member$evaluations` data frames. `workers` is the workers this fit had on each host, `booked` the workers
## every cluster had booked there (see .bookedByNodename(); NA when not known). `pending`: see
## .replaceRecords(); without it the summary is written now, with `hardware` (see .hostHardware()). Never
## fails the fit.
.recordHostSpeed <- function(evaluations, id, booked = NULL, path = getOption("clusters.reservationsPath"),
                              pending = NULL, hardware = NULL) {
  tryCatch({
    evaluations <- .withHost(evaluations)
    if (!length(evaluations)) return(invisible(NULL))
    tab <- workerSpeed(evaluations, by = "host")
    perWorker <- workerSpeed(evaluations, by = "worker")
    tab$workers <- as.integer(table(perWorker$host)[tab$host])
    tab$booked <- if (length(booked)) as.integer(booked[tab$host]) else NA_integer_
    file <- .hostSpeedFile(path)
    new <- cbind(tab[setdiff(.hostSpeedColumns, c("time", "id"))], time = Sys.time(), id = id,
                 stringsAsFactors = FALSE)
    .replaceRecords(file, .hostSpeedRawFile(path), new, .mergeSpeedRows, .speedSummaryFromRaw, pending, hardware)
    invisible(new)
  }, error = function(e) {
    warning("Could not record host speeds: ", conditionMessage(e), call. = FALSE)
    invisible(NULL)
  })
}

## The summary after adding the raw chunk rows `new` to `old`, or the summary of the raw rows of an older clusters
.mergeSpeedRows <- function(old, new, hardware) .mergeEvidence(old, .speedEvidence(new, hardware))
.speedSummaryFromRaw <- function(raw, hardware) .speedEvidence(raw, hardware)

## Show the per-host speeds of all the evaluations a fit computed
.showHostSpeed <- function(evaluations) {
  evaluations <- .withHost(evaluations)
  if (!length(evaluations)) return(invisible(NULL))
  message("Evaluation speed by host (ratio: host median over the median of all evaluations):")
  reproducible::messageDF(workerSpeed(evaluations, by = "host"))
}

## The id of one chunk's records: `<runName>_<iter>`. A fit without a run name (NULL or "") is named by its
## process, so concurrent unnamed fits do not overwrite each other's rows (FireSense, 2026-10-13: 13 fits
## all wrote id "_71").
.chunkId <- function(runName, iter) {
  name <- if (length(runName) && nzchar(as.character(runName)[1])) as.character(runName)[1]
          else paste0("pid", Sys.getpid())
  paste0(name, "_", iter)
}

## The summary of the recorded speeds, or NULL when there is none or it cannot be read. `hardware` (see
## .hostHardware()) is for building the summary from an older clusters' raw file, once.
.readHostSpeeds <- function(path = getOption("clusters.reservationsPath"), hardware = NULL) {
  tryCatch(.updateSummary(.hostSpeedFile(path), .hostSpeedRawFile(path), .speedSummaryFromRaw, hardware),
           error = function(e) NULL)
}

#' How much faster or slower each host measured than the hardware model says
#'
#' [.workerSpeed()] predicts a host's speed from its cores and memory modules. The fits record how fast each
#' host really ran (see [workerSpeed()]): per chunk, each host's median evaluation time over the median of
#' all the chunk's evaluations (`ratio`), and the workers the fit had on the host (`workers`).
#' A host can be slower than the model says (pinus, 2026-10-13: 8 cores on 3 memory channels measured 1.45x
#' the generation median while the model predicted 0.87 of it), so the measured ratios correct the model.
#'
#' For every recorded chunk the model's own ratio is worked out the same way: each host's predicted
#' evaluation time at the workers every cluster had booked there when the chunk was recorded (`booked`, see
#' `.bookedByNodename()`), `1 / .workerSpeed(booked)`, over the weighted median of those times across the
#' chunk's evaluations. The correction is the measured ratio over the predicted one, so a host is penalised
#' only for being slower than the model expected at that load, and a host that ran faster than the model
#' expected at a heavy load is credited (mega, 2026-10-13: 63 workers booked on 80 threads, measured 1.07
#' where the model predicted about 1.3). A row without `booked` (recorded before this column) is compared
#' at the fit's own `workers` on the host, and one without either (before 0.0.65) with a predicted ratio of
#' 1.
#'
#' The log corrections of a host's rows are averaged, weighted by `n` evaluations and by age (a weight
#' halving every `halfLifeDays`: a host's speed changes with what else runs on it, and the last day says more
#' about the next hour than last week does; pinus measured 0.92-0.97 on 2026-10-01/02 and 1.44 on
#' 2026-10-13), and shrunk towards 0 by `N / (N + priorN)` with `N` the weighted evaluations, so one short
#' noisy record moves a host little (one chunk of 4 evaluations at ratio 3 gives 0.96, not 0.33). The factor
#' is `exp()` of that: 1 for a host as fast as the model says, below 1 for a slower one, above 1 for a faster
#' one, and 1 for a host with no record.
#'
#' Only the sums are kept, one row per host (see `.speedEvidence()`): `W`, the weights, and `S`, the weights
#' times the log corrections, as of `time`. They decay by the same weight as the rows did, so the factor is
#' `exp(-S / (W + priorN))` after decaying both to `now`, the same number the rows would give. Two
#' differences from keeping every row: a chunk that is computed and recorded again counts twice (rows are
#' recorded only for chunks computed in the session, so this is rare), and `days` drops a host whose last
#' record is older than that, not each row.
#'
#' @param nodes The node table (`host`, `nodename` as the records name it).
#' @param speeds The data frame of `hostSpeedSummary.rds` (`.readHostSpeeds()`; `host`, `W`, `S`, `time`),
#'   or `NULL`.
#' @param days A host whose last record is older than this many days counts as having none;
#'   `options(clusters.hostSpeedDays)`, default 30.
#' @param halfLifeDays A record's weight halves every this many days; `options(clusters.hostSpeedHalfLifeDays)`,
#'   default 1.
#' @param priorN Evaluations at which a host's correction is half applied; `options(clusters.hostSpeedPriorN)`,
#'   default 100.
#' @param now The time the evidence is aged to.
#' @return A numeric vector, one factor per row of `nodes`.
#' @keywords internal
.hostSpeedFactor <- function(nodes, speeds, days = getOption("clusters.hostSpeedDays", 30),
                             halfLifeDays = getOption("clusters.hostSpeedHalfLifeDays", 1),
                             priorN = getOption("clusters.hostSpeedPriorN", 100), now = Sys.time()) {
  ones <- rep(1, NROW(nodes))
  if (!is.data.frame(speeds) || !NROW(speeds) || !all(c("host", "W", "S", "time") %in% names(speeds)))
    return(ones)
  s <- .hostSpeedRecent(speeds, days, now)
  decay <- 2^(-pmax(as.numeric(difftime(now, s$time, units = "days")), 0) / halfLifeDays)
  i <- match(if ("nodename" %in% names(nodes)) nodes$nodename else nodes$host, s$host)
  factor <- exp(-(s$S * decay)[i] / (s$W * decay + priorN)[i])
  ifelse(is.finite(factor), factor, 1)
}
