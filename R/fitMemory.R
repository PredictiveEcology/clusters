## How much memory does a worker need? Placement counted only cores (FireSense, 2026-10-09: host `core`,
## 187 GB, was filled to 187.1 GB by DEoptim workers and hung for 1.5 h, killing every fit with a worker
## there). Memory per worker differs ~3x between fits (ELFs): birds' 12 workers averaged 3.9 GB with a
## maximum of 13.1 GB, sbw's 11 averaged 3.3 GB, maximum 8.4 GB. DEoptimIterative() saves each computed
## chunk's per-worker peak memory beside the core-reservation ledger, and a later build or refit of the same
## runName sizes its hosts from it (.fitCapacity()). Only the latest record of each runName is ever used,
## so that is all the file keeps (fitMemorySummary.rds, one row per runName); the file of every chunk of
## clusters before 0.0.103 (fitMemory.rds) is read once to build it, and deleted.

.fitMemoryFile <- function(path = getOption("clusters.reservationsPath"))
  file.path(dirname(reservationsPath(path)), "fitMemorySummary.rds")

.fitMemoryRawFile <- function(path = getOption("clusters.reservationsPath"))
  file.path(dirname(reservationsPath(path)), "fitMemory.rds")

.fitMemoryColumns <- c("runName", "time", "workers", "memMedianGB", "memMaxGB")

## The latest row of each runName (a run without a name is one run) within the day window, from rows of
## older and newer records (`id` and other columns are not kept). `hardware` is not used.
.latestPerRun <- function(rows, hardware = NULL) {
  if (!is.data.frame(rows) || !all(.fitMemoryColumns %in% names(rows))) return(NULL)
  rows <- rows[order(rows$time), .fitMemoryColumns, drop = FALSE]
  rows <- .hostSpeedRecent(rows[!duplicated(rows$runName, fromLast = TRUE), , drop = FALSE])
  rownames(rows) <- NULL
  rows
}

.mergeMemoryRows <- function(old, new, hardware)
  .latestPerRun(rbind(if (is.data.frame(old) && all(.fitMemoryColumns %in% names(old))) old[.fitMemoryColumns], new))

## GB in `field` (a line "Field:   123456 kB") of a /proc file; NA where it cannot be read
.procMemoryGB <- function(field, file) {
  lines <- tryCatch(readLines(file, warn = FALSE), error = function(e) character(0), warning = function(w) character(0))
  line <- grep(paste0("^", field, ":"), lines, value = TRUE)
  if (!length(line)) return(NA_real_)
  as.numeric(gsub("[^0-9]", "", line[1])) / 1024^2
}

## This process's peak resident memory (VmHWM), in GB. Read with every evaluation (see .memoObjFun()): a
## small file, negligible beside an evaluation that takes seconds.
.peakRssGB <- function() .procMemoryGB("VmHWM", "/proc/self/status")

## Append the memory of one chunk of evaluations (a list of `member$evaluations` data frames with `host`,
## `pid` and `peakGB`) to the summary: one row summarising the chunk's workers' peaks (each worker's largest
## reading), which replaces the run's earlier row. `id` names the chunk. Never fails the fit. `pending`: see
## .replaceRecords().
.recordFitMemory <- function(evaluations, runName, id, path = getOption("clusters.reservationsPath"),
                             pending = NULL) {
  tryCatch({
    evaluations <- Filter(function(x) is.data.frame(x) && all(c("host", "pid", "peakGB") %in% names(x)),
                          evaluations)
    if (!length(evaluations)) return(invisible(NULL))
    ev <- do.call(rbind, lapply(evaluations, function(x) x[c("host", "pid", "peakGB")]))
    peak <- vapply(split(ev$peakGB, interaction(ev$host, ev$pid, drop = TRUE)),
                   function(p) if (all(is.na(p))) NA_real_ else max(p, na.rm = TRUE), numeric(1))
    peak <- peak[!is.na(peak)]
    if (!length(peak)) return(invisible(NULL))
    ## a fit without a run name (NULL) is recorded too: as.character(NULL) made a zero-row frame and nothing
    ## was ever written (FireSense, 2026-10-13: no fitMemory.rds after four days of fits)
    runName <- if (length(runName) && nzchar(as.character(runName)[1])) as.character(runName)[1] else NA_character_
    new <- data.frame(runName = runName, id = id, time = Sys.time(), workers = length(peak),
                      memMedianGB = stats::median(peak), memMaxGB = max(peak), stringsAsFactors = FALSE)
    .replaceRecords(.fitMemoryFile(path), .fitMemoryRawFile(path), new[.fitMemoryColumns], .mergeMemoryRows,
                    .latestPerRun, pending)
    invisible(new)
  }, error = function(e) {
    warning("Could not record fit memory: ", conditionMessage(e), call. = FALSE)
    invisible(NULL)
  })
}

## The recorded rows of the summary within the day window (none: a zero-row data frame)
.fitMemoryRecent <- function(path = getOption("clusters.reservationsPath")) {
  none <- data.frame(runName = character(0), time = .POSIXct(numeric(0)), memMaxGB = numeric(0))
  rows <- tryCatch(.updateSummary(.fitMemoryFile(path), .fitMemoryRawFile(path), .latestPerRun),
                   error = function(e) NULL)
  if (is.data.frame(rows)) .hostSpeedRecent(rows) else none
}

## Memory a worker is expected to need, in this order:
## 1. `c(median = memMedianGB, max = memMaxGB)` of the most recent record for `runName`: the same fit, last
##    time. A run's workers are far from equal (median 1.7 GB, one worker at 7.9 GB, ELF 6.6.1), so a cluster
##    of n workers is budgeted at `(n - 1) * median + max` (see .memBudgetGB()), not n times the largest;
## 2. `getOption("clusters.workerMemoryGB")`, NA when unset: no memory cap, which is what a machine of any
##    size gets until a fit has recorded something. (FireSense sets 14: measured 2026-10-09 on 15 hosts, 457
##    DEoptim workers' peak resident memory (VmHWM) had median 4.5 GB, 90th percentile about 6.5 GB, maximum
##    14.1 GB.) A single number means every worker needs that much.
## Another run's record is never used: 2026-10-28 a fit of ELF 9.2.2 was sized at 8.5 GB a worker from ELF 12.1_2's.
## A fit's first recorded chunk replaces (2) with (1), and a running cluster re-reads it when it rebalances.
.memPerWorkerGB <- function(runName = NULL, path = getOption("clusters.reservationsPath")) {
  rows <- .fitMemoryRecent(path)
  mine <- rows[rows$runName %in% as.character(runName), , drop = FALSE]
  if (NROW(mine)) {
    last <- mine[which.max(mine$time), ]
    return(c(median = last$memMedianGB, max = last$memMaxGB))
  }
  as.numeric(getOption("clusters.workerMemoryGB", NA_real_))[1]
}

## `mem` as from .memPerWorkerGB(): c(median, max), or one number for both
.memMedianMax <- function(mem) {
  mem <- if (is.null(mem)) NA_real_ else as.numeric(mem)
  if (length(mem) < 2L) c(mem[1], mem[1]) else mem[1:2]
}

## GB that `n` workers (a vector, one per host) are budgeted at: `(n - 1) * median + max`, 0 for no workers
.memBudgetGB <- function(n, mem) {
  mm <- .memMedianMax(mem)
  ifelse(n > 0, (n - 1) * mm[1] + mm[2], 0)
}

## The most workers that fit in `usableGB` (a vector, one per host): the largest n with `.memBudgetGB(n) <= usableGB`
.memWorkersFitting <- function(usableGB, mem) {
  mm <- .memMedianMax(mem)
  if (mm[1] <= 0) return(ifelse(usableGB >= mm[2], Inf, 0))
  ifelse(usableGB < mm[2], 0, 1 + floor((usableGB - mm[2]) / mm[1]))
}
