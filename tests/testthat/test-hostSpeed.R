## DEoptimIterative() saves per-host speeds beside the core ledger, with the workers each fit had per host.

mkEv <- function(host, sec) data.frame(seconds = sec, value = 0, host = host, pid = 1L)

test_that("recording adds to one row per host, drops a host not heard of in the window, and skips evaluations without host", {
  d <- withr::local_tempdir()
  withr::local_options(clusters.reservationsPath = d, clusters.hostSpeedDays = 30)
  file <- file.path(d, "hostSpeedSummary.rds")
  suppressMessages(.recordHostSpeed(list(data.frame(seconds = 1, value = 0)), id = "none"))
  expect_false(file.exists(file))
  .recordHostSpeed(list(mkEv(c("a", "a", "b"), c(1, 1, 3))), id = "r1")
  suppressMessages(.recordHostSpeed(list(mkEv("a", 1)), id = "r2"))
  got <- readRDS(file)
  expect_setequal(names(got), c("host", "W", "S", "time"))
  expect_equal(got$host, c("a", "b"))
  expect_equal(got$W, c(3, 1), tolerance = 1e-4)   # evaluations, as of now
  expect_false(file.exists(file.path(d, "hostSpeed.rds")))   # no raw rows
  ## b has not been heard of for longer than the window, and a's old evidence has decayed to nothing
  got$time <- Sys.time() - 40 * 86400
  saveRDS(got, file)
  suppressMessages(.recordHostSpeed(list(mkEv("a", 1)), id = "r3"))
  got <- readRDS(file)
  expect_equal(got$host, "a")
  expect_equal(got$W, 1, tolerance = 1e-4)
  expect_equal(dir(d, pattern = "tmp$"), character(0))   # written through a file that is renamed
})

test_that("a raw hostSpeed.rds written before the summary existed is summarised once, with the new record", {
  d <- withr::local_tempdir()
  withr::local_options(clusters.reservationsPath = d, clusters.hostSpeedDays = 30)
  saveRDS(data.frame(host = "old", n = 3L, median = 1, p90 = 2, ratio = 1, time = Sys.time(), id = "r0",
                     stringsAsFactors = FALSE), file.path(d, "hostSpeed.rds"))   # before `workers` existed
  expect_no_warning(.recordHostSpeed(list(mkEv(c("a", "b"), c(1, 2))), id = "r1"))
  got <- readRDS(file.path(d, "hostSpeedSummary.rds"))
  expect_equal(got$host, c("a", "b", "old"))
  expect_equal(got$W[got$host == "old"], 3, tolerance = 1e-4)
  expect_false(file.exists(file.path(d, "hostSpeed.rds")))
})

test_that("the end-of-fit table is shown once for all evaluations", {
  expect_message(.showHostSpeed(list(mkEv(c("a", "b"), c(1, 3)), mkEv("a", 1))), "Evaluation speed")
  expect_silent(.showHostSpeed(list(data.frame(seconds = 1, value = 0))))
})

test_that("a failed write is a warning, not an error", {
  withr::local_options(clusters.reservationsPath = withr::local_tempdir())
  testthat::local_mocked_bindings(.hostSpeedFile = function(...) stop("disk full"))
  expect_warning(suppressMessages(.recordHostSpeed(list(mkEv("a", 1)), id = "r")), "disk full")
})

test_that("DEoptimIterative() on a local PSOCK cluster writes hostSpeedSummary.rds", {
  skip_on_cran()
  skip_if_not_installed("DEoptim")
  d <- withr::local_tempdir()
  cachePath <- withr::local_tempdir()
  withr::local_options(clusters.reservationsPath = d, reproducible.cachePath = cachePath)
  cl <- localTestCluster(2)
  fn <- function(par) { Sys.sleep(0.01); sum((par - 0.3)^2) }   # evaluations that take time: a ratio of 0 or NaN is no evidence
  suppressWarnings(suppressMessages(
    clusters:::DEoptimIterative(fn, lower = c(a = 0, b = 0), upper = c(a = 1, b = 1),
                                control = list(NP = 8L, itermax = 2L, trace = FALSE, cluster = cl),
                                figurePath = FALSE, progressFile = FALSE, .plots = NULL, cachePath = cachePath,
                                runName = "hs", .verbose = -1)))
  got <- readRDS(file.path(d, "hostSpeedSummary.rds"))
  expect_equal(got$host, Sys.info()[["nodename"]])   # one row for the host, whatever the chunks
  expect_gt(got$W, 0)
  expect_false(file.exists(file.path(d, "hostSpeed.rds")))
  ## a rerun replays the cached chunks: nothing was computed, so nothing is added
  suppressWarnings(suppressMessages(
    clusters:::DEoptimIterative(fn, lower = c(a = 0, b = 0), upper = c(a = 1, b = 1),
                                control = list(NP = 8L, itermax = 2L, trace = FALSE, cluster = cl),
                                figurePath = FALSE, progressFile = FALSE, .plots = NULL, cachePath = cachePath,
                                runName = "hs", .verbose = -1)))
  expect_identical(readRDS(file.path(d, "hostSpeedSummary.rds")), got)
})

## Slow hosts are used last, and only for the shortfall.

test_that(".recordHostSpeed stores the number of distinct workers per host", {
  ev <- data.frame(seconds = c(1, 1, 1, 3), value = 0, host = c("a", "a", "a", "b"), pid = c(1L, 2L, 2L, 7L))
  got <- .recordHostSpeed(list(ev), id = "w")   # the chunk's rows, as they are summarised
  expect_equal(got$workers[match(c("a", "b"), got$host)], c(2L, 1L))
})

test_that("a chunk's id carries the run name, and a fit without one is named by its process", {
  expect_equal(.chunkId("hs", 3L), "hs_3")
  expect_equal(.chunkId(NULL, 3L), paste0("pid", Sys.getpid(), "_3"))
  expect_equal(.chunkId("", 3L), paste0("pid", Sys.getpid(), "_3"))
  expect_equal(.chunkId(12.3, 930L), "12.3_930")
})

test_that("the speeds file is read under the lock, or NULL without one", {
  withr::local_options(clusters.reservationsPath = withr::local_tempdir())
  expect_null(.readHostSpeeds())
  .recordHostSpeed(list(mkEv(c("a", "b"), c(1, 2))), id = "r1")
  expect_equal(.readHostSpeeds()$host, c("a", "b"))
  saveRDS("not a table", .hostSpeedFile())
  expect_equal(.readHostSpeeds(), "not a table")   # .hostSpeedFactor() ignores what is not a data frame
})

test_that("each row records the workers every cluster had booked on the host, by nodename", {
  withr::local_options(clusters.reservationsPath = withr::local_tempdir())
  cl <- structure(list(), class = "cluster")
  expect_null(.bookedByNodename(cl))                       # not built by plan_psock_min()
  attr(cl, "hostNodenames") <- c(pinus = "A127584", localhost = "A159568", abies = "A127585")
  expect_null(.bookedByNodename(cl))                       # nothing booked
  reserveCores(data.frame(host = c("pinus", "localhost"), assign = c(3L, 10L)))
  reserveCores(data.frame(host = c("pinus", "zzz"), assign = c(11L, 2L)))
  booked <- .bookedByNodename(cl)
  expect_equal(booked[c("A127584", "A159568")], c(A127584 = 14L, A159568 = 10L))
  expect_false("zzz" %in% names(booked))
  got <- .recordHostSpeed(list(mkEv(c("A127584", "A127585"), c(1, 2))), id = "r1", booked = booked)
  expect_equal(got$booked[match(c("A127584", "A127585"), got$host)], c(14L, NA))
  ## a cluster whose reservation ledger cannot be read is no reason to fail the fit
  withr::local_options(clusters.useReservations = FALSE)
  expect_null(.bookedByNodename(cl))
})

## The shared ledgers were read and rewritten after every generation: 2.9 s with all workers idle at 367k rows.

test_that("records kept in memory and flushed leave the summaries a write per record would", {
  recs <- list(list(mkEv(c("a", "a", "b"), c(1, 1, 3)), "r1"), list(mkEv("a", 2), "r2"),
               list(mkEv(c("a", "b"), c(1, 2)), "r3"))
  run <- function(pending) {
    d <- withr::local_tempdir()
    withr::local_options(clusters.reservationsPath = d, clusters.hostSpeedDays = 30)
    saveRDS(data.frame(host = "old", W = 3, S = 0.5, time = Sys.time()), .hostSpeedFile())
    for (r in recs) {
      .recordHostSpeed(r[[1]], id = r[[2]], pending = pending)
      .recordFitMemory(list(transform(r[[1]], peakGB = as.numeric(nchar(r[[2]])))), runName = "x", id = r[[2]],
                       pending = pending)
    }
    if (is.environment(pending)) {
      expect_equal(nrow(readRDS(.hostSpeedFile())), 1L)   # nothing written yet
      .flushRecords(pending)
    }
    lapply(list(.hostSpeedFile(), .fitMemoryFile()), function(f) { x <- readRDS(f); x$time <- NULL; x })
  }
  expect_equal(run(new.env()), run(NULL), tolerance = 1e-6)
})

test_that("a fit writes the ledgers at each rebalance and at its end, not after each generation", {
  skip_on_cran()
  skip_if_not_installed("DEoptim")
  d <- withr::local_tempdir()
  withr::local_options(clusters.reservationsPath = d, reproducible.cachePath = withr::local_tempdir(),
                       clusters.rebalanceEvery = 3L)
  cl <- localTestCluster(2)
  recorded <- NULL
  recordHostSpeed <- .recordHostSpeed
  testthat::local_mocked_bindings(.recordHostSpeed = function(...) {
    new <- recordHostSpeed(...)
    recorded <<- rbind(recorded, new)
    invisible(new)
  })
  seen <- integer(0)
  attr(cl, "rebalance") <- function(cl) { seen <<- c(seen, nrow(.readHostSpeeds())); cl }
  writes <- character(0)
  replaceRecords <- .replaceRecords
  testthat::local_mocked_bindings(.replaceRecords = function(file, rawFile, new, merge, build, pending = NULL,
                                                             hardware = NULL) {
    if (is.null(pending)) writes <<- c(writes, basename(file))   # a write to the shared file
    replaceRecords(file, rawFile, new, merge, build, pending, hardware)
  })
  N <- 8L
  fn <- function(par) { Sys.sleep(0.01); sum((par - 0.3)^2) }   # evaluations that take time: a ratio of 0 or NaN is no evidence
  suppressWarnings(suppressMessages(
    clusters:::DEoptimIterative(fn, lower = c(a = 0, b = 0), upper = c(a = 1, b = 1),
                                control = list(NP = 8L, itermax = N, trace = FALSE, cluster = cl),
                                figurePath = FALSE, progressFile = FALSE, .plots = NULL,
                                cachePath = withr::local_tempdir(), runName = "hs", .verbose = -1)))
  expect_lte(sum(writes == "hostSpeedSummary.rds"), ceiling(N / 3) + 1L)
  expect_lte(sum(writes == "fitMemorySummary.rds"), ceiling(N / 3) + 1L)
  expect_true(all(seen > 0L))              # a rebalance sees the generations before it
  expect_equal(length(seen), 2L)
  expect_equal(sort(unique(recorded$id)), sort(paste0("hs_", 1:N)))   # every generation was recorded
  expect_equal(readRDS(file.path(d, "hostSpeedSummary.rds"))$W, sum(recorded$n), tolerance = 1e-3)   # and kept
})

## The summary of every raw row, kept as one row per host (2026-12-17: hostSpeed.rds was 31.6 MB, 1.47M rows,
## and every cluster build summarised it, 12 s under the allocation lock).

## the factor as it was computed from the raw rows: per-chunk predicted ratio, then the weighted mean of the
## log errors shrunk by N / (N + priorN)
rawFactor <- function(nodes, rows, beta, halfLifeDays, priorN, now) {
  i <- match(rows$host, nodes$nodename)
  workers <- ifelse(is.na(rows$booked), as.numeric(rows$workers), as.numeric(rows$booked))
  predTime <- 1 / .workerSpeed(workers, nodes$dimms[i], nodes$cores_physical[i], nodes$cores_total[i], beta)
  predTime[is.na(workers)] <- 1   # no prediction without workers
  wmedian <- function(x, w) { o <- order(x); x <- x[o]; w <- w[o]; x[which(cumsum(w) >= sum(w) / 2)[1]] }
  predRatio <- stats::ave(seq_len(NROW(rows)), rows$id, FUN = function(j) predTime[j] / wmedian(predTime[j], rows$n[j]))
  logError <- log(rows$ratio) - log(predRatio)
  weight <- rows$n * 2^(-as.numeric(difftime(now, rows$time, units = "days")) / halfLifeDays)
  vapply(nodes$nodename, function(h) {
    k <- rows$host == h
    if (!any(k)) return(1)
    N <- sum(weight[k])
    exp(-stats::weighted.mean(logError[k], weight[k]) * N / (N + priorN))
  }, numeric(1), USE.NAMES = FALSE)
}

## `chunks` chunks of raw rows for the hosts of `nodes`, the chunk c recorded `ageDays[c]` days before `now`
rawChunks <- function(nodes, chunks, now, seed = 1, id = "run") {
  set.seed(seed)
  do.call(rbind, lapply(seq_len(chunks), function(k) {
    data.frame(host = nodes$nodename, n = sample(4:80, NROW(nodes), replace = TRUE),
               median = 1, p90 = 2, ratio = exp(rnorm(NROW(nodes), sd = 0.3)),
               time = now - runif(1, 0, 10) * 86400, id = paste0(id, "_", k),
               workers = sample(c(1:16, NA), NROW(nodes), replace = TRUE),
               booked = sample(c(1:20, NA, NA), NROW(nodes), replace = TRUE), stringsAsFactors = FALSE)
  }))
}

test_that("the summary, added to chunk by chunk, gives the factor the raw rows gave", {
  now <- Sys.time()
  nodes <- rbind(node("a"), node("b", threads = 48L), node("c", threads = 8L), node("d"))
  nodes$dimms[3] <- NA_integer_
  hw <- .hostHardware(nodes, 0.75)
  rows <- rawChunks(nodes, 25, now)
  for (half in c(1, 3)) for (priorN in c(0, 100)) {
    want <- rawFactor(nodes, rows, 0.75, half, priorN, now)
    ## a chunk at a time, in the order the fits flush them and in another
    for (ord in list(order(rows$time), sample(unique(rows$id)))) {
      summ <- NULL
      chunkIds <- if (is.numeric(ord)) unique(rows$id[ord]) else ord
      for (id in chunkIds) {
        chunk <- rows[rows$id == id, , drop = FALSE]
        summ <- .mergeEvidence(summ, .speedEvidence(chunk, hw, halfLifeDays = half, now = chunk$time[1]),
                               halfLifeDays = half)
      }
      expect_equal(.hostSpeedFactor(nodes, summ, halfLifeDays = half, priorN = priorN, now = now), want,
                   tolerance = 1e-8)
    }
    ## all at once, as a migration does
    expect_equal(.hostSpeedFactor(nodes, .speedEvidence(rows, hw, halfLifeDays = half, now = now),
                                  halfLifeDays = half, priorN = priorN, now = now), want, tolerance = 1e-8)
  }
})

test_that("a thousand chunks on seventeen hosts are seventeen rows and a few kilobytes", {
  d <- withr::local_tempdir()
  withr::local_options(clusters.reservationsPath = d)
  nodes <- do.call(rbind, lapply(sprintf("h%02d", 1:17), node))
  hw <- .hostHardware(nodes, 0.75)
  for (k in 1:10)   # ten flushes of a hundred chunks
    .replaceRecords(.hostSpeedFile(), .hostSpeedRawFile(), rawChunks(nodes, 100, Sys.time(), seed = k, id = k),
                    .mergeSpeedRows, .speedSummaryFromRaw, hardware = hw)
  expect_equal(nrow(readRDS(.hostSpeedFile())), 17L)
  expect_lt(file.size(.hostSpeedFile()), 5000)
  ## and one row per run name in the memory summary
  for (k in 1:1000)
    .recordFitMemory(list(data.frame(seconds = 1, value = 0, host = "h", pid = 1:3, peakGB = c(1, 2, k))),
                     runName = paste0("run", k %% 20), id = paste0("run", k %% 20, "_", k))
  expect_equal(nrow(readRDS(.fitMemoryFile())), 20L)
  expect_lt(file.size(.fitMemoryFile()), 5000)
  expect_equal(.memPerWorkerGB("run7"), c(median = 2, max = 987))   # the latest of run7: k = 987
})

test_that("a raw hostSpeed.rds and fitMemory.rds are each converted once and deleted", {
  d <- withr::local_tempdir()
  withr::local_options(clusters.reservationsPath = d)
  now <- Sys.time()
  nodes <- rbind(node("a"), node("b"))
  hw <- .hostHardware(nodes, 0.75)
  rows <- rawChunks(nodes, 40, now)
  saveRDS(rows, .hostSpeedRawFile())
  expect_equal(.readHostSpeeds(hardware = hw), .speedEvidence(rows, hw, now = .readHostSpeeds()$time[1]),
               tolerance = 1e-6)
  expect_false(file.exists(.hostSpeedRawFile()))
  expect_equal(nrow(readRDS(.hostSpeedFile())), 2L)
  ## a process still on an older clusters recreates the raw file: the summary is not rebuilt from it
  saveRDS(rows[1:3, ], .hostSpeedRawFile())
  before <- readRDS(.hostSpeedFile())
  expect_identical(.readHostSpeeds(hardware = hw), before)
  ## memory: the latest row of each run name is what was used, and is all that is kept
  mem <- data.frame(runName = c("e1", "e1", "e2", "e1", "e3"), id = paste0("id", 1:5),
                    time = now - c(5, 3, 4, 1, 40) * 86400, workers = 4L, memMedianGB = c(1, 2, 3, 4, 5),
                    memMaxGB = c(10, 20, 30, 40, 50), stringsAsFactors = FALSE)
  saveRDS(mem, .fitMemoryRawFile())
  expect_equal(.memPerWorkerGB("e1"), c(median = 4, max = 40))
  expect_equal(.memPerWorkerGB("e2"), c(median = 3, max = 30))
  expect_true(is.na(.memPerWorkerGB("e3")))   # older than the window
  expect_false(file.exists(.fitMemoryRawFile()))
  got <- readRDS(.fitMemoryFile())
  expect_equal(sort(got$runName), c("e1", "e2"))
  expect_setequal(names(got), c("runName", "time", "workers", "memMedianGB", "memMaxGB"))
})
