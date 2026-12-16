

## A per-process record of objective-function evaluations. DEoptim() returns the final population
## but not its objective values, so each new evaluation -- its value and how long it took -- is
## recorded where it runs (this process, or a PSOCK worker) and gathered after every chunk: seconds,
## value, the host and process that ran it, its start and end time (that machine's clock), and the
## process's peak memory so far (`rss`, GB; see .peakRssGB()).
.deoptimRecord <- new.env(parent = emptyenv())

.deoptimRecordFields <- c("keys", "vals", "secs", "hosts", "pids", "starts", "ends", "rss")

.parKey <- function(par) paste(sprintf("%a", as.numeric(par)), collapse = ",")

.deoptimRecordTake <- function() {
  out <- mget(.deoptimRecordFields, envir = .deoptimRecord, ifnotfound = list(NULL))
  rm(list = intersect(.deoptimRecordFields, names(.deoptimRecord)), envir = .deoptimRecord)
  out
}

## Take, and clear, the records of this process and of every worker of `cl`.
.deoptimRecordTakeAll <- function(cl = NULL) {
  recs <- list(.deoptimRecordTake())
  if (!is.null(cl))
    recs <- c(recs, parallel::clusterCall(cl, .deoptimRecordTake))
  stats::setNames(lapply(.deoptimRecordFields, function(f) unlist(lapply(recs, `[[`, f))),
                  .deoptimRecordFields)
}

## Give the workers of `cl` that do not hold it yet the objective `fn` and its arguments `dotsList`, as
## `id` (a digest of both): each worker keeps one objective, in its global environment. A rebuilt or
## new worker holds none and gets it; one holding another objective gets this one. Returns the indices
## of the workers sent to, invisibly.
.shipObjective <- function(cl, fn, dotsList, id) {
  stopifnot(is.character(id), length(id) == 1L)
  held <- vapply(parallel::clusterCall(cl, .heldObjectiveId), as.character, character(1))
  need <- which(held != id)
  if (length(need))
    parallel::clusterCall(cl[need], .holdObjective, fn, dotsList, id)
  invisible(need)
}

.heldObjectiveId <- function() get0(".clustersObjectiveId", envir = globalenv(), inherits = FALSE, ifnotfound = "")

.holdObjective <- function(fn, dotsList, id) {
  assign(".clustersObjective", fn, envir = globalenv())
  assign(".clustersObjectiveDots", dotsList, envir = globalenv())
  assign(".clustersObjectiveId", id, envir = globalenv())
  NULL
}

## The objective a worker holds (.shipObjective()), called on `par` with its arguments
.shippedObjective <- function(par) {
  do.call(get(".clustersObjective", envir = globalenv()),
          c(list(par), get(".clustersObjectiveDots", envir = globalenv())), quote = TRUE)
}

## `fn`, except that a parameter set whose value is already known returns that value instead of
## being evaluated again, and every new evaluation is recorded with its elapsed seconds. Built in its
## own small frame, not in the caller's, because DEoptim sends this closure to the workers.
.memoObjFun <- function(fn, knownKeys, knownVals) {
  force(fn); force(knownKeys); force(knownVals)
  function(par, ...) {
    key <- .parKey(par)
    hit <- match(key, knownKeys)
    if (!is.na(hit)) return(knownVals[[hit]])
    started <- proc.time()[["elapsed"]]
    startedAt <- as.numeric(Sys.time())
    val <- fn(par, ...)
    .deoptimRecord$hosts <- c(.deoptimRecord$hosts, Sys.info()[["nodename"]])
    .deoptimRecord$pids <- c(.deoptimRecord$pids, Sys.getpid())
    .deoptimRecord$starts <- c(.deoptimRecord$starts, startedAt)
    .deoptimRecord$ends <- c(.deoptimRecord$ends, as.numeric(Sys.time()))
    .deoptimRecord$rss <- c(.deoptimRecord$rss, .peakRssGB())
    .deoptimRecord$secs <- c(.deoptimRecord$secs, proc.time()[["elapsed"]] - started)
    .deoptimRecord$keys <- c(.deoptimRecord$keys, key)
    .deoptimRecord$vals <- c(.deoptimRecord$vals, val)
    val
  }
}

## The random-number state of this session (NULL before the first draw), and the way back to one.
.rngState <- function() {
  if (exists(".Random.seed", envir = globalenv(), inherits = FALSE)) get(".Random.seed", envir = globalenv())
}
.rngRestore <- function(seed) if (!is.null(seed)) assign(".Random.seed", seed, envir = globalenv())

## `control$itermax` DEoptim generations from `control$initialpop` that cost only the new trial
## evaluations: DEoptim evaluates its initial population first, and the carried population's values
## (`known`) come from the lookup instead. The final population's values are returned as
## `member$popval`, which seeds the next chunk, also when this chunk is loaded from the cache; every
## new evaluation's seconds, value, host, pid, start, end and the worker's peak memory as `member$evaluations`.
.DEoptimChunk <- function(fn, lower, upper, control, known, dotsList, shipId = NULL) {
  memoFn <- .memoObjFun(fn, known$keys, known$vals)
  seed <- .rngState()
  ## If a worker dies, the chunk runs again on a rebuilt cluster (see .runWithRebuild()), from the same
  ## random-number state, so it draws the same trial vectors.
  attempt <- function(cl) {
    .rngRestore(seed)
    invisible(.deoptimRecordTakeAll(cl))   # nothing left over from an interrupted chunk
    if (!is.null(cl)) control$cluster <- cl
    ## DEoptim sends its fn and arguments to every worker with every generation (parApply). They can be
    ## large (mpbRedTopSpread's objective, ~1 MB: 16 of a generation's 26 s went to sending it, ~0.26 s a
    ## worker through the ssh tunnels). With `shipId`, each worker gets them once (.shipObjective()), and
    ## DEoptim sends only a small function that calls the worker's copy.
    shipped <- !is.null(cl) && !is.null(shipId)
    if (shipped) .shipObjective(cl, fn, dotsList, shipId)
    ## quote = TRUE: an argument that is code (e.g. a quote({...})) reaches fn as is, not run here
    out <- do.call(DEoptim::DEoptim,
                   c(list(fn = if (shipped) .memoObjFun(.shippedObjective, known$keys, known$vals) else memoFn,
                          lower = lower, upper = upper, control = control),
                     if (!shipped) dotsList),
                   quote = TRUE)
    list(out = out, recs = .deoptimRecordTakeAll(cl))
  }
  ran <- .runWithRebuild(control$cluster, attempt)
  ## the caller carries on with the rebuilt cluster (DEoptimIterative() collects it)
  if (!identical(ran$cluster, control$cluster)) .deoptimRecord$cluster <- ran$cluster
  out <- ran$value$out
  recs <- ran$value$recs
  ## where the draws left the random-number state: a chunk loaded from the cache sets it again (see
  ## .rngRestore()), so the next chunk starts where it would have in an uninterrupted fit
  out$rngEnd <- .rngState()
  keys <- c(known$keys, recs$keys)
  vals <- c(known$vals, recs$vals)
  out$member$popval <- unname(vals[match(apply(out$member$pop, 1, .parKey), keys)])
  out$member$evaluations <- data.frame(
    seconds = as.numeric(recs$secs), value = as.numeric(recs$vals),
    host = as.character(recs$hosts), pid = as.integer(recs$pids),
    start = as.POSIXct(recs$starts, origin = "1970-01-01"), end = as.POSIXct(recs$ends, origin = "1970-01-01"),
    peakGB = rep_len(as.numeric(recs$rss), length(recs$secs)))   # NA from workers that do not report it
  out
}

## One line for a chunk's evaluation times, e.g. "880 evaluations: 1.2 / 3.4 / 9.8 / 25.1 s (min / median /
## 90% / max); 11.2 s per generation".
.evaluationTimes <- function(evaluations, generations, wallSeconds) {
  s <- evaluations$seconds
  q <- if (length(s)) round(stats::quantile(s, c(0, 0.5, 0.9, 1), names = FALSE), 1) else rep(NA, 4)
  paste0(length(s), " evaluations: ", paste(q, collapse = " / "), " s (min / median / 90% / max); ",
         round(wallSeconds / max(1, generations), 1), " s per generation")
}

## NP for a cluster of `nWorkers`. DEoptim evaluates the population one member per worker, so a
## larger NP leaves members queued behind busy workers and a smaller one leaves workers idle.
.clusterNP <- function(NP, nWorkers) {
  nWorkers <- as.integer(nWorkers)
  if (!length(nWorkers) || nWorkers == 0L) return(NP)
  if (nWorkers < 4L)
    stop("DEoptim needs at least 4 population members, one per worker, but the cluster has only ",
         nWorkers, " worker(s). Wait for free cores (options(clusters.waitForCores = )) or run ",
         "fewer fits at once.", call. = FALSE)
  if (!is.null(NP) && !is.na(NP) && !identical(as.integer(NP), nWorkers))
    message("NP set to ", nWorkers, ", the number of workers in the cluster (", NP, " was requested)")
  nWorkers
}

## DEoptim settings a caller passes through clusterSetup(). Every name must be a DEoptim.control()
## argument: a misspelt setting silently falling back to a default is how `.c` went unused.
## `cluster` and `parallelType` are this package's to set.
.deoptimControlArgs <- function(controlArgs) {
  if (is.null(controlArgs) || !length(controlArgs)) return(list())
  controlArgs <- as.list(controlArgs)
  nms <- names(controlArgs)
  if (is.null(nms) || any(!nzchar(nms)))
    stop("controlArgs must be a named list of DEoptim.control() settings", call. = FALSE)
  known <- setdiff(names(formals(DEoptim::DEoptim.control)), c("cluster", "parallelType"))
  bad <- setdiff(nms, known)
  if (length(bad))
    stop("Not DEoptim.control() settings: ", paste(bad, collapse = ", "),
         ". Valid names: ", paste(known, collapse = ", "), call. = FALSE)
  controlArgs
}

## The bound an objective function can prune against: the worst value the CURRENT population would
## accept. DE compares each trial with ITS OWN parent, so a trial scoring worse than the worst parent
## scores worse than its own parent too and is certain to be rejected -- stopping such a trial early
## cannot change which members survive, only the time spent proving they do not.
##
## MAX, deliberately, not a quantile. A p90 bound would discard trials that beat their own parent,
## i.e. exactly the good-but-slow trials this must not lose. The bound is on VALUE, never on elapsed
## time, so a slow evaluation heading for a good score always runs to completion.
##
## `failVal` (by default 1e6) trials are excluded: a population holding even one of them would otherwise
## put the bound at the fail value, which prunes nothing. `Inf` means "no bound" and is the objective function's default,
## so returning it is the safe no-op whenever the population says nothing usable.
.prunePopulationBound <- function(popval, failVal = .deoptimFailVal) {
  v <- suppressWarnings(as.numeric(popval))
  v <- v[is.finite(v) & v < failVal]
  if (!length(v)) return(Inf)
  max(v)
}

## `fn` is user-supplied, and DEoptim passes the extra arguments straight through to it, so sending
## `pruneAbove` to an objective function declaring neither it nor `...` is an "unused argument" error.
## Send the bound only where it can be received.
.fnTakesPruneAbove <- function(fn) {
  nms <- names(formals(fn))
  isTRUE("pruneAbove" %in% nms || "..." %in% nms)
}

## Periodic re-scoring of the surviving population (`options(clusters.deoptimRescoreEvery = k)`).
## DE never evaluates a surviving member again, so on a noisy objective a lucky low draw stays in the
## population for good. Every k generations each member is evaluated once more, and the value DEoptim
## holds for it becomes the running mean of all its evaluations. The running sums live in `stats`
## (one entry per distinct member, by .parKey).
##
## After a chunk: a member DEoptim carried over already holds its mean, so its sums carry over too; a
## member that replaced another holds one new evaluation, so its sums start from that value.
.rescoreUpdate <- function(stats, keys, popval) {
  first <- !duplicated(keys)                  # `keys` and `popval` are aligned by population row
  keys <- keys[first]
  vals <- popval[first]
  hit <- match(keys, stats$keys)
  n <- ifelse(is.na(hit), ifelse(is.na(vals), 0L, 1L), stats$n[hit])
  sum <- ifelse(is.na(hit), ifelse(is.na(vals), 0, vals), stats$sum[hit])
  list(keys = keys, n = as.integer(n), sum = as.numeric(sum))
}

.rescoreAdd <- function(stats, keys, vals) {
  i <- match(keys, stats$keys)
  stats$n[i] <- stats$n[i] + 1L
  stats$sum[i] <- stats$sum[i] + vals
  stats
}

.rescoreMeans <- function(stats, keys) {
  i <- match(keys, stats$keys)
  ifelse(stats$n[i] > 0L, stats$sum[i] / stats$n[i], NA_real_)
}

## Evaluate each row of `pop` once. The evaluating function is built in its own small frame, as
## .memoObjFun is, because it is sent to the workers.
.rescoreFn <- function(fn, args, parNames) {
  force(fn); force(args); force(parNames)
  function(par) do.call(fn, c(list(stats::setNames(par, parNames)), args), quote = TRUE)
}
.rescorePopulation <- function(fn, pop, args, parNames, cl) {
  ## apply() and parApply() on a matrix with no rows call `f` ONCE, in this process, on a vector of
  ## zeros to learn the result type. For an objective that runs on data the workers hold, that is an
  ## evaluation in the master without the data (FireSense ELF 6.6.2, 2026-10-20: every member held the
  ## fail value, nothing was to be re-scored, and the master died in the objective's fallback).
  if (!NROW(pop)) return(numeric(0))
  f <- .rescoreFn(fn, args, parNames)
  vals <- if (is.null(cl)) apply(pop, 1, f) else parallel::parApply(cl, pop, 1, f)
  ## Without a cluster the objective runs here, and may draw random numbers (a noisy objective): the
  ## state it left is kept for a re-score loaded from the cache (see .rngRestore())
  attr(vals, "rngEnd") <- .rngState()
  vals
}

## The objective's fail value: a member at or above it was refused, not scored (see .prunePopulationBound).
.deoptimFailVal <- 1e6

## Does the population hold no member the objective scored?
.allFailed <- function(popval, failVal = .deoptimFailVal) {
  v <- suppressWarnings(as.numeric(popval))
  length(v) > 0L && all(!is.finite(v) | v >= failVal)
}

#' The DEoptim early-stop settings, in full
#'
#' Resolves the settings that decide when [DEoptimIterative()] stops a fit that has stopped improving:
#' an element of `convergence` wins, else the matching `clusters.*` option, else the default.
#' A caller that caches a whole fit can put the result in its cache key.
#'
#' @param convergence `NULL`, or a list with any of `window`, `minGenerations`, `se`, `sdChange`
#'   (see [DEoptimIterative()]).
#' @return A list with `window`, `minGenerations`, `se` and `sdChange`.
#' @export
deoptimConvergence <- function(convergence = NULL) {
  map <- c(window = "deoptimConvergenceWindow", minGenerations = "deoptimMinGenerations",
           se = "deoptimConvergenceSE", sdChange = "deoptimConvergenceSDChange")
  unknown <- setdiff(names(convergence), names(map))
  if (length(unknown))
    stop("convergence has unknown element(s): ", paste(unknown, collapse = ", "),
         "; use any of ", paste(names(map), collapse = ", "))
  lapply(stats::setNames(names(map), names(map)), function(nm)
    if (is.null(convergence[[nm]])) .clustersOption(map[[nm]]) else convergence[[nm]])
}

#' Run DEoptim in cached chunks of generations
#'
#' Runs [DEoptim::DEoptim()] a few generations at a time (`iterStep` in `...`, default 1),
#' starting each call from the previous call's population, and caches every chunk with
#' [reproducible::Cache()], so a fit that is interrupted resumes from its last finished chunk.
#' Between chunks it can re-score the surviving population (`options(clusters.deoptimRescoreEvery)`, default 10 generations; 0 never),
#' draws progress figures with `SpaDES.core::Plots()` when `figurePath` is a path, and stops early
#' once the population has stopped improving (see `.deoptimPopulationConverged()`).
#'
#' A first chunk after which every member holds the objective's fail value (`failValue`: the objective
#' refused every parameter set) cannot be fitted from, so the call stops with an error of class
#' `deoptimNoFeasibleMember` (elements `generations` and `failVal`); a caller can catch it and start
#' again from a population the objective accepts (`control$initialpop`). Such members are never
#' re-scored.
#'
#' @param fn The objective function, as for [DEoptim::DEoptim()].
#' @param lower,upper Parameter bounds, as for [DEoptim::DEoptim()]. The names of `lower` label the
#'   parameters in the progress figures (V1, V2, ... when `lower` is unnamed).
#' @param control A list of [DEoptim::DEoptim.control()] settings. Only what is set here is used;
#'   the rest get this function's defaults. `itermax` is the total number of generations.
#' @param ... Passed to `fn`, except `iterStep` (generations per DEoptim call) and `rep`.
#' @param .plots Passed to `SpaDES.core::Plots()` as `types` for the progress figures.
#' @param figurePath Folder for the progress figures, or `FALSE` for none.
#' @param cachePath Passed to the progress figures that read the cache.
#' @param runName Distinguishes this fit's cached chunks from another fit's.
#' @param .verbose Passed to [reproducible::Cache()].
#' @param progressFile Where to write the fit's progress, a long-format csv read by [DEoptimDashboard()]
#'   (columns `time`, `generation`, `variable`, `best`, `q10`, `median`, `q90`): after each chunk one row
#'   for the objective (`variable = "objective"`) and one per parameter, and a `FINISHED` row when the call
#'   returns. `NULL` (the default) writes `DEoptimProgress_<runName>.csv` in `figurePath`, or in the working
#'   directory when `figurePath` is `FALSE`; `FALSE` writes none; a character path is that file. The file is
#'   emptied when the call starts, so a fit resumed from the cache rewrites its history.
#' @param convergence The early-stop settings: a list with any of `window` (generations over which the
#'   population median must have stopped improving), `minGenerations` (never stop before this many),
#'   `se` (the improvement allowed, in standard errors of the median) and `sdChange` (the change in spread
#'   allowed, as a fraction of the earlier spread). What is missing comes from
#'   `options(clusters.deoptimConvergenceWindow, clusters.deoptimMinGenerations, clusters.deoptimConvergenceSE,
#'   clusters.deoptimConvergenceSDChange)`, then the defaults (300, 350, 1, 0.1); see [deoptimConvergence].
#'   These are not in the cache key of any chunk, so a fit that stopped early resumes from its cached
#'   generations and continues when rerun with a stricter rule.
#' @param plotEvery Generations between progress figures: a chunk's figures are drawn when its
#'   generations include a multiple of `plotEvery`. The final chunk's figures are always drawn, even
#'   when that chunk is replayed from the cache. `1` draws them after every chunk.
#' @param failValue The value `fn` returns for a parameter set it refuses. Members at or above it, and
#'   non-finite members, count as refused: they are not re-scored, set no prune bound, and are left out
#'   of the convergence check and the progress figures. The default, `1e6`, suits an objective whose
#'   real values stay below it; one whose values can exceed it (e.g. a negative log-likelihood summed over
#'   many cells) should refuse with `Inf` and pass `failValue = Inf`.
#'
#' @return A list with one [DEoptim::DEoptim()] result per chunk run, in order.
#' @export
DEoptimIterative <- function(fn, lower, upper, control, ...,
                              # formulaToFit, covMinMax, tests, maxFireSpread, mutuallyExclusive,
                              # doObjFunAssertions, Nreps, objFunCoresInternal, thresh, rep,
                              .plots, figurePath, cachePath, runName = 1, .verbose = TRUE,
                              plotEvery = 25L, progressFile = NULL, convergence = NULL,
                              failValue = 1e6) {
  DE <- list()
  convergence <- deoptimConvergence(convergence)
  progressFile <- .progressStart(progressFile, figurePath, runName)
  ranEvaluations <- list()   # evaluations computed in this call, not replayed from the cache
  ## The host-speed and memory records stay here and are written to the shared ledgers when the workers are
  ## rebalanced (which reads them) and when the fit ends, not after every generation (see .replaceRecords()).
  pendingRecords <- new.env()
  on.exit(.flushRecords(pendingRecords), add = TRUE)
  ## Progress figures are drawn by the master while every worker waits: 8.3 s of each 53 s generation
  ## (16% of the wall time) in a FireSense fit (ELF 4.2.2, 2026-09-28). They are drawn only for a chunk
  ## whose generations include a multiple of `plotEvery`, and always for the final chunk.
  plotEvery <- max(1L, as.integer(plotEvery))
  ## progress plots are drawn with SpaDES.core::Plots(): say so now, not after the first generations
  if (!isFALSE(figurePath) && !requireNamespace("SpaDES.core", quietly = TRUE))
    stop("DEoptim progress plots use SpaDES.core::Plots(); install SpaDES.core or use figurePath = FALSE")
  dots <- list(...)
  objFunArgs <- list(...)
  ## `iterStep` generations run in each DEoptim call, as fireSenseUtils::runDEoptim documents; each call
  ## is one cached chunk, plotted when it finishes, and a shorter step loses less work to an outage. With
  ## more than one generation per call, DEoptim's CR/F adaptation is turned off (c = 0; see below). It is not
  ## an objective-function argument.
  iterStep <- if (is.null(dots$iterStep)) 1L else max(1L, as.integer(dots$iterStep))
  objFunArgs$iterStep <- NULL
  ## Can this objective function receive the adaptive prune bound? Asked once, not once per chunk.
  sendPruneAbove <- .fnTakesPruneAbove(fn)
  ## Re-score the surviving population every `rescoreEvery` generations (default 10; 0: never); see .rescoreUpdate
  rescoreEvery <- max(0L, as.integer(.clustersOption("deoptimRescoreEvery")))
  rescoreArgs <- as.list(getOption("clusters.deoptimRescoreArgs", list()))
  rescoreStats <- NULL
  ## Move the workers to where a new build would put them every `rebalanceEvery` generations (0: never);
  ## see .rebalanceFn(). The cluster is not in any cache key, so this changes no cached generation.
  rebalanceEvery <- max(0L, as.integer(getOption("clusters.rebalanceEvery", 100L)))
  ## integers whatever type itermax has: the chunk length is in the cache key, and 2 and 2L digest differently
  chunkEnds <- as.integer(unique(pmin(seq_len(ceiling(control$itermax / iterStep)) * iterStep, control$itermax)))
  chunkLengths <- diff(c(0L, chunkEnds))
  itersToDo <- seq_along(chunkEnds)
  if (is.null(dots$rep)) {
    dots$rep <- runName
  }

  ## Defaults only for what the caller did not set: NP is the caller's (the number of workers the
  ## cluster was built with) and so is strategy. Merging the other way replaced both, so NP was
  ## always 10 x parameters and strategy always 3.
  a <- list(VTR = -Inf, strategy = 3L, NP = NA, itermax = 1, CR = 0.5,
            F = 0.8, bs = FALSE, trace = 1, initialpop = NULL, storepopfrom = 2,
            storepopfreq = 1, p = 0.2, c = 0.5, reltol = 0.1, steptol = 500,
            parallelType = "none", packages = NULL, parVar = NULL, foreachArgs = list(),
            parallelArgs = NULL)

  shippedDigest <- shippedObjectsDigest(control) # before as.list(), which drops attributes
  control <- modifyList(a, as.list(control))
  ## a cluster the caller built has parallelly's 30-day socket timeout: bound the wait for a dead worker
  if (!is.null(control$cluster)) .setWorkerTimeout(control$cluster)

  ## DEoptim (2.2.8, src/de4_0.c) adapts F with meanF = (1 - c) * meanF + c * goodF2 / goodF, and goodF only grows
  ## on a successful trial and is not reset within a call: when a call's first generation has no successful trial,
  ## meanF is NaN from then on and every later trial vector is NaN (a FireSense fit, iterStep 5, c = 0.1, failed on
  ## all 110 workers at generation ~141, 2026-09-15). One generation per call never reaches the update.
  if (iterStep > 1L && isTRUE(control$c > 0)) {
    message("iterStep = ", iterStep, " runs several DEoptim generations per call, where DEoptim's CR/F adaptation ",
            "can turn every trial vector into NaN; running with c = 0 instead of c = ", control$c)
    control$c <- 0
  }

  opts <- options("reproducible.showSimilar" = FALSE)
  on.exit(options(opts), add = TRUE)

  ## The objective function and its arguments are the same in every generation: digest them once
  ## here, instead of Cache() digesting them again in each generation. The data shipped to the workers
  ## is part of what the objective computes on, so its digest (made once, by clusterSetup()) is in too:
  ## without it, two fits differing only in that data shared every generation.
  fixedDigest <- reproducible::.robustDigest(
    if (is.null(shippedDigest)) list(formals(fn), body(fn), objFunArgs)
    else list(formals(fn), body(fn), objFunArgs, shippedDigest))
  known <- list(keys = NULL, vals = NULL)

  cacheIds <- lapply(seq(itersToDo), function(x) NULL)
  if (FALSE) {
    prevRun <- 1
    sc1 <- showCache(userTags = "DEoptimForCache_1_", after = "2025-05-01 16:40:00", before = "2025-05-05 08:17:00")
    sc2 <- sc1[tagKey == "function"] |> setorderv(cols = "createdDate", order = 1L)
    prevRunCacheIds <- sc2$cacheId
    cacheIds <- c(as.list(prevRunCacheIds), lapply(1:500, function(x) NULL))
  }

  ## an R error ends the file with an ERRORED row; a killed process writes nothing and stays STOPPED
  withCallingHandlers({
  for (iter in itersToDo) {

    control$itermax <- chunkLengths[iter]
    ## no intermediate populations: nothing here uses them, and DEoptim fails indexing them
    ## ("attempt to select less than one element") when storepopfrom is inside a short chunk
    control$storepopfrom <- control$itermax + 1L
    controlForCache <- controlForCache(control)
    chunkStarted <- proc.time()[["elapsed"]]

    if (FALSE) { # for interactive use
      fn(apply(cbind(lower, upper), 1, mean),
         quotedSpread = list(...)$quotedSpread, objFunInner = objFunInner, ...)
    }
    if (TRUE) {
      if (Require:::isRstudio() && FALSE) {
        fn(apply(do.call(rbind, list(lower, upper)), 2, function(x)
          runif(1, min = x[1], max = x[2])), ... )
      }
      DE[[iter]] <- reproducible::Cache(
        .DEoptimChunk,
        fn = fn,
        lower = lower,
        upper = upper,
        control = control,
        known = known,
        dotsList = objFunArgs,
        ## the workers hold fn and its arguments under this id, sent once instead of every generation;
        ## it is fixedDigest, which is already in the key
        shipId = if (!is.null(control$cluster)) paste(unlist(fixedDigest), collapse = ""),
        ## fn and its arguments are in fixedDigest; initialpop, NP and strategy in controlForCache;
        ## the chunk's length is not in controlForCache, and chunks of different lengths differ
        omitArgs = c("fn", "control", "known", "dotsList", "shipId"),
        ## With re-scoring, the values the carried members hold are running means, which the initial
        ## population alone no longer determines; they join the key.
        ## DEoptim draws its trial vectors from the random-number state the chunk starts with, so fits
        ## that differ only in their seed must not share chunks.
        .cacheExtra = c(list(controlForCache, fixedDigest, iter, chunkLengths[iter],
                             reproducible::.robustDigest(.rngState())),
                        if (rescoreEvery > 0L) list(reproducible::.robustDigest(known))),
        cacheId = cacheIds[[iter]],
        .functionName = paste0("DEoptimForCache_", runName, "_", iter),
        ## Every generation is cached even when nested caching is turned off (as
        ## spades.useCache = "eventsOnly" does), so a stopped fit resumes where it was.
        useCache = getOption("clusters.cacheDEoptimIterations", TRUE),
        verbose = .verbose
      )
      ## computed or replayed, the next chunk starts from the state this one ended in (a chunk cached
      ## before `rngEnd` was saved has none, and leaves the state as it is)
      .rngRestore(DE[[iter]]$rngEnd)
      ## a worker died in this generation: go on with the cluster that replaced it
      if (!is.null(.deoptimRecord$cluster)) {
        control$cluster <- .deoptimRecord$cluster
        .deoptimRecord$cluster <- NULL
      }
      ## Was this generation computed in this session, or replayed from the cache? isUpdated() alone
      ## cannot tell when the per-generation cache is off: it is FALSE for a skipped Cache() too.
      computedNow <- !isTRUE(getOption("clusters.cacheDEoptimIterations", TRUE)) ||
        reproducible::isUpdated(DE[[iter]])
      if (!computedNow)
        message(paste(round(unname(DE[[iter]]$optim$bestmem), 4), collapse = " "))
      firstGeneration <- chunkEnds[iter] - chunkLengths[iter] + 1L
      message(cli::col_green(if (chunkLengths[iter] == 1L) paste0("Iteration ", chunkEnds[iter], " done!")
                             else paste0("Iterations ", firstGeneration, "-", chunkEnds[iter], " done!")))
      if (computedNow && !is.null(DE[[iter]]$member$evaluations)) {
        ranEvaluations[[length(ranEvaluations) + 1L]] <- DE[[iter]]$member$evaluations
        .recordHostSpeed(list(DE[[iter]]$member$evaluations), id = .chunkId(runName, iter),
                         booked = .bookedByNodename(control$cluster), pending = pendingRecords)
        .recordFitMemory(list(DE[[iter]]$member$evaluations), runName = runName, id = .chunkId(runName, iter),
                         pending = pendingRecords)
        message(.evaluationTimes(DE[[iter]]$member$evaluations, chunkLengths[iter],
                                 proc.time()[["elapsed"]] - chunkStarted))
      }
    } else {
      # This is for testing --> it is fast
      # fn <- function(par, x) {
      #   -sum(dnorm(log = TRUE, x, mean = par[1], sd = par[2]))
      # }
      #
      # st1 <- system.time(DE[[iter]] <- Cache(DEoptimForCache,
      #                                        fn,
      #                                        lower = lower,
      #                                        upper = upper,
      #                                        mutuallyExclusive = mutuallyExclusive,
      #                                        controlForCache = controlForCache,
      #                                        control = control,
      #                                        omitArgs = c("verbose", "control"),
      #                                        x = x1
      # ))
    }

    rebalance <- attr(control$cluster, "rebalance", exact = TRUE)
    rebalanceDue <- computedNow && rebalanceEvery > 0L &&
      chunkEnds[iter] %/% rebalanceEvery > (chunkEnds[iter] - chunkLengths[iter]) %/% rebalanceEvery
    if (rebalanceDue) .flushRecords(pendingRecords)   # placement reads the ledgers
    if (rebalanceDue && is.function(rebalance) && iter < length(itersToDo))
      control$cluster <- rebalance(control$cluster)

    control$initialpop <- DE[[iter]]$member$pop
    ## the next generation starts from this population, whose values are already known
    popval <- DE[[iter]]$member$popval
    if (rescoreEvery > 0L && length(popval) == NROW(control$initialpop)) {
      popKeys <- apply(control$initialpop, 1, .parKey)
      rescoreStats <- .rescoreUpdate(rescoreStats, popKeys, popval)
      if (chunkEnds[iter] %% rescoreEvery == 0L) {
        ## members that already failed (`failValue`, see .prunePopulationBound) are not re-scored
        toScore <- which(!duplicated(popKeys) & is.finite(popval) & popval < failValue)
        args <- utils::modifyList(objFunArgs, c(if (sendPruneAbove) list(pruneAbove = Inf), rescoreArgs))
        ## nothing to re-score: say so and move on (a 0-row re-score must not reach the objective)
        if (!length(toScore)) {
          message(cli::col_green("Nothing to re-score at generation ", chunkEnds[iter],
                                 ": every member holds the fail value"))
        } else {
          vals <- reproducible::Cache(
            .rescorePopulation, fn = fn, pop = control$initialpop[toScore, , drop = FALSE], args = args,
            parNames = names(lower), cl = control$cluster,
            omitArgs = c("fn", "cl"),
            ## the same population can be re-scored at two points; its evaluations so far tell them apart
            .cacheExtra = list(fixedDigest, chunkEnds[iter], .rescoreMeans(rescoreStats, popKeys[toScore]),
                               rescoreStats$n[match(popKeys[toScore], rescoreStats$keys)],
                               reproducible::.robustDigest(.rngState())),
            .functionName = paste0("DEoptimRescore_", runName, "_", iter),
            useCache = getOption("clusters.cacheDEoptimIterations", TRUE),
            verbose = .verbose)
          .rngRestore(attr(vals, "rngEnd"))
          before <- .rescoreMeans(rescoreStats, popKeys)
          rescoreStats <- .rescoreAdd(rescoreStats, popKeys[toScore], as.numeric(vals))
          popval <- .rescoreMeans(rescoreStats, popKeys)
          message(cli::col_green("Re-scored ", length(toScore), " members at generation ", chunkEnds[iter],
                                 "; median change in their values ",
                                 signif(stats::median(popval[toScore] - before[toScore]), 3)))
          DE[[iter]]$member$popval <- popval
          DE[[iter]]$member$popvalN <- rescoreStats$n[match(popKeys, rescoreStats$keys)]
          DE[[iter]]$member$popvalSum <- rescoreStats$sum[match(popKeys, rescoreStats$keys)]
        }
      }
    }
    .progressAppend(progressFile, DE[[iter]]$member, chunkEnds[iter], names(lower))
    ## A first chunk in which every member was refused cannot be fitted from: DE compares a trial
    ## with its parent, and with every value the fail value nothing is ever an improvement, so the
    ## fit would run to itermax at the fail value (FireSense ELF 6.6.2, 2026-10-20: 0 of ~400 uniform
    ## draws passed the objective's gates). Stop now, with a condition the caller can act on (e.g.
    ## start again from a feasible initial population). Also for a replayed first chunk: a fit cached
    ## in that state resumes into the same dead end.
    if (iter == 1L && length(popval) == NROW(control$initialpop) && .allFailed(popval, failValue))
      stop(structure(class = c("deoptimNoFeasibleMember", "error", "condition"),
                     list(message = paste0(
                       "DEoptimIterative: every member of the population holds the fail value (",
                       failValue, ") after the first ", chunkEnds[iter], " generation(s) of ", runName,
                       ": the objective refused every parameter set, so there is nothing to fit from. ",
                       "Start from an initial population the objective accepts (control$initialpop)."),
                       call = NULL, generations = chunkEnds[iter], failVal = failValue)))
    known <- if (length(popval) == NROW(control$initialpop)) {
      ok <- !is.na(popval)
      list(keys = apply(control$initialpop, 1, .parKey)[ok], vals = popval[ok])
    } else {
      list(keys = NULL, vals = NULL)    # e.g. a generation cached before values were kept
    }
    ## The next chunk's trials are compared against this population, so its worst accepted value is
    ## the bound below which a trial cannot possibly be selected. Recomputed every chunk; it rides in
    ## `dotsList`, which is in `omitArgs`, so it never enters a chunk's cacheId.
    if (sendPruneAbove) objFunArgs$pruneAbove <- .prunePopulationBound(popval, failValue)

    # if (iter > 499) browser()
    # if (Require:::isRstudio()) if (iter > 200) browser()
    nGenerations <- sum(chunkLengths[seq_along(DE)])
    ## Stop early when the POPULATION has stopped improving (see .deoptimPopulationConverged). Neither
    ## the slope of a line through `bestvalit` (a step function: it could never fire) nor "no new best
    ## for 200 generations" (a lucky record restarts it) answers that.
    popvalsAll <- lapply(DE, function(x) x$member$popval)
    converged <- .deoptimPopulationConverged(popvalsAll, chunkEnds[seq_along(DE)], window = convergence$window,
                                             minGenerations = convergence$minGenerations,
                                             seMultiplier = convergence$se, sdChange = convergence$sdChange,
                                             failValue = failValue)
    ## Plot chunks computed in this session, not ones replayed from the cache, when each chunk (`iterStep`
    ## generations) finishes. Plotting used to require reproducible::isUpdated(), which is
    ## FALSE whenever nested Cache() is skipped (spades.useCache = "eventsOnly"), so no progress plots
    ## were made at all (FireSense phase 2, 2026-09-15; the 2026-09-08 fits still had them).
    ## Only chunks that reach a multiple of `plotEvery` are plotted. The final chunk (converged or
    ## itermax) is always plotted, even when replayed from the cache: DE holds every generation either
    ## way, so a finished fit always has its final figures.
    finalChunk <- converged || iter == length(itersToDo)
    reachesPlotEvery <- chunkEnds[iter] %/% plotEvery > (chunkEnds[iter] - chunkLengths[iter]) %/% plotEvery
    if (!isFALSE(figurePath) && (finalChunk || (computedNow && reachesPlotEvery))) { # i.e., should be a path
      message(cli::col_green("Plotting DEoptim progress at iteration ", chunkEnds[iter], " (every ", plotEvery,
                             " iterations and the last) to ", figurePath))
      ## the parameter names are the names of `lower`; an unnamed `lower` gets V1, V2, ...
      terms <- names(lower)
      nVars <- NCOL(DE[[iter]]$member$pop)
      if (length(terms) != nVars )
        terms <- c(terms, paste0("V", seq(nVars - length(terms))))
      dfForGGplot <- visualizeDEoptimLines(DE, terms = terms)
      dfForGGplotAllPoints <- visualizeDEoptimLines(DE, terms = terms, allPoints = TRUE)
      texts <- c("objFun/", "lines_mean_AllPoints/", "lines_mean/", "lines_dif/", "lines_variance/", "hists/")
      withCallingHandlers({
        SpaDES.core::Plots(ggPlotFnPopulation(.populationByGeneration(popvalsAll, chunkEnds[seq_along(DE)], failValue),
                                              .populationConvergenceStats(popvalsAll, chunkEnds[seq_along(DE)], convergence$window),
                                              convergence),
              types = .plots,
              filename = ggDEoptimFilename(figurePath, dots$rep, subfolder = "", text = texts[1]))
        SpaDES.core::Plots(dfForGGplotAllPoints, ggPlotFnMeansAllPoints, types = .plots,
              filename = ggDEoptimFilename(figurePath, dots$rep, subfolder = "", text = texts[2]));
        SpaDES.core::Plots(dfForGGplot, ggPlotFnMeans, types = .plots,
              filename = ggDEoptimFilename(figurePath, dots$rep, subfolder = "", text = texts[3]))
        SpaDES.core::Plots(dfForGGplot, ggPlotFnDif, types = .plots, ,
              filename = ggDEoptimFilename(figurePath, dots$rep, subfolder = "", text = texts[4]))
        SpaDES.core::Plots(dfForGGplot, ggPlotFnVars, types = .plots, ,
              filename = ggDEoptimFilename(figurePath, dots$rep, subfolder = "", text = texts[5]))
        SpaDES.core::Plots(visualizeDE(DE = DE[[iter]], cachePath = cachePath,
              titles = terms, lower = lower, upper = upper), types = .plots,
              filename = ggDEoptimFilename(figurePath, rep = dots$rep, subfolder = "", iter = chunkEnds[iter], text = texts[6], time = TRUE))
      }, message = function(m) {
        if (any(grepl("geom_smooth|Saving", m$message)))
          invokeRestart("muffleMessage")
        reproducible::messageColoured(colour = "green", gsub("Saved figure to: ", "Saved: ", m$message))
        invokeRestart("muffleMessage")
      })
      # reproducible::messageColoured(colour = "green",
      #                               paste0(length(texts), " figures saved to: ",
      #                               dirname(ggDEoptimFilename(figurePath, rep, subfolder = "", text = texts))),
      #                               verbose = .verbose)

    }


    # Break out when the best value has not improved for long enough; say so, or an early stop is
    # indistinguishable from a crash in the log
    if (converged) {
      message(cli::col_green(
        "Converged: over the last ", convergence$window,
        " generations the population median improved by less than ",
        convergence$se, " standard error(s) and its spread changed by less than ",
        100 * convergence$sdChange, "% (", nGenerations,
        " run); stopping before itermax"))
      break
    }
  }
  }, error = function(e)
    .progressAppend(progressFile, NULL, max(0L, chunkEnds[seq_along(DE)]), NULL, marker = .progressErrored))
  .progressAppend(progressFile, NULL, chunkEnds[length(DE)], NULL, marker = .progressFinished)
  .showHostSpeed(ranEvaluations)
  DE
}


#' Has the DEoptim population stopped improving?
#'
#' The population `window` generations earlier is compared with the current one. The fit has converged
#' when both have stopped moving: the median improved by less than `seMultiplier` standard errors of the
#' current median (`1.2533 * sd / sqrt(n)`, which needs no random numbers), and the population's spread
#' changed by less than `sdChange` of the earlier spread. The median says whether the population is still
#' getting better; the spread, whether it is still closing in. The spread is the MAD, which is the SD for a
#' normal population but not moved by one member's lucky record.
#'
#' Why a 300-generation window and the SD (2026-10-02): FireSense 14.3 fold 2 stopped at generation 496
#' under the 200-generation, median-only rule. Run on, its median kept falling (1791 to 1777 by 794), its
#' best went from 1704 to 1688 at 637, and its median's drop over 200 generations went back up to 1.8 SE:
#' the stop had come at a flat patch. Its SD stayed at 28-32 throughout, so the SE stayed at about 6.3 and
#' the SE threshold acted as a fixed one. With a 300-generation window the rule would not have stopped
#' either 14.3 fold by generation 905.
#'
#' Why the population and not the best value: DE never evaluates a surviving member again, so on a
#' noisy objective the best value is usually a lucky draw, and each new lucky record restarted the old
#' "no new best for 200 generations" count. Re-scoring eight converged FireSense fits 10 times per member
#' (2026-09-17) showed that rule stopping four fits while their populations still improved and running
#' three for 170-560 generations after their populations had flattened. This rule, applied to the same
#' fits' recorded populations, stops exactly the three flat ones.
#'
#' Values at or above `failValue` (default `1e6`), and non-finite values, are left out. With fewer than four
#' values to judge, or no population at least `window` generations back, the answer is `FALSE`.
#'
#' @param popvals list; each generation's (or chunk's) population values, oldest first.
#' @param gens integer; the generation each element of `popvals` ends at.
#' @param window integer; generations over which the median must have stopped improving.
#' @param minGenerations integer; never converge before this many generations have run.
#' @param seMultiplier numeric; the improvement allowed, in standard errors of the median.
#' @param sdChange numeric; the change in the population's spread (MAD) allowed, as a fraction of the
#'   earlier spread.
#' @param failValue numeric; values at or above it count as refused (see [DEoptimIterative()]).
#' @return `TRUE` when the fit should stop early.
#' @keywords internal
#' @noRd
.deoptimPopulationConverged <- function(popvals, gens,
                                        window = .clustersOption("deoptimConvergenceWindow"),
                                        minGenerations = .clustersOption("deoptimMinGenerations"),
                                        seMultiplier = .clustersOption("deoptimConvergenceSE"),
                                        sdChange = .clustersOption("deoptimConvergenceSDChange"),
                                        failValue = .deoptimFailVal) {
  if (!length(popvals)) return(FALSE)
  if (gens[length(popvals)] <= minGenerations) return(FALSE)
  st <- .populationConvergenceStats(popvals, gens, window, failValue)
  if (is.null(st)) return(FALSE)
  st$medianDropSE < seMultiplier && st$spreadChange < sdChange
}

## What the early stop looks at, `window` generations back from the latest population: the median's
## improvement in standard errors of the current median, and the relative change of the spread (MAD; one
## member with a lucky record moves the SD by itself, and would hold open a population that has otherwise
## stopped). NULL with fewer than four usable values in either population, or none `window` back.
.populationConvergenceStats <- function(popvals, gens,
                                        window = .clustersOption("deoptimConvergenceWindow"),
                                        failValue = .deoptimFailVal) {
  if (!length(popvals)) return(NULL)
  now <- length(popvals)
  ref <- which(gens <= gens[now] - window)
  if (!length(ref)) return(NULL)
  cur <- .usablePopvals(popvals[[now]], failValue)
  old <- .usablePopvals(popvals[[max(ref)]], failValue)
  if (length(cur) < 4L || length(old) < 4L) return(NULL)
  se <- 1.2533 * stats::sd(cur) / sqrt(length(cur))
  spreadOld <- stats::mad(old)
  list(window = window, gen = gens[now],
       medianDropSE = .changeRatio(stats::median(old) - stats::median(cur), se),
       spreadChange = .changeRatio(abs(stats::mad(cur) - spreadOld), spreadOld))
}

## `change / scale`, where a zero scale (a population whose members all hold the same value) gives 0 for no
## change and Inf for any; it gave Inf for both, so a population that had settled on one value never stopped
.changeRatio <- function(change, scale) {
  if (scale > 0) change / scale else if (change > 0) Inf else 0
}

## Population values that are values: finite and below the fail value
.usablePopvals <- function(v, failValue = .deoptimFailVal) {
  v <- suppressWarnings(as.numeric(v))
  v[is.finite(v) & v < failValue]
}

controlSet <- function(control, ...) {
  ## DEoptim.control() and modifyList2() build a new list and drop clusterSetup()'s digest of the
  ## shipped data; without it every fit through here had the same cache key (mpbRedTopSpread, 2026-12-04)
  objsDigest <- shippedObjectsDigest(control)
  if (length(names(control)) < 20)
    control <- do.call(DEoptim::DEoptim.control, control)
  missingElements <- ...names() %in% names(control)
  if (any(missingElements)) {
    control <- Require::modifyList2(control, list(...))

    # control$itermax <- pmin(iterStep, itermax - iterStep * (iter - 1))
    # control$storepopfrom <- control$itermax + 1
    # control$reltol <- 0.1
    # control$c <- .c
    #
  }
  attr(control, "objsDigest") <- objsDigest
  control

}

controlForCache <- function(controlArgs) {
  controlArgs[intersect(names(controlArgs), c(
    "VTR", "strategy", "NP", "CR", "F", "bs", # "trace",
    "initialpop", "p", "c", "reltol",
    "packages", "parVar", "foreachArgs"
  ))]
}


# @importFrom DEoptim DEoptim
# DEoptimForCache <- function(...) {
#   dots <- list(...)
#   dots["controlForCache"] <- NULL
#   do.call(DEoptim, dots)
# }


ggDEoptimFilename <- function(visualizeDEoptim, rep, iter = NULL, subfolder = "",
                              text = "DE_hists_", time = FALSE) {
  if (is.numeric(rep))
    rep <- reproducible::paddedFloatToChar(rep, padL = 3)
  file.path(visualizeDEoptim,
            subfolder,
            paste0(text, rep,
                   ifelse(is.null(iter), "", paste0("_iter", iter)), "_", Sys.getpid(),
                   ifelse(isTRUE(time), paste0("_", as.character(round(Sys.time(), 0))), ""), ".png")) |>
    normalizePath(winslash = "/", mustWork = FALSE)
}


#' Make histograms of `DEoptim` object `pars`
#'
#' @param DE An object from a `DEoptim` call
#' @param cachePath A `cacheRepo` to pass to `showCache` and
#'        `loadFromCache` if `DE` is missing.
#'
#' @param titles Character vector of parameter names, one per histogram.
#' @param lower Named numeric of lower bounds, used to fix each panel's x range.
#' @param upper Named numeric of upper bounds, used to fix each panel's x range.
#' @export
#' @importFrom data.table := as.data.table melt set setnames
#' @importFrom graphics hist par
#' @importFrom reproducible loadFromCache showCache
#' @importFrom utils tail
#' @import ggplot2
visualizeDE <- function(DE, cachePath, titles, lower, upper) {
  if (missing(DE)) {
    if (missing(cachePath)) {
      stop("Must provide either DE or cachePath")
    }
    message("DE not supplied; visualizing the most recent added to Cache")
    sc <- showCache(userTags = "DEoptim")
    cacheID <- tail(sc$cacheId, 1)
    DE <- reproducible::loadFromCache(cachePath, cacheId = cacheID)
  }
  if (is(DE, "list")) {
    DE <- tail(DE, 1)[[1]]
  }

  cc <- as.data.table(DE$member$pop)
  setnames(cc, titles)
  suppressWarnings(bb <- melt(cc))
  ff <- lapply(titles, function(p) {
    ggplot(bb[variable == p], aes(value)) +
      geom_histogram(bins = 15) + coord_cartesian(xlim = c(lower[p],upper[p])) +
      ggtitle(p) + xlab(NULL) +
      theme_minimal()
  })
  ## Suggests, not Imports: one ggarrange call does not justify pulling ggpubr's
  ## dependency tree into every install, CI runs included.
  if (!requireNamespace("ggpubr", quietly = TRUE)) {
    message("Install ggpubr to arrange these ", length(ff), " plots on one page; ",
            "returning the list instead.")
    return(invisible(ff))
  }
  invisible(ggpubr::ggarrange(plotlist = ff))
}




#' `termsInDEoptim`
#'
#' Deprecated: it counted every parameter not in the formula as a "logit" term, so the per-year
#' random effect `yearSpreadSD` was reported as a third logistic parameter. `DEoptimIterative()` now
#' labels parameters with `names(lower)`.
#'
#' @param fireSense_spreadFormula The formula to be submitted to [DEoptim::DEoptim()],
#'                                from e.g., `sim$fireSense_spreadFormula`.
#'
#' @param thresh The threshold for accepting fits; e.g., from `mod$thresh`.
#'
#' @param numParams The number of parameters (TODO: improve description)
#'
#' @export
#' @rdname runDEoptim
termsInDEoptim <- function(fireSense_spreadFormula, thresh, numParams) {
  .Deprecated(msg = paste0("clusters::termsInDEoptim() is deprecated; name the parameters with ",
                           "names(lower) instead"))
  termsInForm <- attr(terms(as.formula(fireSense_spreadFormula, env = .GlobalEnv)), "term.labels")
  logitNumParams <- numParams - length(termsInForm)
  message("Using a ", logitNumParams, " parameter logistic equation")
  message("  There will be ", logitNumParams, " logit terms & ", numParams, " terms in all:")
  message("  ", paste(c(paste0("logit", seq(logitNumParams)), termsInForm), collapse = ", "))
  message("  objectiveFunction threshold SNLL to run all years after first 2 years: ", thresh)
  c(paste0("logit", seq(logitNumParams)), termsInForm)
}


## Best, 10th percentile and median of each generation's population (failed trials left out)
.populationByGeneration <- function(popvals, gens, failValue = .deoptimFailVal) {
  rows <- lapply(seq_along(popvals), function(i) {
    v <- .usablePopvals(popvals[[i]], failValue)
    if (!length(v)) return(NULL)
    data.frame(gen = gens[i], best = min(v), q10 = unname(stats::quantile(v, 0.1)), median = stats::median(v))
  })
  do.call(rbind, rows)
}

## The objective-function figure: the population's best, 10th percentile and median by generation, scaled
## to the generations after the first tenth (the first ones are far above the rest), with what the early
## stop sees in the subtitle (2026-10-02, replacing bestvalit with a smoother and 200-generation slopes)
ggPlotFnPopulation <- function(pop, stats = NULL, convergence = deoptimConvergence()) {
  long <- rbind(data.frame(gen = pop$gen, value = pop$best, line = "best"),
                data.frame(gen = pop$gen, value = pop$q10, line = "10th percentile"),
                data.frame(gen = pop$gen, value = pop$median, line = "median"))
  long$line <- factor(long$line, levels = c("best", "10th percentile", "median"))
  later <- pop[pop$gen > min(pop$gen) + 0.1 * diff(range(pop$gen)), , drop = FALSE]
  if (!NROW(later)) later <- pop
  ylim <- range(c(later$best, later$median))
  ylim <- ylim + c(-1, 1) * 0.04 * diff(ylim)
  subtitle <- if (is.null(stats)) {
    "Early stop: not enough generations yet to judge"
  } else {
    sprintf(paste0("Over the last %d generations: median improved %.2f SE (stops below %s),\n",
                   "spread changed %.0f%% (stops below %.0f%%)"),
            as.integer(stats$window), stats$medianDropSE, convergence$se,
            100 * stats$spreadChange, 100 * convergence$sdChange)
  }
  ggplot(long, aes(.data$gen, .data$value, colour = .data$line, linetype = .data$line)) +
    geom_line(linewidth = 0.7) +
    scale_colour_manual(values = c(best = "#c2410c", `10th percentile` = "#1d6fa5", median = "black")) +
    scale_linetype_manual(values = c(best = "solid", `10th percentile` = "dashed", median = "solid")) +
    coord_cartesian(ylim = ylim) +
    labs(x = "generation", y = "objective value", colour = NULL, linetype = NULL, subtitle = subtitle) +
    theme_bw() + theme(legend.position = "bottom")
}

visualizeDEoptimLines <- function(d, terms, allPoints = FALSE) {
  ## the generation at the end of each chunk (1, 2, 3, ... when each chunk is one generation)
  se <- cumsum(vapply(d, function(dr) length(dr$member$bestvalit), integer(1)))
  # this commented code will use "all the population
  if (isTRUE(allPoints)) {
    b <- lapply(d, function(dr) as.data.frame(dr$member$pop))
    b <- rbindlist(b, idcol = "iter")
    b[, iter := se[iter]]
    setnames(b, old = grep("^V", colnames(b), value = TRUE),  terms)

  } else {
    b <- do.call(rbind, lapply(d, function(dr) colMeans(dr$member$pop))) |> as.data.table()
    setnames(b, terms)
    blower <- do.call(rbind, lapply(d, function(dr)
      sapply(seq(NCOL(dr$member$pop)), function(x) quantile(dr$member$pop[, x], 0.025)))) |>
      as.data.table()
    bupper <- do.call(rbind, lapply(d, function(dr)
      sapply(seq(NCOL(dr$member$pop)), function(x) quantile(dr$member$pop[, x], 0.975)))) |>
      as.data.table()
    bvar <- do.call(rbind, lapply(d, function(dr)
      sapply(seq(NCOL(dr$member$pop)), function(x) var(dr$member$pop[, x])))) |>
      as.data.table()
    setnames(blower, names(b))
    setnames(bupper, names(b))
    setnames(bvar, names(b))
    b[, iter := se]
    blower[, iter := se]
    bupper[, iter := se]
    bvar[, iter := se]
    blower <- melt(blower, id.vars = "iter")
    setnames(blower, old = "value", new = "lower95")
    bupper <- melt(bupper, id.vars = "iter")
    setnames(bupper, old = "value", new = "upper95")
    bvar <- melt(bvar, id.vars = "iter")
    setnames(bvar, old = "value", new = "var")


  }

  b <- melt(b, id.vars = "iter")
  if (isTRUE(allPoints)) {
    bmerged <- b
  } else {
    ons <- c("iter", "variable")
    bmerged <- b[blower, on = ons][bupper, on = ons][bvar, on = ons]
    bmerged[, dif := upper95 - lower95]
  }
  bmerged[]
}


ggPlotFnMeans <- function(bmerged) {
  ggplot(bmerged, aes(iter, value)) +
    geom_point() +
    geom_smooth(se = TRUE) +
    # geom_ribbon(aes(ymin = lower95, ymax = upper95)) +
    facet_wrap(facets = "variable", scales = "free")
}

ggPlotFnDif <- function(bmerged) {
  ggplot(bmerged, aes(iter, dif)) +
    geom_point() +
    geom_smooth(se = TRUE) +
    # geom_ribbon(aes(ymin = lower95, ymax = upper95)) +
    facet_wrap(facets = "variable", scales = "free")
}

ggPlotFnVars <- function(bmerged) {
  ggplot(bmerged, aes(iter, var)) +
    geom_point() +
    geom_smooth(se = TRUE) +
    # geom_ribbon(aes(ymin = lower95, ymax = upper95)) +
    facet_wrap(facets = "variable", scales = "free")
}


ggPlotFnMeansAllPoints <- function(b) {
  ggplot(b, aes(iter, value)) +
    # geom_point() +
    geom_jitter(size = 0.05, width = 0.2, col = "grey") +
    geom_smooth(se = TRUE) +
    # geom_ribbon(aes(ymin = lower95, ymax = upper95)) +
    facet_wrap(facets = "variable", scales = "free")
}



# ggDEoptimFilename <- function(visualizeDEoptim, rep, iter = NULL, text = "DE_hists_", time = FALSE) {
#   if (is.numeric(rep))
#     rep <- paddedFloatToChar(rep, padL = 3)
#   file.path(visualizeDEoptim,
#             "fireSense_SpreadFit",
#             paste0(text, "rep", rep,
#                    ifelse(is.null(iter), "", paste0("_iter", iter)), "_", Sys.getpid(),
#                    ifelse(isTRUE(time), paste0("_", as.character(round(Sys.time(), 0))), ""), ".png"))
# }



#' Digest of the objects a cluster was given
#'
#' [clusterSetup()] ships `objsNeeded` to the workers and digests them once, attaching the digest to
#' the `control` list it returns. Anything whose result depends on those objects, such as a cache
#' key, should include this digest rather than digesting the objects again.
#'
#' @param control The list returned by [clusterSetup()].
#' @return The digest, or `NULL` if `control` carries none (no `objsNeeded`).
#' @export
shippedObjectsDigest <- function(control) {
  attr(control, "objsDigest", exact = TRUE)
}


#' @describeIn DEoptimIterative Deprecated: the former name of `DEoptimIterative()`, kept for one
#'   release so callers built against it keep working.
#' @export
DEoptimIterative2 <- function(...) {
  .Deprecated("DEoptimIterative", package = "clusters")
  DEoptimIterative(...)
}

#' Which workers are slow? Summarise the evaluation records of a fit by host
#'
#' [DEoptimIterative()] keeps, for every objective-function evaluation, the host and process that ran
#' it (`member$evaluations` of each cached generation). A generation lasts as long as its slowest
#' evaluation, so a host that is consistently slower than the rest costs every generation.
#'
#' @param evaluations The `DE` list returned by [DEoptimIterative()] (one element per chunk of
#'   generations), a list of `member$evaluations` data frames, or one such data frame. Records made
#'   before `host` was recorded are skipped.
#' @param by `"host"` (default) or `"worker"` (host and process, which tells apart two workers on one host).
#'
#' @section Host speeds saved by DEoptimIterative():
#' After every chunk of generations [DEoptimIterative()] computes (not chunks replayed from the
#' cache), its evaluations are summarised with `workerSpeed(by = "host")` and the rows are appended
#' to `hostSpeed.rds` in the folder of the core-reservation ledger (`dirname(reservationsPath())`,
#' option `clusters.reservationsPath`), with the time, the workers the fit had on the host (`workers`), the
#' workers every cluster had booked there (`booked`, for a cluster built by [plan_psock_min()]), and the id
#' `<runName>_<chunk>` (a fit without a `runName` is named by its process id), so a fit that is killed
#' still leaves its records. The table for the whole fit is shown with `message()` at its end.
#' Rows older than the option `clusters.hostSpeedDays` (default 30 days) are dropped at each write.
#' When [plan_psock_min()] builds a cluster, or a running cluster asks where its workers belong, each
#' host's recorded ratios correct the hardware speed model (see [.hostSpeedFactor()]): a host that
#' measured slower than the model predicts gets workers later, and fewer, but is not left out.
#'
#' @return A data frame with one row per host (or worker), slowest first: `host` (and `pid` if
#'   `by = "worker"`), `n` evaluations, `median` and `p90` seconds, and `ratio`, the host's median
#'   over the median of all evaluations.
#' @export
workerSpeed <- function(evaluations, by = c("host", "worker")) {
  by <- match.arg(by)
  if (is.data.frame(evaluations)) evaluations <- list(evaluations)
  evs <- lapply(evaluations, function(x) if (is.data.frame(x)) x else x$member$evaluations)
  evs <- Filter(function(x) is.data.frame(x) && all(c("seconds", "host") %in% names(x)), evs)
  if (!length(evs)) stop("No evaluation record has a `host` column (records made before it was added do not).")
  ev <- do.call(rbind, lapply(evs, function(x) x[, intersect(c("seconds", "host", "pid"), names(x)), drop = FALSE]))
  keys <- if (by == "worker" && "pid" %in% names(ev)) c("host", "pid") else "host"
  grp <- interaction(ev[keys], drop = TRUE, lex.order = TRUE)
  overall <- stats::median(ev$seconds)
  out <- do.call(rbind, lapply(split(seq_len(nrow(ev)), grp), function(i) {
    s <- ev$seconds[i]
    cbind(ev[i[1], keys, drop = FALSE], n = length(s), median = stats::median(s),
          p90 = unname(stats::quantile(s, 0.9)), ratio = stats::median(s) / overall)
  }))
  out <- out[order(-out$ratio), , drop = FALSE]
  rownames(out) <- NULL
  out
}

## DEoptim needs `control$initialpop` to have exactly `control$NP` rows. A caller cannot know NP before
## the cluster is built (NP is the number of workers it gets), so more rows than NP are allowed and the
## first NP are used; fewer is an error. With no NP (no cluster), NP is the number of rows.
.fitInitialpopToNP <- function(control) {
  pop <- control$initialpop
  if (is.null(pop)) return(control)
  if (!is.matrix(pop)) stop("initialpop must be a matrix, one row per population member", call. = FALSE)
  NP <- control$NP
  if (is.null(NP) || is.na(NP)) {
    control$NP <- NROW(pop)
    return(control)
  }
  if (NROW(pop) < NP)
    stop("initialpop has ", NROW(pop), " rows but the population (the number of workers) is ", NP,
         "; give at least NP rows", call. = FALSE)
  if (NROW(pop) > NP) {
    message("initialpop has ", NROW(pop), " rows; using the first ", NP, " (the number of workers)")
    control$initialpop <- pop[seq_len(NP), , drop = FALSE]
  }
  control
}
