## OpenBLAS and OpenMP threads in cluster workers
##
## R linked to a multithreaded OpenBLAS starts one thread per logical CPU (up to 64) when
## R starts, and every matrix product then wakes the whole pool. In a cluster that already
## runs one worker per CPU this only adds contention: on the FireSense fleet (2026-09-15)
## each DEoptim worker held 49 threads and used ~6 CPUs while the allocator counted one,
## and a 50,000 x 12 product ran 2-3x slower with the pool than with one thread.
##
## The variable must be in the environment when R starts: parallelly's `rscript_envs`
## sets variables with Sys.setenv() after R has started, by which time OpenBLAS has
## already created its threads (64 threads with rscript_envs, 1 with an `env` prefix).
##
## OpenMP code, above all data.table, needs its own cap: data.table uses up to half the logical CPUs, one
## thread per 1024 rows. mpbRedTopSpread's fits (2026-12-31, 9,810 cells) ran 10 threads per worker and used
## 3-7x the CPU of one thread for the same elapsed time. data.table reads OMP_NUM_THREADS when it loads.

#' Prefix a worker command with an OpenBLAS and OpenMP thread cap
#'
#' @param rscript The command that starts a worker, as passed to
#'   [parallelly::makeClusterPSOCK()] (`"Rscript"`, or a vector that already starts
#'   with `"env"`).
#' @param blasThreads Number of OpenBLAS threads, and of OpenMP threads (e.g. data.table's), per
#'   worker. `NA` or `NULL` leaves the command alone. Defaults to `getOption("clusters.workerBlasThreads", 1L)`.
#' @return `rscript`, prefixed with `env OPENBLAS_NUM_THREADS=<blasThreads> OMP_NUM_THREADS=<blasThreads>`.
#' @keywords internal
.workerRscript <- function(rscript, blasThreads = getOption("clusters.workerBlasThreads", 1L)) {
  if (is.null(blasThreads) || length(blasThreads) != 1L || is.na(blasThreads))
    return(rscript)
  c("env", paste0(c("OPENBLAS_NUM_THREADS=", "OMP_NUM_THREADS="), as.integer(blasThreads)), rscript)
}

## Workers that all run on this machine start this R's Rscript. A bare `Rscript` is whatever comes first on
## PATH: under R CMD check --as-cran that is a stub that prints "'Rscript' should not be used without a path"
## and exits, so no worker started and the build waited for them (clusters #12 CI, 2026-09-15); elsewhere it
## can be a different R from the master's. A cluster with remote hosts keeps `Rscript`, found on each host's
## PATH, because R is not installed in the same place everywhere (kodama runs the system R).
.localRscript <- function(rscript, hosts) {
  thisMachine <- .thisMachine()
  if (identical(rscript, "Rscript") && length(hosts) && all(hosts %in% thisMachine))
    file.path(R.home("bin"), "Rscript")
  else
    rscript
}
