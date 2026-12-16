## DEoptim draws its trial vectors from the R random-number state a chunk starts with. That state was not
## in the chunk's cache key, so fits with the same initial population and objective but different seeds
## shared every cached chunk (MPB mpbRedTopSpread, 2026-12: fitSeed 1 and 2 had identical trajectories).
## A chunk replayed from the cache also left the random-number state where it was, so the next computed
## chunk drew other numbers than in an uninterrupted run.

skip_if_not_installed("DEoptim")

lower <- c(a = 0, b = 0, c = 0)
upper <- c(a = 1, b = 1, c = 1)
pop0 <- local({
  withr::local_seed(99)
  matrix(runif(8 * 3), nrow = 8, dimnames = list(NULL, names(lower)))
})

## `itermax` one-generation chunks from the fixed `pop0`, started from `set.seed(seed)`; counts the
## DEoptim calls, i.e. the chunks computed rather than replayed.
runSeeded <- function(seed, itermax, cachePath) {
  calls <- 0L
  realDEoptim <- DEoptim::DEoptim
  testthat::local_mocked_bindings(
    DEoptim = function(...) { calls <<- calls + 1L; realDEoptim(...) },
    .package = "DEoptim")
  withr::local_options(reproducible.cachePath = cachePath, clusters.cacheDEoptimIterations = TRUE)
  set.seed(seed)
  DE <- suppressWarnings(clusters:::DEoptimIterative(
    function(par) sum((par - 0.3)^2), lower = lower, upper = upper,
    control = list(NP = 8L, strategy = 2L, itermax = itermax, trace = FALSE, initialpop = pop0),
    iterStep = 1L, figurePath = FALSE, progressFile = FALSE, .plots = NULL,
    cachePath = cachePath, runName = "seeded", .verbose = -1))
  list(pop = DE[[length(DE)]]$member$pop, calls = calls)
}

test_that("fits with the same initial population but another seed do not share cached chunks", {
  cp <- withr::local_tempdir()
  one <- runSeeded(1, 3, cp)
  two <- runSeeded(2, 3, cp)
  expect_identical(two$calls, 3L)                 # none replayed from seed 1
  expect_false(isTRUE(all.equal(one$pop, two$pop)))
  again <- runSeeded(1, 3, cp)                    # the same seed still finds its chunks
  expect_identical(again$calls, 0L)
  expect_identical(again$pop, one$pop)
})

test_that("a resumed fit, whose first chunks are replayed, ends where an uninterrupted fit does", {
  full <- runSeeded(1, 4, withr::local_tempdir())
  cp <- withr::local_tempdir()
  runSeeded(1, 2, cp)
  resumed <- runSeeded(1, 4, cp)
  expect_identical(resumed$calls, 2L)             # chunks 1-2 replayed, 3-4 computed
  expect_identical(resumed$pop, full$pop)
})

test_that("a chunk's trial vectors, and the state it ends in, are the same on a cluster as without one", {
  ## the workers evaluate; the trial vectors are drawn in this process, from the state it starts with
  cl <- localTestCluster(2L)
  chunk <- function(cluster) {
    set.seed(5)
    out <- suppressWarnings(clusters:::.DEoptimChunk(function(par) sum((par - 0.3)^2), lower, upper,
                                     control = list(NP = 8L, itermax = 3L, trace = FALSE, initialpop = pop0,
                                                    cluster = cluster),
                                     known = list(keys = NULL, vals = NULL), dotsList = list()))
    list(pop = out$member$pop, rngEnd = out$rngEnd)
  }
  expect_identical(chunk(cl), chunk(NULL))
})
