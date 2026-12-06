## An objective whose real values exceed 1e6 (a negative log-likelihood summed over many cells:
## mpbRedTopSpread at 250 m, 2026-12-05, best of generation 1 was 3.08e6) was read as refusing every
## parameter set, and the fit stopped. `failValue` says which values mean "refused".

bigObjective <- function(par) 2e6 + sum((par - 0.5)^2) # every real value is above 1e6

fitBig <- function(...) {
  withr::local_options(reproducible.cachePath = withr::local_tempdir(), reproducible.useCache = FALSE,
                       clusters.cacheDEoptimIterations = TRUE, clusters.deoptimRescoreEvery = 1)
  withr::local_seed(1)
  suppressMessages(suppressWarnings(
    clusters:::DEoptimIterative(bigObjective, lower = c(a = 0, b = 0), upper = c(a = 1, b = 1),
                                control = list(NP = 8L, strategy = 2L, itermax = 3, trace = FALSE),
                                figurePath = FALSE, progressFile = FALSE, .plots = NULL,
                                cachePath = getOption("reproducible.cachePath"), runName = "big", .verbose = -1,
                                ...)))
}

test_that("an objective whose values exceed 1e6 fits with failValue = Inf", {
  DE <- fitBig(failValue = Inf)
  expect_length(DE, 3L)
  expect_gt(DE[[3]]$optim$bestval, 2e6)
  expect_lte(DE[[3]]$optim$bestval, DE[[1]]$optim$bestval)
  ## re-scored, so its members were not taken for refused ones
  expect_false(is.null(DE[[3]]$member$popvalN))
})

test_that("with the default failValue, values above 1e6 still count as refused", {
  expect_error(fitBig(), class = "deoptimNoFeasibleMember")
})

test_that("the population helpers use failValue", {
  v <- c(2e6, 3e6, Inf, NA)
  expect_identical(.usablePopvals(v), numeric(0))
  expect_identical(.usablePopvals(v, Inf), c(2e6, 3e6))
  expect_true(.allFailed(v))
  expect_false(.allFailed(v, Inf))
  expect_identical(.prunePopulationBound(v), Inf)
  expect_identical(.prunePopulationBound(v, Inf), 3e6)
  pops <- lapply(1:3, function(g) c(2e6, 3e6) + g)
  expect_null(.populationByGeneration(pops, 1:3))
  expect_equal(nrow(.populationByGeneration(pops, 1:3, Inf)), 3L)
})
