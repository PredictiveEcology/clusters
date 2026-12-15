## The objective and its arguments go to each worker once, not with every generation.
##
## mpbRedTopSpread, 2026-12-15: DEoptim sends fn and its arguments to every worker in every generation
## (parApply). The objective was ~1 MB; through the ssh tunnels each send took ~0.26 s, so starting a
## generation's 60 evaluations took 16 s of its 26 s, the evaluations at most 3 s.

skip_if_not_installed("DEoptim")
skip_on_cran()

test_that("the objective is sent to the workers that lack it, once per objective", {
  cl <- localTestCluster(2L)
  fn <- function(par, k) sum(par) + k
  environment(fn) <- globalenv()
  expect_identical(clusters:::.shipObjective(cl, fn, list(k = 1), "id1"), 1:2)
  expect_identical(clusters:::.shipObjective(cl, fn, list(k = 1), "id1"), integer(0))      # held: nothing sent
  expect_identical(unlist(parallel::clusterCall(cl, clusters:::.shippedObjective, c(1, 2))), c(4, 4))
  ## another objective replaces it
  expect_identical(clusters:::.shipObjective(cl, fn, list(k = 10), "id2"), 1:2)
  expect_identical(unlist(parallel::clusterCall(cl, clusters:::.shippedObjective, c(1, 2))), c(13, 13))
  ## a new worker (as after a rebuild) holds nothing and gets it
  cl2 <- localTestCluster(1L)
  both <- structure(c(cl, cl2), class = class(cl))
  expect_identical(clusters:::.shipObjective(both, fn, list(k = 10), "id2"), 3L)
})

test_that("a fit on a cluster gives the same generations with the objective shipped once", {
  cl <- localTestCluster(2L)
  big <- runif(1e5)                                 # the objective carries ~0.8 MB, as a real one does
  fn <- local({ ref <- big; function(par, shift) sum((par - shift)^2) + 0 * ref[1] })
  lower <- c(a = 0, b = 0); upper <- c(a = 1, b = 1)
  fit <- function(shipId) {
    calls <- 0L
    realDEoptim <- DEoptim::DEoptim
    testthat::local_mocked_bindings(.package = "DEoptim", DEoptim = function(fn, lower, upper, control, ...) {
      ## what DEoptim sends to every worker in every generation: fn and the arguments
      calls <<- calls + 1L
      sentFn <<- fn
      sentDots <<- list(...)
      suppressWarnings(realDEoptim(fn, lower, upper, control, ...))   # NP 8 for 2 parameters: DEoptim's advice
    })
    sentFn <- sentDots <- NULL
    set.seed(5)
    known <- list(keys = NULL, vals = NULL)
    out <- clusters:::.DEoptimChunk(fn, lower, upper,
                                     control = list(NP = 8L, itermax = 3L, trace = FALSE, cluster = cl,
                                                    storepopfrom = 4L),
                                     known = known, dotsList = list(shift = 0.3), shipId = shipId)
    list(out = out, fn = sentFn, dots = sentDots)
  }
  every <- fit(NULL)
  once <- fit("abc")
  expect_identical(once$out$optim$bestmem, every$out$optim$bestmem)
  expect_identical(once$out$member$pop, every$out$member$pop)
  expect_identical(once$out$member$popval, every$out$member$popval)
  ## without shipping, DEoptim sends the objective (with its data) and its arguments every generation;
  ## with it, a caller of the workers' copy and nothing else
  expect_identical(environment(every$fn)$fn, fn)
  expect_identical(every$dots, list(shift = 0.3))
  expect_identical(environment(once$fn)$fn, clusters:::.shippedObjective)
  expect_length(once$dots, 0L)
})
