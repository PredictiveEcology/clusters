## An objective's arguments can be code, e.g. mpbRedTopSpread's `quotedSpread`, a quote({...}) that
## the objective evaluates in its own frame. The chunk and the re-scoring must pass it as is, not run it.
##
## MPB, 2026-12-04: .DEoptimChunk's do.call(DEoptim, c(..., dotsList)) put the quoted spread into the
## call as code, so DEoptim ran it in the main process: "object 'massAttackRasStart' not found".

skip_if_not_installed("DEoptim")

objFn <- function(par, quotedSpread) {
  stopifnot(is.language(quotedSpread))
  sum((par - 0.3)^2)
}
code <- quote({ stop("the quoted argument was evaluated") })

test_that(".DEoptimChunk() passes a language argument to the objective unevaluated", {
  out <- clusters:::.DEoptimChunk(
    objFn, lower = c(a = 0, b = 0), upper = c(a = 1, b = 1),
    control = DEoptim::DEoptim.control(NP = 20L, itermax = 2L, trace = FALSE),
    known = list(keys = character(0), vals = numeric(0)),
    dotsList = list(quotedSpread = code))
  expect_true(is.finite(out$optim$bestval))
})

test_that(".rescoreFn() passes a language argument to the objective unevaluated", {
  f <- clusters:::.rescoreFn(objFn, args = list(quotedSpread = code), parNames = c("a", "b"))
  expect_equal(f(c(0.3, 0.3)), 0)
})
