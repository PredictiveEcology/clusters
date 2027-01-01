# clusters (development version)

* Workers now start with `OMP_NUM_THREADS=1` as well as `OPENBLAS_NUM_THREADS=1`. data.table was not capped and ran up to one thread per 1,024 rows in every worker, while the planner counts one CPU per worker: an mpbRedTopSpread fit used 3-7x the CPU for the same elapsed time. `options(clusters.workerBlasThreads = n)` sets both, `NA` neither.

* The host-speed and memory records are now summaries, a few kilobytes, not a row per chunk per host. `hostSpeed.rds` had grown to 31.6 MB (1.47M rows, +355k a day), and every cluster build read it and ran `.hostSpeedFactor()` on it (12-13 s under the allocation lock) while every fit flush rewrote it (~9 s). The fits now keep one row per host in `hostSpeedSummary.rds` (the weights and the weighted log errors, decayed by the same half life, so the factor is the one the rows gave) and one row per `runName` in `fitMemorySummary.rds` (the only row `.memPerWorkerGB()` ever used). An older `hostSpeed.rds`/`fitMemory.rds` is summarised once, when there is no summary, and deleted; a process still on an older clusters recreates it until it is updated, and the new code ignores it. Two differences: a chunk recorded twice counts twice, and `clusters.hostSpeedDays` drops a host whose last record is older, not each row. Writes go through a temporary file that is renamed.

* `DEoptimIterative()` sends the objective function and its arguments to each worker once, not with every generation. DEoptim sends `fn` and its arguments to every worker in every generation (`parApply()`); through the ssh tunnels a 1 MB objective took ~0.26 s per worker, so mpbRedTopSpread's kevan fits spent 16 of each generation's 26 s starting the 60 evaluations, which took at most 3 s. Each worker now holds the objective (`.shipObjective()`, sent again only to a new worker or for another objective) and DEoptim sends a small caller (`.shippedObjective()`). 16 workers, a 1 MB objective, 1 s evaluations: 11.5 s per generation before, 3.9 s after. Results and cache keys are unchanged.

* clusters needs R >= 4.3 (was 4.2), as reproducible and Require do; CI now checks it on R 4.3.

* `DEoptimIterative()`'s early stop now stops a fit whose population has settled on one value. When every member held the same value, the median's standard error and the spread were 0, and the rule read that as not converged (mpbRedTopSpread 2026-12-11: the whole population scored 8918.169 from about generation 500, and the fit ran on to `itermax`, 1000).

* New `DEoptimIterative(failValue = )`: the value the objective returns for a parameter set it refuses (default `1e6`, as before). Values at or above it, and non-finite values, are treated as refused. An objective whose real values can exceed 1e6 should refuse with `Inf` and pass `failValue = Inf`: a negative log-likelihood summed over 62,734 cells (mpbRedTopSpread at 250 m, 2026-12-05) scored 3.08e6 at best, and the fit stopped with `deoptimNoFeasibleMember` after its first generation.

* Fits whose `control` went through `controlSet()` now get their own cache keys. `controlSet()` rebuilt `control` with `DEoptim.control()` and dropped `clusterSetup()`'s digest of the shipped data, so every such fit had the same key and loaded the first fit cached (MPB 2026-12-04: every training window of three study areas got one fit). It also calls `DEoptim::DEoptim.control()`, so DEoptim need not be attached.

* An objective's argument that is code, such as mpbRedTopSpread's `quotedSpread` (a `quote({...})`), now reaches the objective as is. `.DEoptimChunk()` and `.rescoreFn()` passed it through `do.call()` without `quote = TRUE`, so it was run in the main process before the objective was called (MPB 2026-12-04: "object 'massAttackRasStart' not found").

* New `requestedWorkers(cores, nCoresNeeded)`: the number of workers `clusterSetup()` asks the planner for (a number of `cores` is that many `"localhost"`; a host named more than once is its count; else `nCoresNeeded`; each host cut to `options(clusters.maxWorkersPerHost)` first). A caller that needs the population size before the cluster exists (fireSense_spreadFit's emulator and start population) calls it, so the rule is no longer copied. `clusterSetup()` calls it; nothing changes in what it builds.

* Inside a Slurm job (`.slurmAllocation()` non-NULL) the host headroom is not applied: no `options(clusters.memoryHeadroom)`, no `options(clusters.keepFreeCores)` and none of `freeCores()`'s `fraction` (all the job's CPUs are free, whether or not it is the whole node). A job whose memory limit cannot be read keeps the headroom, since its memory is then the node's. The job owns its allocation, so the headroom only wasted it (GPSC 2026-11-14: a 64-CPU, 454G whole-node job with 437 GB free capped 10 GB workers at 39, and a 40-worker fit waited over an hour). `.limitToJob()` flags the probe (`in_slurm_job`, not a ledger column), which `.fitCapacity()` reads, so `reserveCapacity()` follows too. Outside Slurm nothing changes.

* A fit no longer reads and rewrites the shared `hostSpeed.rds` and `fitMemory.rds` after every generation, which took 2.9 s with all workers idle at 367k rows (8 s at a full 30-day window; 0.03 s on an empty file). `DEoptimIterative()` keeps its records in memory and writes them at each rebalance (`options(clusters.rebalanceEvery)`, default 100 generations), which reads them, and when the fit ends, under the same lock; the files, columns and record semantics are unchanged, so other versions keep sharing them. A fit that is killed loses the records since its last write.

* `plan_psock_min()` mirrors every library of `libPath` (or `.libPaths()`) to the other hosts, in order, not only the first; R's own library is skipped. A single `libPath` behaves as before. A worker's `.libPaths()` now starts with those libraries, in order; the per-user library (`R_LIBS_USER`) comes after them, not first, so what is installed there no longer shadows the run's libraries.

* Fixed: a cluster rebuilt after a worker died mid-fit kept every worker of its first host but only one of each other host (`.addNode()` added only the first node of the piece `.startReachable()` gave it). Sending the fit's objects to the rebuilt cluster then reached a NULL node ("no applicable method for 'sendData'"), the `clusterExport()` fallback left replies unread on the other workers, and DEoptim failed with "objective function result has different length than parameter matrix" (FireSense, 2026-11-02: 11 of 13 fits failed after the workers of two hosts were killed). The rebuilt cluster now has every worker it started.

* Fixed: a fit's worker memory was estimated at its largest worker for every worker, and a run with no record of its own took the largest of any other run's. ELF 6.6.1's workers have median 1.7 GB with one at 7.9 GB, so 40 workers were budgeted at 316 GB, not about 75; a fit of ELF 9.2.2 was sized at 8.5 GB a worker from ELF 12.1_2's (2026-10-28). `n` workers are now budgeted at `(n - 1) * memMedianGB + memMaxGB` of the run's own latest record, in the free-memory limit on a host's workers, the memory booked in the reservations ledger and the memory a rebalancing cluster gives back; with no record of its own a run uses `options(clusters.workerMemoryGB)`, and no cap when that is NA. `.memPerWorkerGB()` returns `c(median, max)` for a record. The ledger files' columns are unchanged.

* Inside a Slurm job given part of a node (`sbatch -c 41 --mem=200G` on a 64-CPU node shared with other jobs), a localhost cluster is sized from the job's allocation, not from the node (2026-10-28). The probe (`.probeHost()`) now takes the job's CPUs (`parallelly::availableCores()`, already the allocation) as all free, and does not carry the node's load average, which is other jobs' (the job's own workers are in the reservations ledger). Available memory is the lower of the node's and the job's cgroup `memory.max` less its use (page cache the kernel can drop excepted), else `SLURM_MEM_PER_NODE`. A reservation made in a Slurm job names the job in its id (`@job<id>@`; the ledger's columns are unchanged), and a job does not count another job's bookings on the same machine. Outside Slurm, and in a job given every CPU of the node, nothing changes.

* Fixed: machines that share a home folder (a Slurm cluster) share the default reservations ledger, and a build on one node waited for cores booked by a build on another: it read the other's `host = "localhost"` booking as its own node's, and every minute for 35 minutes (2026-10-28). Each reservation id now starts with its owner machine's nodename (`<nodename>:<random>`); the ledger's columns are unchanged, so older versions sharing the file still append to it. A row's `"localhost"`/`"127.0.0.1"` is its owner's machine, counted against an ssh name only through the node table's `nodename`; and only rows owned by the reading machine (or by none) are checked for a live pid, since a pid means nothing on another machine (`/proc/<id>` also exists for thread ids, so a foreign pid could look alive).

* Fixed: the dead-worker ping in `.nodeAnswers()` (`clusterSetup()` -> `plan_psock_min()` -> `.replaceDeadNodes()`) was a closure over the cluster, so serialising it sent every node's stored call stack. A cluster made under `do.call()` with the data as arguments (fireSense_spreadFit #98) put tens of GB into each ping: workers grew to 28-53 GB and the master stayed blocked in the ping. The ping is now `.bare()`, as `mirrorTerraOptions()` already does.

* The `DEoptimDashboard()` page has a box for the first generation plotted; `initialIteration` is now only its starting value. Changing it redraws the plots without restarting the app.

* `options(clusters.maxWorkersPerHost)` is now a cap on the host, every cluster together, not on each cluster
  alone: with `c(mega = 20)` three concurrent fits each took up to 20 workers on `mega`, 43 in all (2026-10-20).
  `.fitCapacity()` takes the workers other clusters have booked on a host (the reservations ledger) off its
  cap, at a build and at a rebalance, under the lock every allocation runs under; a cluster that needs more
  than the remainder waits, as it waits for cores.

* New `options(clusters.maxWorkersPerHost)`, a hard cap on how many workers one cluster gets on any host: named
  elements cap those hosts (`c(mega = 20)`), an unnamed single value caps every host, and the two combine
  (`c(20, mega = 10)`). It holds at a build, in a rebalance, and for a `cores` vector that repeats a host
  (trimmed, with a message); a cap named for the master's own ssh alias applies to it as `"localhost"`. Unset
  is no cap, as before.

* `clusterSetup()` builds the cluster when `cores` repeats a host or is a number: that path never called the planner and
  stopped with "object 'clThird' not found". The repeats now give the number of workers wanted, placed by the planner.

* Tests: under `devtools::test()` the PSOCK workers now load the source under test (installed to a temporary library by
  `setup-devLibrary.R`) instead of an older installed `clusters`, and the local-cluster tests no longer depend on the
  host's free cores.

* `DEoptimIterative()` no longer runs the objective in the master when there is nothing to re-score. When every
  member of the population held the fail value (1e6), the periodic re-score had a 0-row population, and `apply()`
  / `parApply()` on a 0-row matrix call the function once, in the calling process, on a vector of zeros: a
  FireSense fit (ELF 6.6.2, 2026-10-20) died in the master with "object 'annualDTx1000' not found", the data being
  on the workers. `.rescorePopulation()` returns nothing for no rows, and the re-score is skipped with a message.
  Such a fit now stops after its first chunk with an error of class `deoptimNoFeasibleMember` (nothing is ever an
  improvement on a population of fail values, so the fit would have run to `itermax` at 1e6); a caller can catch
  it and start from a population the objective accepts.

* `clusterSetup()` fits a supplied `initialpop` to the population size: the caller cannot know how many workers
  the cluster will get (that is `NP`), so an `initialpop` with more rows uses the first `NP`; fewer is an error.

* The `DEoptimDashboard()` top table shows each fit's `median objective` at its latest generation beside the best member's, and `DEoptimProgress()$fits` gains `median`. The median is steadier than the best member for comparing fits.

* `DEoptimIterative()` gains `convergence`, a list with any of `window`, `minGenerations`, `se`, `sdChange`; what is missing comes from the `clusters.deoptim*` options, then the unchanged defaults (300, 350, 1, 0.1). `deoptimConvergence()` returns the full list. The settings are not in any chunk's cache key, so a fit that stopped early resumes from its cached generations and continues under a stricter rule. The defaults of those four options are now in `.optionDefaults`.

* `DEoptimDashboard()` and `DEoptimDashboardApp()` gain `initialIteration` (default `5L`): the plots start at that generation, so very poor first generations do not flatten them.

* `DEoptimProgress()`, `DEoptimDashboard()` and `DEoptimDashboardApp()` take `which`, any of `"running"`, `"stopped"`,
  `"finished"`, `"errored"` (any case; default all), to show only those fits. A fit that stops with an R error now ends its
  progress file with an `ERRORED` row, and is labelled `ERRORED` instead of `STOPPED`; a killed process is still `STOPPED`.
  The dashboard's table is a DT table (DT is in Suggests) that sorts by any column and keeps its order, page and search
  when it refreshes. The fit cards follow the table's sort and search, and fill the window, 6 across on a wide one and one on a narrow one. A folder of
  symlinks to fits under `path` no longer lists each fit twice.

* Three options now default to the values FireSense production has always set (defined once, in `.optionDefaults`);
  an explicit setting, including 0, still wins. `clusters.deoptimRescoreEvery` is 10: `DEoptimIterative()` re-scores the
  surviving population every 10 generations (was never), which converged in about half the generations and reached
  the best scores without lucky draws. `clusters.onBadHost` is `"drop"`: a host failing verification is dropped with a
  message (was `"stop"`, which killed the job). `clusters.waitForCores` is 8 hours: a build waits for cores held by
  other live builds (was 0, which failed at once).

* New `reserveCapacity()`, `releaseCapacity()` and `withCapacity()` book cores and memory for a job that is
  not a cluster -- a FireSense prediction, one SpaDES simulation of about 38 GB and 1-2 cores in a tmux pane of
  `SpaDES.project::experimentTmux()` -- in the same ledger and under the same per-host caps as a cluster
  build, waiting up to `options(clusters.waitForCores)` until the whole job fits on one of its candidate hosts
  (default `"localhost"`, the name every build on the machine books it under). A build that follows subtracts
  the job's cores and memory. The booking is released explicitly, when R exits, and when its process is gone,
  as a cluster's is. Such jobs were invisible to the ledger, so fits and predictions overbooked a host.

* Every host now has hard caps that placement never exceeds, for a new cluster and for a running cluster
  moving its workers alike (`.fitCapacity()`): all workers and other load within the host's threads less
  `options(clusters.keepFreeCores)` (default 2), and memory used plus the new workers' memory within
  `1 - options(clusters.memoryHeadroom)` (default 0.9) of the host's. Load that no cluster had booked was
  discounted only by `freeCores()`'s fraction, so a 16-thread host with 10 of other load could still be
  given 5 workers.

* Placement now uses the speeds the fits measured as well as the hardware model: each host's recorded ratios
  (`hostSpeed.rds`) are compared with what `.workerSpeed()` predicted at the workers recorded, averaged on the
  log scale weighted by evaluations and by age (halving every `options(clusters.hostSpeedHalfLifeDays)`, default
  1) and shrunk towards 1 by `options(clusters.hostSpeedPriorN)` (default 100) evaluations, and the factor
  multiplies the model's speed (`.hostSpeedFactor()`). A host that measured slow gets workers later and fewer,
  not none; a host with no record is the model alone. FireSense, 2026-10-13: pinus (8 cores on 3 memory
  channels) measured 1.45x the generation median while the model predicted 0.87 of it, and was the slowest
  host in 41% of generations with 2 of 40 workers.

* A build short of memory waits for it as it waits for cores, up to `options(clusters.waitForCores)`, instead of
  starting with the workers memory left (FireSense fit 12.3, 2026-10-12: it started with 2 of 40 and died in
  `DEoptimIterative()`, which needs 4). `options(clusters.minWorkersFraction)` (default 1) is still the explicit
  opt-in for a partial start.

* A fit without a `runName` (`NULL`) now records its memory (`fitMemory.rds`; `as.character(NULL)` made a
  zero-row frame and nothing was ever written, so every build sized its hosts at `clusters.workerMemoryGB`) and
  its host speeds under an id of its own (`pid<pid>_<chunk>`; 13 concurrent fits all wrote `_<chunk>` and
  overwrote each other's rows).

* Host speeds are recorded again when `hostSpeed.rds` holds rows written before 0.0.65 (FireSense: none were
  recorded after 2026-10-02, so speed-based placement ran on stale data). Old rows are kept, with `NA` workers.

* A host now gets only as many workers as its free memory can hold, not just as many as it has idle cores
  (FireSense, 2026-10-09: a host filled to 187.1 of 187.5 GB hung for 1.5 h and every fit with a worker on it
  died). Each worker reports its peak memory with every evaluation; `DEoptimIterative()` saves one row per
  computed chunk (`runName`, `id`, `time`, `workers`, `memMedianGB`, `memMaxGB`) in `fitMemory.rds`, beside
  `hostSpeed.rds`. A build or refit of the same `runName` (new `runName` argument of `clusterSetup()` and
  `plan_psock_min()`) caps each host at `floor((MemAvailable - headroom) / memMaxGB)` workers, headroom being
  `options(clusters.memoryHeadroom)` (default 0.1) of the host's memory; without one, the largest `memMaxGB` of any
  fit in the window, and with no records `options(clusters.workerMemoryGB)`, unset by default
  (no memory cap until a fit has recorded one; FireSense sets 14 GB: 457 workers measured 2026-10-09 had
  peak memory median 4.5, 90th percentile ~6.5, maximum 14.1 GB).
  The reservations ledger books each cluster's `memGB` by host (`reserveCores(memPerWorkerGB = )`), counted in
  full for the first minutes like cores; older ledgers without the column still read. When memory leaves fewer
  workers than asked for, the cluster is built smaller, with a message naming the capped hosts, instead of
  waiting for cores that would not help; if nothing fits, the error says memory kept the workers off.

* A rebuild of the cluster after a worker is lost (`.restartClusterFn()`) leaves out a host that cannot be reached
  instead of failing. Each remote host is first probed with `ssh -o BatchMode=yes -o ConnectTimeout=10`
  (`options(clusters.hostProbeTimeout)`); a host that fails the probe, cannot start its workers, or whose workers do not
  answer is dropped with a message naming it and the workers lost, the reservation is re-booked for the smaller
  cluster, and later rebuilds do not try it again. It is an error only when no worker is left. FireSense, 2026-10-09:
  host `core` hung, and every fit with a worker on it died after ten minutes of connect retries, though the other hosts
  were fine. `DEoptimIterative()` goes on with its population on fewer workers.

# clusters 0.0.73

* The objective-function figure (`objFun/`, drawn every `plotEvery` generations) now shows the
  population's best, 10th percentile and median by generation, with what the early stop judges in the
  subtitle: the median's improvement in standard errors and the spread's change over the window. It
  showed `bestvalit` with a smoother and straight lines through 200-generation windows, from a stopping
  test no longer used; those lines and their p-value table are gone.
* `DEoptimIterative()` writes a small progress file (`progressFile`, default `DEoptimProgress_<runName>.csv`
  in `figurePath`, or the working directory without one; `FALSE` for none): after each chunk the objective's
  best value and quantiles and each parameter's best and quantiles, and a `FINISHED` row at the end. New
  `DEoptimProgress()` reads such files and `DEoptimDashboard()` (`DEoptimDashboardApp()`; shiny in Suggests)
  shows them, so a fit can be watched from any R session that sees the files.
* The set-up check that finds workers which do not answer waits for the reply against its own clock. It relied
  on the socket's timeout, which R never reaches while the later package's input handler keeps firing (after any
  later callback, e.g. `shiny::testServer()`, has run outside the top level): a stopped worker hung it for good.

# clusters 0.0.72

* A host that cannot write the worker log folder gives its workers a log in its own user cache folder
  (`tools::R_user_dir("clusters", "cache")/logs`), and the master says so. Each worker opens its log before it
  connects back, so a log folder on a disk only the master has (FireSense 2026-10-07: `/mnt/fast`) stopped every
  worker on the other hosts, and each fit failed after five tries. `makeClusterPSOCK()`'s `outfile` can be one
  path per host, named by host.

# clusters 0.0.71

* `makeClusterPSOCK()` gives parallelly's elapsed time limit `connectTimeout + max(60, connectTimeout)`, longer than
  the `timeout` of its listen for the worker. Both were `connectTimeout`, so when a worker's tunnel failed, the limit
  had expired before the callers' handlers of the listen's warning ran (`Cache()` and SpaDES re-signal it, slowly).
  The "reached elapsed time limit" error was raised inside those handlers, out of reach of the retry, and ended the
  whole call (FireSense, 2026-10-04, a rebuild's 9th node).

# clusters 0.0.70

* `makeClusterPSOCK()` starts the workers one at a time, each with `timeout = connectTimeout`. 0.0.69 passed
  `connectTimeout` times the number of workers, so a worker whose ssh tunnel failed blocked the master for
  that long (4800 s with 40 workers) before the retry on another port block. Each worker now has its own port,
  gets the long read timeout as soon as it connects, and its own element of a per-worker `user`. The elapsed
  time limit of a failed start is cleared, so it cannot fire later in the caller's code (FireSense, 2026-10-04).

# clusters 0.0.69

* Workers started by `makeClusterPSOCK()` no longer quit after `connectTimeout` seconds without a call. 0.0.68 passed
  `connectTimeout` to parallelly as `timeout`, which is also each worker's read timeout; only the master's end was
  reset afterwards. A worker idle for 2 minutes then exited, and the next call failed with "error reading from
  connection" (FireSense, 2026-10-03: fits died after start-up workers were replaced). Both ends now get `timeout`
  once the cluster has started, and during the start the workers' timeout is `connectTimeout` times the number of
  workers, so the first workers to connect outlast a slow start of the rest (12 clusters starting at once took 165 s).

# clusters 0.0.68

* `makeClusterPSOCK()` no longer hangs for up to 30 days when a worker never connects back (FireSense 02e: ssh exited
  on "remote port forwarding failed", five fits waited 5-17 h). parallelly bounds that wait by `timeout`, not
  `connectTimeout`, so the wrapper now waits `connectTimeout`, retries `tries` times on a new port block, and then sets
  the sockets' read timeout to `timeout`.

# clusters 0.0.67

* `.unwrap()` on the worker nodes (R/clusterSetup.R:683) is called with `filebackedPath = NULL`, the new name of its `cachePath` argument in reproducible; this needs reproducible >= 3.2.1.9062, where `cachePath` is deprecated.

# clusters 0.0.66

* New `currentCluster(cl)` returns the cluster a fit's workers are on now. Rebalancing and dead-worker rebuilds
  replace nodes in the copy of `cl` inside `DEoptimIterative()`, so a caller using its own `cl` after the fit
  got "invalid connection" (FireSense ELF 5.2.1 fold 2, `rescorePopulation()` after convergence).

# clusters 0.0.65

* DEoptim's early stop now needs the population to have stopped moving in two ways over the last
  `getOption("clusters.deoptimConvergenceWindow", 300)` generations (was 200): its median improved by less
  than `clusters.deoptimConvergenceSE` (1) standard errors, and its spread (the MAD, which one lucky
  member does not move) changed by less than `getOption("clusters.deoptimConvergenceSDChange", 0.1)` of
  the earlier spread. FireSense 14.3 fold 2 stopped
  at generation 496 on a flat patch of the median; run on, its median and best kept improving with an
  unchanged SD.
* Workers are placed where they run fastest (`.speedAllocate()`), by builds and rebalances alike. A worker
  runs at full speed while its host's workers (every cluster's, and other load) are no more than its
  memory modules and its physical cores; past the modules its speed is `(dimms / n)^memExponent`
  (`getOption("clusters.memoryExponent", 0.2)`), past the physical cores two workers share a core
  (`plan_psock_min(beta = 0.75)`), both fitted to FireSense evaluation times on 15 hosts. Each
  worker goes to the host where the workers would then be fastest, so every host is filled to its modules
  and cores before any goes past its own, and a host with few modules still gets as many as keep it level
  with the others. The probe reports each host's memory modules from the kernel's EDAC records. This
  replaces the slow-host rule (`clusters.slowHostRatio`), which gave hosts with 6 modules no workers
  although they run at full speed up to about 6 (memory-bandwidth benchmark, 2026-10-01), and the
  proportional split of `.ht_allocate_min()`.
* Every host keeps `getOption("clusters.keepFreeCores", 2)` cores for its other users.

# clusters 0.0.64

* A build books its workers the moment they are allocated, and every build's probe, allocation and
  booking, and every rebalance's decision and re-booking, run under one lock (`allocation.lock` beside the
  reservation ledger). A build used to book only after its cluster had started and every worker had
  answered, minutes later, and a build deciding in those minutes took the same cores: hosts with 48
  threads got 49 workers. Workers dropped at start-up are given back.

# clusters 0.0.63

* A running DEoptim cluster now moves its workers to where a new build would put them, every
  `getOption("clusters.rebalanceEvery", 100)` generations (0 turns it off), by the same rule as a build:
  `parallelly::freeCores()` on each host, less other clusters' reservations, slow hosts last; its own
  workers and reservation are counted as free. New workers are started and sent what `clusterSetup()`
  sent the first ones, then swapped for the old; the reservation is re-booked first, and one cluster
  decides at a time. Fewer than `getOption("clusters.rebalanceMinMoves")` moves (default a tenth of the
  workers) are not made, and a failed move leaves the cluster as it was, with a warning. A cluster used to
  keep the hosts it was built on for the whole fit, so a host busy at the build stayed unused afterwards.
* `freeCoresLessReserved()` caps a host's free cores at its threads less every worker booked on it.
  The load average of a host running DEoptim workers is below the workers booked there (they wait for
  each generation's slowest evaluation), and later builds booked the gap: hosts with 48 threads
  carried 50-52 workers. It also takes `exclude`, reservation ids not to count.

# clusters 0.0.62

* Slow hosts (`getOption("clusters.slowHostRatio", 1.25)`) are now used last and only for the shortfall:
  fast hosts keep their free cores, and when those cover the requested workers every slow host is left
  out; otherwise slow hosts are added back, least slow first, each capped to the remaining shortfall
  (a memory-bandwidth benchmark showed slow hosts run at normal speed unless heavily loaded).
  `hostSpeed.rds` now also records `workers`, the distinct worker pids per host in the chunk, and a host's
  slowness is judged only from rows where it carried a full load (`workers` at least
  `getOption("clusters.hostSpeedFullLoad", 0.5)` of its largest recorded); rows without `workers` count
  as full load, and rows with a NaN or 0 median or ratio are ignored.
  `.ht_allocate_min()` now hands out the rounding remainder until it is used up or no host has a free core
  left; it used to fall short, or fail, when `total` equalled the free cores.

# clusters 0.0.61

* After a mid-run rebuild, the cluster `plan_psock_min()` stops when its caller's frame exits is now the
  rebuilt one. It used to stop the original cluster, whose connections the rebuild had closed, and so
  closed whatever connections had since been given their numbers. clusters also no longer closes a
  connection it has already closed.

* `clusterSetup()` puts the file of objects it sends to the workers in a folder of its own. Local workers
  remove that folder when done, and it was the master's `tempdir()`, with everything in it.

# clusters 0.0.60

* A cluster started with `autoStop = TRUE` (`plan_psock_min()`'s default `auto_stop`) and then stopped
  by clusters is no longer stopped a second time when it is garbage collected. That second stop sent
  "DONE" to, and closed, whatever connections had since been given its old connection numbers, so a live
  worker could fail with "invalid connection". A cluster whose dead nodes were replaced is now auto-stopped
  with its replacement nodes. This was the test-coverage failure since PR #28.

* `.excludeSlowHosts()` ignores speed records whose ratio is `NaN` or `Inf` (every evaluation took 0 s);
  one such row made the host's average `NaN`, and the host was never left out.

* The tests no longer write the real core-reservation ledger or `hostSpeed.rds`: a setup file points
  `clusters.reservationsPath` at a temporary folder for the whole suite.

# clusters 0.0.59

* Tests that run DEoptim on local PSOCK workers now give the workers this session's library paths
  (`localTestCluster()` in a test helper), so the workers load the clusters under test; under covr they
  loaded another installed copy, or none, and the test failed.

* `DEoptimIterative()` now saves the per-host evaluation speed (`workerSpeed(by = "host")`) of every chunk
  of generations it computes to `hostSpeed.rds`, beside the core-reservation ledger, and shows the table
  for the whole fit at its end. `plan_psock_min()` reads it and
  leaves out hosts whose ratio is above `getOption("clusters.slowHostRatio", 1.25)`, slowest first, while the
  other hosts' free cores still cover the requested workers. Records older than
  `getOption("clusters.hostSpeedDays", 30)` days are ignored and dropped. The probe now also returns each
  host's `nodename`.

# clusters 0.0.58

* Removed a second, identical copy of the `ggPlotFn*()` plotting helpers in `R/DEoptim.R`; no behaviour change.

# clusters 0.0.57

* The evaluation-record field list is defined once (`.deoptimRecordFields`); no behaviour change.

# clusters 0.0.56

* Every `DEoptimIterative()` evaluation record (`member$evaluations`) now also holds `host`, `pid`, `start`
  and `end` of the evaluation, taken on the worker that ran it, so slow workers can be found. Columns are
  added only; results, random numbers and cache keys are unchanged. New `workerSpeed()` summarises the
  records per host: evaluations, median and 90th-percentile seconds, and the ratio to the overall median.

# clusters 0.0.55

* One dead worker no longer hangs a fit. A PSOCK worker that dies without closing its socket left the
  master blocked in `unserialize()` for parallelly's 30-day socket timeout (FireSense, 2026-09-29: 35+
  minutes at 0% CPU in a 40-worker fit, until interrupted by hand). `clusterSetup()` and
  `DEoptimIterative()` now set the sockets' timeout to `options(clusters.workerTimeout)` (default 3600
  seconds, far above a FireSense evaluation).
* `plan_psock_min()` now passes `ExitOnForwardFailure=yes` to ssh (`.sshTunnelOpts()`). It passed its own
  `rshopts` to `makeClusterPSOCK()`, which replaced that function's default, so "remote port forwarding
  failed for listen port N" was only a warning: the worker started with no tunnel and died.
* `plan_psock_min()` sends every worker of the cluster it builds a trivial call and replaces one that
  does not answer (`clusters.pingTimeout`, default 30 s; `clusters.workerRetries`, default 2 tries) on a
  new port. If it cannot, it stops naming the host, or drops the worker with
  `options(clusters.onDeadWorker = "drop")`.
* When a worker connection fails during a `DEoptimIterative()` generation, the cluster is rebuilt
  (started again, packages loaded, objects re-sent) and that generation runs again from the same
  random-number state, up to `clusters.workerRetries` times; then it stops with an error naming the
  workers. The rest of the cluster is not reused because the other workers' replies are still in their
  sockets. The generation's cache key is unchanged, and a run with no dead worker is identical. An error
  raised by the objective function is not retried. The caller's own handle on the cluster is the old,
  closed one; the rebuilt cluster stops when it is garbage collected.
* Internal: `clusterSetup()`'s loading of packages and objects on the workers is `.shipToWorkers()`.

# clusters 0.0.54

* `DEoptimIterative()` labels the parameters in its progress figures with `names(lower)` (V1, V2, ...
  when `lower` is unnamed). It no longer reads `formulaToFit` and `thresh` from the objective's
  arguments and calls `termsInDEoptim()`, which named every non-formula parameter "logit1", "logit2",
  ...: a FireSense fit labelled maxAsymptote, inflectionPoint1 and yearSpreadSD as logit1..logit3.
* `termsInDEoptim()` is deprecated and will be removed in the next release.
* `ggDEoptimFilename()`'s `subfolder` defaults to `""` (was `"fireSense_SpreadFit"`); every caller
  already passed `""`.

# clusters 0.0.53

* The cache key of every `DEoptimIterative()` generation now includes the data shipped to the workers.
  `clusterSetup()` digests `objsNeeded` once and carries the digest on the `control` list it returns
  (`shippedObjectsDigest()`). Before, the key covered only the objective's arguments, so two fits that
  differed only in the shipped data shared every cached generation: the two held-out folds of a
  FireSense ELF ended with the same fit.
* `DEoptimIterative2()` is renamed `DEoptimIterative()`. `DEoptimIterative2()` remains for one release
  as a deprecated alias.

# clusters 0.0.52

* `DEoptimIterative2()` gains `plotEvery` (default 25): the six progress figures are drawn only for a
  chunk that reaches a multiple of `plotEvery` generations, and always for the final chunk (converged or
  `itermax`), even when that chunk is replayed from the cache. Drawing them after every generation took
  8.3 s of each 53 s generation (16% of the wall time) in a FireSense fit, with every worker idle, and left
  one histogram file per generation. `plotEvery = 1` gives the old behaviour.

# clusters 0.0.51

* `DEoptimIterative2()` is exported and documented. fireSenseUtils calls it for every FireSense
  spread fit, until now as `clusters:::DEoptimIterative2()`.

# clusters 0.0.50

* The worker allocator now counts each host's real cores from its CPU topology. It assumed every host had
  two threads per core, so a machine without hyperthreading was weighted as half real cores and half
  hyperthreads, and got a quarter less than its share (a 24-core host rated as 18). The probe now reports
  `cores_physical` from `.physicalCores()`: the Linux topology in `/sys` (distinct `thread_siblings_list`),
  then `/proc/cpuinfo`, and `parallel::detectCores(logical = FALSE)` elsewhere; it returns the logical count
  on Linux, so it cannot be used there. A host that cannot report falls back to two threads per core.

# clusters 0.0.49

* SSH connections to workers now use `ServerAliveInterval`/`ServerAliveCountMax`, so a worker whose
  R process dies after connecting surfaces as an error within ~2 minutes instead of blocking the
  master for up to 30 days. Added `.sshKeepaliveOpts()`, used as the `rshopts` default by both
  `plan_psock_min()` and `makeClusterPSOCK()`.

# clusters 0.0.48

* The worker-side transfer read and the transfer directory name are now the exported
  functions `readTransferredObjects()` and `transferDirName()`, so they are testable without a
  live multi-host cluster.

# clusters 0.0.47

* `clusterSetup()` now gives each job its own worker-side transfer directory. It previously used a
  single shared `/tmp/fireSense_SpreadFit`, which the cleanup step removes recursively, so
  concurrent jobs deleted each other's transfer file mid-read. The failure surfaced later and
  elsewhere, as terra "external pointer is not valid" on every worker.
* A failed or corrupt object transfer now errors on the worker with the path and the original
  message, instead of being passed to `.unwrap()` and producing dangling pointers.

# clusters 0.0.46

## Bug fixes

* `DEoptimIterative2()` now decides convergence from the population, not from the best value. The rule
  in 0.0.43 stopped once the best value had not improved for 200 generations. But DE never evaluates a
  surviving member again, so on a noisy objective the best value is usually a lucky draw, and each new
  lucky record restarted the count. Eight converged FireSense fits were re-scored 10 times per member:
  that rule had stopped four while their populations were still clearly improving, and run three for
  170-560 generations after their populations had flattened.

  A fit has now converged when the median of the population's values has improved by less than one
  standard error of that median (`1.2533 * sd / sqrt(n)`) over the last 200 generations, after at least
  350. Replayed over the same eight fits' recorded populations, this stops exactly the three flat ones
  (at generations 438, 693 and 444) and none of the five still improving. Fail sentinels (`1e6`) and
  missing values are left out. Settings: `clusters.deoptimConvergenceWindow` (200),
  `clusters.deoptimMinGenerations` (350), `clusters.deoptimConvergenceSE` (1).
  `clusters.deoptimNoImproveFor` is no longer used.
  
# clusters 0.0.45

## Enhancements

* `DEoptimIterative2()` can re-score the surviving population: with
  `options(clusters.deoptimRescoreEvery = k)`, every `k` generations each member is evaluated once more
  and the value DEoptim holds for it becomes the running mean of all its evaluations. DE never
  evaluates a surviving member again, so on a noisy objective a lucky low draw stays in the population
  for good and keeps beating trials that are really better. In two converged FireSense fits, re-scoring
  every member 10 times put the values DEoptim held 275-566 below the replicated means (noise SD about
  200-250), the gap grew with every generation, and in one fit DEoptim's best was only third best by
  replicated mean.

  Each re-score costs one extra evaluation per member. Members holding the `1e6` fail sentinel are not
  re-scored. `options(clusters.deoptimRescoreArgs = list(...))` overrides objective-function arguments
  for the re-scoring calls only (FireSense: `list(thresh = Inf)`, so a re-score is always a full
  evaluation); `pruneAbove` is `Inf` for them. Re-scores are cached like generations, so a stopped fit
  resumes to the same means. Off by default (`0`), and then cache keys are unchanged.

  Not changed here: the convergence rule still counts generations since `cummin(bestvalit)` last fell.
  With re-scoring a member's value can rise, so an early lucky record still anchors that count.

# clusters 0.0.44

## Enhancements

* `DEoptimIterative2()` now tells the objective function the worst value the current population would
  accept, as `pruneAbove`, so an objective function that can stop early (fireSenseUtils >= 0.2.3.9019)
  may abandon a trial whose partial score already exceeds it. This is worth doing because a
  generation is synchronous: its wall time is the slowest of its `NP` evaluations rather than the
  median, so the tail sets the clock.

  The bound is `max()` of the population's accepted values with the `1e6` fail sentinels removed --
  `max()` deliberately, not a quantile. DE compares each trial against its own parent, so a trial
  worse than the *worst* parent is worse than its own parent and would have been rejected anyway;
  the search trajectory is unchanged. A quantile would instead discard trials that beat their own
  parent, which are precisely the good-but-slow trials worth keeping. The test is on value, never on
  elapsed time.

  It is sent only to objective functions declaring `pruneAbove` or `...`, since DEoptim passes extra
  arguments straight through and any other function would fail with "unused argument". It travels in
  `dotsList`, which is in `omitArgs`, so a bound that changes every generation cannot invalidate a
  cached chunk.

# clusters 0.0.43

## Bug fixes

* `DEoptimIterative2()` decides convergence from the best value's recent history instead of from the
  p-value of a straight line through it. `bestvalit` is a monotone step function -- a FireSense fit had
  seven unique values across 456 generations, with runs of up to 141 -- so the old rule,
  `all(tail(pvals, 2) > 0.1)` over 200-generation windows, could never fire: a window spanning a step
  gives p of about 1e-44 to 1e-61, while a perfectly flat window, which is what convergence looks like,
  makes `summary.lm()` warn "essentially perfect fit" and return a degenerate p whose value is not even
  reproducible across platforms -- 0.0848 on the machine running the fits, 0.122 on the CI Linux
  runners. Whether the gate fired was therefore luck of the floating point, and on the FireSense host it
  never could: every fit ran to `itermax` (one stopped at exactly generation 1000 after 14 h).
  The new `.deoptimConverged()` stops when the best value has not improved for `noImproveFor`
  generations, after at least `minGenerations`, set by `clusters.deoptimNoImproveFor` (default 200) and
  `clusters.deoptimMinGenerations` (default 350). The window p-values are still printed as a diagnostic.
  The old rule also recomputed `pvals` only at 25-generation boundaries and reset it to `c(0, 0)`
  otherwise, so even a working test could only fire on one call in 25.

# clusters 0.0.42

## Bug fixes

* `DEoptimIterative2()` sets DEoptim's `c` to 0, with a message, when `iterStep` is more than 1. DEoptim
  (2.2.8, `src/de4_0.c`) adapts F with `meanF = (1 - c) * meanF + c * goodF2 / goodF`, where `goodF` only grows on a
  successful trial and is not reset within a call. When a call's first generation has no successful trial, `goodF`
  is 0 and `meanF` is NaN from then on, so every later trial vector is NaN. A FireSense fit with `iterStep = 5` and
  `c = 0.1` failed on all 110 workers at generation ~141 (2026-09-15). With one generation per call, the caller's
  `c` stands.

# clusters 0.0.41

## Changes

* `DEoptimIterative2()` runs `iterStep` generations in each DEoptim call, as
  `fireSenseUtils::runDEoptim()` documents; it always ran one. Each call is one cached chunk and is
  plotted when it finishes, so `iterStep` is both the restart unit and the plotting interval.
  DEoptim adapts CR and F (when `c > 0`) only within a call -- it resets them at the start of every
  call -- so one generation per call discarded that adaptation. Without `iterStep`, one generation
  per call, as before. The chunk length is part of each chunk's cache key.
* Every new objective-function evaluation's elapsed seconds are recorded where it runs and returned
  with its value as `member$evaluations` of each chunk; a message per chunk reports the minimum,
  median, 90th percentile and maximum, and the wall time per generation. The slowest evaluations set
  the time of a generation, so these show how much a long-tail cutoff could save.

# clusters 0.0.40

## Bug fixes

* `mirrorTerraOptions()`, and so `clusterSetup()`, no longer sends the cluster object to every
  worker. The function it sent was made inside it and carried `cl`, and parallelly stores each
  node's call stack (`sys.calls()`), which holds any data passed through `do.call()`. A FireSense
  fit started with `do.call(runDEoptim, args)` sent 9.6 GB to each of its 110 workers, one worker at
  a time, and stalled for hours before any objects were moved; SpaDES-run fits spent about 4.5
  minutes there (2026-09-14). Workers that received it held about 11 GB each. The function now
  has the global environment, as the probes in `monitorCluster()` already do.
* `clusterSetup()` moves the caller's objects to the workers when reproducible is not attached. It
  called `Filenames()` and `toMemory()` without their packages, which clusters does not import, and
  its fallback then looked for the objects in its own frame instead of `envir`, so it failed too
  ("object 'x1' not found"). SpaDES attaches reproducible, which hid both; a DEoptim fit run from a
  plain script stopped there (FireSense, 2026-09-15).
* `clusterSetup()` runs on a machine without `~/.ssh/config`. It reads that file to rename this
  machine's ssh alias to `localhost`, and stopped with "cannot open the connection" when it was
  missing.
* clusters works when SpaDES has not attached its dependencies. Several functions were called
  neither imported nor as `pkg::fun()`: data.table's `:=`, `set()`, `melt()` and `setnames()`,
  `messageDF()`, `modifyList2()`, `paddedFloatToChar()` and SpaDES.core's `Plots()`. A DEoptim fit run
  from a plain script died plotting its progress with "could not find function setnames" (FireSense,
  2026-09-15). A test now checks every function in the package with codetools. `DEoptimIterative2()`
  stops at the start, not at the first plot, when plots are requested and SpaDES.core (now in
  Suggests) is not installed.
* `plan_psock_min()` (and so `clusterSetup()`) starts this R's Rscript when every host is this machine.
  It started workers with a bare `Rscript`, which is whatever comes first on PATH: under
  `R CMD check --as-cran` a stub that only prints "'Rscript' should not be used without a path" and exits,
  so no worker started and the build waited for them indefinitely (this PR's Ubuntu checks); elsewhere
  possibly a different R from the master's. Clusters with remote hosts still use `Rscript` from each
  host's PATH.

# clusters 0.0.39

## Bug fixes

* `makeClusterPSOCK()` picks its port block below the ephemeral port range. parallelly gives each
  worker's reverse tunnel the ports after the master's, and the block was drawn from 20000:40000, so
  about a third of builds put tunnel ports at 32768 or above, where the kernel hands ports to outgoing
  connections on every host (32768-60999). On 2026-09-15 a FireSense worker's own connection on camas had
  been given the next tunnel's port: that tunnel could not bind, the worker could not reach the master
  ("cannot open the connection"), and the 110-worker build hung at "Starting main parallel cluster".
  The block, plus one port per worker, now ends below the start of this machine's ephemeral range
  (32768 when it cannot be read).

# clusters 0.0.36

## Bug fixes

* Workers start again when their command is prefixed with `env`, as the OpenBLAS thread cap of
  0.0.34 does. parallelly treats the first word of `rscript` as the program, so it passed the default
  packages as an `R_DEFAULT_PACKAGES=` assignment in front of the command, and `makeClusterPSOCK()`'s
  `renice = 20` then put `nice` in front of that. Every worker failed with
  "nice: 'R_DEFAULT_PACKAGES=...': No such file or directory" (FireSense, 2026-09-15). The default
  packages now go among `env`'s own assignments. The `LD_LIBRARY_PATH` prefix had the same problem.
* `makeClusterPSOCK()` has an `rscript` argument. It was left to `...`, where `rscript =` partially
  matched `rscript_libs` whenever `rscript_libs` was not also given, so the command became the
  workers' library path and plain `Rscript` was launched.

# clusters 0.0.35

## Changes

* `plan_psock_min()` (and so `clusterSetup()`) waits for the whole population it asked for
  instead of starting with whatever is free. It used to wait only when no worker at all was
  free; on the FireSense fleet (2026-09-15) fits built after others started DEoptim with 5, 2 and
  7 of their 100 workers and ran for days. Now a build re-probes every minute, with a message
  saying how many workers it could get, until the full `total` is free; at the deadline
  (`options(clusters.waitForCores)` seconds, default 0) it stops with the shortfall and the free
  cores by host. A request larger than every core on the hosts stops at once. The number of
  concurrent fits therefore limits itself to the cluster. `options(clusters.minWorkersFraction = f)`
  accepts a partial start (default 1, the whole population). Real cores are still preferred over
  hyperthreads.

# clusters 0.0.34

## Bug fixes

* Cluster workers started by `plan_psock_min()` (and so `clusterSetup()`) run with one OpenBLAS
  thread. R linked to multithreaded OpenBLAS starts one thread per logical CPU, up to 64, and
  every matrix product wakes them all. With one worker per CPU that is pure contention: on the
  FireSense fleet each DEoptim worker held 49 threads and used about 6 CPUs while the allocator
  counted one, and a 50,000 x 12 product ran 2-3x slower with the pool. The cap prefixes the
  worker command (`env OPENBLAS_NUM_THREADS=1`), because `rscript_envs` is applied after R has
  started, too late for OpenBLAS. Change it with `options(clusters.workerBlasThreads = n)`, or set it
  to `NA` to leave workers alone.

# clusters 0.0.33

## Bug fixes

* `DEoptimIterative2()` respects the caller's DEoptim settings. It merged its own defaults over
  them, so `NP` was always 10 x the number of parameters and `strategy` always 3, whatever the
  caller or the cluster said. The defaults now only fill what the caller did not set.
* `clusterSetup()` passes any further DEoptim settings through to DEoptim: its new `controlArgs`
  (for example `list(CR = 0.7, F = 0.6, c = 0.9)`) goes into the returned control. It built the
  control from `itermax`, `trace`, `strategy`, `initialpop` and `NP` only, so settings such as `c`
  never reached DEoptim. A name `DEoptim.control()` does not know is an error.
* `clusterSetup()` sets `NP` to exactly the number of workers in the cluster it built (a message
  says so when a different `NP` was requested), and stops with a clear message when fewer than 4
  workers are available, the minimum DEoptim accepts.
* `DEoptimIterative2()` no longer evaluates the carried population again in every generation. It
  runs DEoptim one generation at a time, and DEoptim evaluates its initial population before each
  generation, so every generation cost 2 x NP evaluations for NP new parameter sets. The values of
  each generation's final population are now kept (`member$popval`) and returned from a lookup,
  so a generation costs NP evaluations.
* Each generation is cached even when nested caching is turned off, as
  `spades.useCache = "eventsOnly"` does, so a stopped fit resumes from its last cached
  generation. The objective function and its arguments are digested once per run, not in every
  generation. `options(clusters.cacheDEoptimIterations = FALSE)` turns the per-generation cache off.
* `DEoptimIterative2()` calls `reproducible::Cache()` explicitly; it failed with "could not find
  function Cache" unless reproducible was attached.

# clusters 0.0.32

## Bug fixes

* `plan_psock_min()` no longer counts the cores of running clusters twice. It measures
  free cores from a trailing load average and then subtracted every live core
  reservation, although the average already carried the load of any cluster running
  for more than a few minutes. On a shared fleet, clusters built after others had
  started got a handful of workers while hosts sat idle (FireSense, 2026-09-15: 5, 2
  and 7 of 100). `freeCoresLessReserved()` now subtracts each reservation only by the
  share of its load the average has not yet absorbed,
  `workers * exp(-max(age - graceMinutes, 0) / loadWindowMinutes)`. A reservation counts
  in full for its first `graceMinutes` (2), while the new cluster's workers are still
  starting, so concurrent builds still cannot double-book.

# clusters 0.0.31

## New features

* `clusterSetup()` now gives the workers the master's terra memory settings, via the
  new `mirrorTerraOptions()`. A PSOCK worker is a fresh R session, so it started at
  terra's defaults -- `memfrac = 0.5`, `memmax = 16`, `todisk = FALSE` -- no matter what
  the master had set. `memfrac` is a fraction of the machine's *total* RAM applied per
  process, so a hundred workers each believed it could size a working buffer at half of
  total RAM, silently overriding a master that had been set to something much smaller.

# clusters 0.0.30

## New features

* `monitorCluster()` shows memory as well as threads: a second row of
  `used/totalGB` per host, and the peak of both is reported when you interrupt
  it. It returns `list(threads = , ram = )` rather than a bare thread vector.
* `ramUsageGB()` reports this machine's used and total memory, `NA` where
  \file{/proc/meminfo} does not exist.

## Notes

* Neither probe requires `clusters` on the hosts. The probe functions are
  re-homed in the global environment before being sent, so they serialise
  whole instead of as a reference to this package's namespace. The previous
  approach -- inlining the `/proc/meminfo` parser into each `clusterEvalQ()`
  call -- had three copies of it to keep in step.
* `monitorCluster()` now refuses a cluster whose worker count differs from
  `cores`. Results are matched to hosts by position, so a mismatch labelled
  every column wrongly.
* CI: `R-CMD-check` and `test-coverage` call the shared reusable workflows in
  `PredictiveEcology/actions`, rather than carrying their own copies of the
  matrix and the system-dependency install.

## Bug fixes

* `.pidAlive()` was wrong on two platforms, so core reservations were too. It
  read `/proc`, which macOS does not have, making every owner look dead there;
  and on Windows it took `tasklist` exiting 0 as proof of life, though it exits
  0 when its filter matches nothing, making every owner look alive. A dead
  owner reported alive holds cores hostage; a live owner reported dead lets a
  second builder take cores that are in use. Now `/proc` where it exists, `ps
  -p` on the other Unixes, and the pid parsed out of `tasklist` output on
  Windows -- with a test that runs on every platform.
# clusters 0.0.29

## Bug fixes

* The `LD_LIBRARY_PATH` prefix for shipped system libraries was refused whenever
  the hosts' pre-existing values differed (kodama's Rscript is the system R).
  Only the shipped directory is needed: each host's R wrapper appends the value
  the process started with to R's own paths.
* Stopping the probe cluster is wrapped in `try()`: a probe node that has gone
  away turned a normal exit into "invalid connection", masking the outcome.

## New features

* Option `clusters.waitForCores` (seconds, default 0): when other live builds
  hold every core, re-measure and wait up to that long instead of failing with
  "Allocation yielded zero workers" after hours of input preparation.

* System-library shipping and host verification were handed a host vector with
  `localhost` removed while the probe cluster has one worker per element of the
  full vector. Results are matched to hosts by position, so everything shifted
  by one and the last host was never examined: kodama's missing `libtbb.so.12`
  went unshipped, its failed loads went unreported, and it received workers
  that died on `RcppParallel`. Both steps now use the probe's own host vector,
  and this machine's own workers are no longer dropped by the allocation filter.

* `clusterSetup()` now forwards `pkgsNeeded` and `libPath` to
  `plan_psock_min()`. Without them the per-host verification checked only the
  planner's three default packages, and the planner took `.libPaths()[1]` as
  the master library -- an overlay or user library when one is first -- and
  mirrored that to the hosts instead of the project library, after which the
  hosts could not find Require in it.
* When system libraries were shipped, hosts are verified on workers launched
  with the final `LD_LIBRARY_PATH` prefix. The probe predates the shipping and
  glibc reads that variable only at process start, so verifying on the probe
  failed such a host forever. Hosts dropped by verification (option
  `clusters.onBadHost = "drop"`) no longer receive final workers.
* The whole master library is mirrored to each host, not a computed dependency
  closure. The closure missed transitive dependencies (`ps`, needed by
  Require, on 2026-09-08), and the hosts then tried to install over the
  network. Nothing is installed on the hosts any more; a host that cannot
  load a required package is named by `verifyClusterHosts()`.
* `plan_psock_min()` no longer installs into the master library. That library
  is mirrored to every host and other jobs may be running from it at that
  moment; installing into it corrupts their lazy-load databases and hands
  rsync a moving target. Anything missing is now reported with a clear
  message -- it belongs in project setup, before workers launch.
* The archived `qs` is no longer hard-coded into the worker package list.
  Nothing here or in the callers uses it, and a package absent from the master
  library was a nonexistent rsync source: every DEoptim job spent ~20 minutes
  failing to install it and then died with "rsync ... failed (exit 23)".
* rsync to a host is retried up to three times and its stderr is kept and
  reported, instead of being discarded.

# clusters 0.0.24

## New features

* `shipSystemLibs()` puts missing *system* shared libraries on a worker host
  without root. The project library is rsynced to each host, but the system
  libraries its compiled packages link against are not, so a host lacking one
  dies at load -- `libtbb.so.12: cannot open shared object file`, and with it
  RcppParallel and everything depending on it. The usual answer is
  `sudo apt-get install` on every host, which is exactly what a shared research
  cluster tends not to grant. It is not needed: a shared library is a file, so
  this detects what is actually missing (`ldd` over the synced `.so` files),
  resolves each soname on the master, copies only those into a user-writable
  directory, and reports what it could not.
  `plan_psock_min()` calls it automatically before host verification;
  `options(clusters.shipSystemLibs = FALSE)` opts out.

  Deliberately never shipped: the core runtime (`libc`, `libstdc++`, `libgcc_s`,
  `libm`, `libpthread`, `libdl`, `librt`, and the loader). Those must be the
  host's own. And nothing is shipped at all unless the host matches the master's
  architecture and libc version.

  The resulting directory is put on the workers' `LD_LIBRARY_PATH` by prefixing
  the worker command (`env LD_LIBRARY_PATH=... Rscript`), **not** via
  `parallelly`'s `rscript_envs`: that is implemented as
  `Rscript -e 'Sys.setenv(...)'`, and glibc parses `LD_LIBRARY_PATH` once at
  process startup, so setting it from inside R has no effect on later `dlopen()`.
  Verified both ways on a real host.

# clusters 0.0.23

## New features

* Core reservations. `plan_psock_min()` sized every cluster from
  `parallelly::freeCores()`, which reads a *trailing* load average (5 minutes by
  default). Two clusters built inside that window both saw the same idle cores
  and both claimed them, because the load created by the first had not yet
  reached the average the second read. Callers worked around it by staggering
  builds by more than the averaging window and hand-tuning the number of
  concurrent jobs against the size of the fleet.
  A small file-backed ledger now records what each build actually took
  (`reserveCores()`), and allocation subtracts live reservations from the
  measured free cores (`freeCoresLessReserved()`). Reservations are keyed by id,
  so one process may hold several clusters and release them independently; they
  are released when the cluster object is collected or R exits, and any entry
  whose owning process is gone is dropped on the next read, so a killed master
  cannot leak one. Disable with `options(clusters.useReservations = FALSE)`;
  point concurrent masters on different machines at one shared file with
  `options(clusters.reservationsPath = )`.

* `verifyClusterHosts()` checks, before the real cluster is built, that every
  host can actually run a worker: matching R major.minor, matching versions of
  the packages the worker must load, matching GDAL, and -- the one that
  previously surfaced only as a worker dying mid-run -- that those packages
  *load* rather than merely being present. Missing system libraries
  (`libtbb.so.12` for RcppParallel, a mismatched `libgdal.so.NN` for sf/terra)
  are caught here. All offending hosts are reported at once. Set
  `options(clusters.onBadHost = "drop")` to continue without them instead of
  erroring.

## Bug fixes

* The GDAL parity check in `plan_psock_min()` could never fire. It read
  `stopifnot(length(unique(sf::sf_extSoftVersion()["GDAL"], GDALversions)) == 1)`
  -- `unique()`'s second argument is `incomparables`, not a second vector to
  compare against, so this asked whether a length-1 vector has one unique value.
  Always true. Replaced by a real cross-host comparison in
  `verifyClusterHosts()`.

* `plan_psock_min()` no longer syncs the project library with `rsync --update`.
  That flag skips files that are *newer on the receiver*, so a downgrade on the
  master never propagated and a stale-but-newer copy on a worker won -- version
  drift by construction, on exactly the packages the run depends on. The master
  is now authoritative (`--delete` within the synced package directories), and a
  failed rsync raises rather than being ignored.
