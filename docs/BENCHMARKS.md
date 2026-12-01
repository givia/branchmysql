# Benchmarks

`go run ./bench` builds one database per scenario, starts the proxy in-process
and runs each query through it from the **deepest branch**. The full table, with
all 4 queries × 4 plans × 13 scenarios, is in
[bench/results/results.md](../bench/results/results.md).

* **Setup.** One desktop machine, MySQL 8.4 in Docker (512 MB buffer pool, data
  cached), client, proxy and MySQL all on localhost. History is generated
  directly in the physical tables, in the same layout the proxy writes, then
  branches are forked through the proxy.
* **Metrics.** *ms* is the median wall time through the proxy, round trip
  included. *rows read* is the sum of InnoDB `Handler_read_*` for one execution.
  It doesn't depend on the machine and is the number to compare.
* **Correctness check.** For every query, all plans must return the same rows,
  or the benchmark aborts. They agreed in every scenario. Queries over 30 s
  (`max_execution_time`) are recorded as timeouts.
* **Plans.** `latest+point` is the default: `latest` plus the index-dive plan
  for full-PK equality. `latest`, `notexists` and `window` are the general
  plans (see ARCHITECTURE.md §3).
* **Queries.** `pk-hot`: `WHERE id = 42`, where row 42 has *H* versions in every
  layer. `pk-cold`: `WHERE id = 777`, a row inherited unchanged from the root.
  `selective-idx`: `WHERE city = 'rare'` (3 rows, secondary index). `count-all`:
  `COUNT(*)`.

## Point lookups do not depend on history, size or modifications

`pk-hot`, default plan (`latest+point`):

| scenario | physical rows | versions of row 42 in the chain | ms | rows read |
|---|---|---|---|---|
| size-10k / 100k / 1M (4 layers, H = 1k) | 18k / 108k / 1.0M | 4k | 0.28 / 0.31 / 0.31 | 11 / 11 / 11 |
| history 0 / 10k / 100k (4 layers) | 104k / 144k / 504k | 0 / 40k / 400k | 0.27 / 0.30 / 0.38 | 8 / 11 / 11 |
| **spec: 3 layers × 1M updates of one row** | **3.1M** | **3M** | **0.33** | **9** |
| depth 1 / 4 / 8 (H = 1k) | | | 0.23 / 0.33 / 0.48 | 7 / 13 / 21 |

This answers the spec's example directly: with three layers and a million
updates per layer, a primary-key read touches **9 rows**, not 3 million. Cost
grows only with depth (about 2 index reads per level).

The general plans, used when the query does not fix the whole PK, are linear
in the number of versions of that key:

| pk-hot | latest | window | notexists |
|---|---|---|---|
| H = 1k (4k versions) | 4.4 ms / 8k reads | 3.5 ms / 4k | 26 ms / 12k |
| H = 100k (400k versions) | 502 ms / 904k | 495 ms / 572k | timeout |
| spec (3M versions) | 3.6 s / 6.1M | 3.8 s / 3.2M | timeout |

## Selective secondary-index predicates

`WHERE city = 'rare'` (3 matching rows):

| scenario | latest(+point) | notexists | window |
|---|---|---|---|
| size 10k / 100k / 1M | 0.37–0.39 ms, 19 reads | 0.28–0.31 ms, 22 reads | 20 ms / 236 ms / (not run, 1M) |
| history 100k | 0.44 ms, 19 | 0.30 ms, 22 | 1046 ms, 572k |
| spec (3.1M physical rows) | 0.39 ms, 15 | 0.30 ms, 18 | 6029 ms, 3.2M |
| depth 1 / 4 / 8 | 0.23 / 0.53 / 1.22 ms (11 / 23 / 39 reads) | 0.23 / 0.34 / 0.49 ms | 232–264 ms |

`latest` and `notexists` merge into the outer query and use the
`(branch_id, city, …)` index once per level, so their cost depends on the
number of matching versions and on depth, not on table size. `window` can't
take the predicate inside the window function, so it always scans the whole
chain. That is why `window` isn't the default.

## Full scans

`COUNT(*)`: every plan is linear in physical rows. `window` reads the fewest
rows; `latest` does 1 + depth index reads per version.

| scenario | physical rows | latest | notexists | window |
|---|---|---|---|---|
| size-100k | 108k | 266 ms / 516k | 206 ms / 624k | 183 ms / 276k |
| size-1M | 1.0M | 2.99 s / 5.0M | 2.39 s / 6.0M | (not run) |
| depth-8 | 118k | 615 ms / 1.0M | 457 ms / 1.2M | 205 ms / 286k |
| spec | 3.1M | 3.7 s / 6.4M | 3.3 s / 9.5M | 3.9 s / 3.3M |

The number of modified records per layer (0 / 10k / 50k) changes only how many
physical rows exist. Costs follow the physical row count, as above.

## What was learned (the measurements changed the design)

1. **Ascending `revision` made `NOT EXISTS` quadratic.** MySQL's antijoin reads
   a key's versions oldest first, so with 4k versions of one key a point read
   took 511k rows. The schema transformation now uses
   `PRIMARY KEY (branch_id, pk, revision DESC)`.
2. **`ORDER BY revision DESC LIMIT 1` in a correlated subquery is sorted, not
   read from the index.** MySQL picked "Sort, limit input to 1 row per chunk"
   (1M reads for 1k candidates). `ORDER BY branch_id, pk, revision DESC`, the
   full index prefix, gives one index read (4k reads). The `latest` and point
   plans use that form.
3. **`notexists` is still unstable.** It sometimes picks a quadratic plan
   (history-10k: 50M reads, 5.4 s; modified-0: 511k reads where similar
   scenarios need 12k), depending on optimizer statistics. It stays a comparison
   plan only.
4. **The general plans grew with a hot key's history.** Range or non-PK
   queries that touch a row with many versions probed every version. Fixed
   with `superseded_at` (below): superseded versions are filtered before any
   probe. They are still read from the index, so the cost stays linear, with
   a much smaller constant.

## `superseded_at` (history scenarios, before → after)

Measured with `go run ./bench -only history` (full table:
`bench/results/history-superseded.md`); median ms / rows read.

| scenario | query | latest | notexists | window |
|---|---|---|---|---|
| history-10k | pk-hot | 42.6 → 8.5 ms (80k → 40k) | 5365 → 18.5 ms (50M → 82k) | 37.0 → 7.9 ms |
| history-100k | pk-hot | 502 → 88 ms (904k → 504k) | timeout → 143 ms | 495 → 83 ms |
| history-100k | selective-idx | 0.44 → 0.45 ms | 0.30 → 0.34 ms | 1046 → 302 ms |
| history-100k | count-all | 770 → 370 ms | 666 → 363 ms | 644 → 267 ms |

Point lookups (`latest+point`) were already independent of history and are
unchanged. Publication pays one extra `UPDATE … JOIN` per written table per
commit (an index range on `(branch_id, revision)` plus a PK lookup per key).
