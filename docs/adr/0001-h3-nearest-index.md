# ADR 0001: In-process H3 index for nearest-vehicle queries

Status: accepted (milestone 1). Revised on 2026-11-16: exact stopping bound, `(Epoch, Seq)`
ordering, tombstones.

## Context

Milestone 1 needs a single-process index that takes vehicle position updates and answers
"k nearest vehicles within radius R" queries. The target is p99 < 5 ms for k = 10 at
20,000 vehicles updating at 1 Hz. Sharding and hot-cell splitting come in milestone 4 and
are out of scope here.

## Decision

### Data structure

`internal/geo.Index` keeps three maps behind one `sync.RWMutex`:

- `cells`: H3 cell → slice of the positions in that cell
- `byID`: vehicle ID → which cell and which slot in that cell's slice
- `gone`: vehicle ID → ordering key of a removed vehicle (tombstone)

Positions live in the cell slices so that a query scans contiguous memory and never
hashes a vehicle ID. When a vehicle leaves a cell, the last position in that slice is
moved into the freed slot and the moved vehicle's `byID` entry is rewritten. The
invariants are:

- every `byID` entry points at the slot that holds that vehicle
- every stored position sits in the cell that `LatLngToCell` gives for it
- no empty slice is kept
- no ID is both live and tombstoned

`checkIndex` in the tests verifies all four after churn, concurrent access and invalid
input. The resolution is fixed per index and passed to `New`. Resolution 9 is the one to
use (see Consequences).

### Ordering: `(Epoch, Seq)`, not time

Before this revision, updates were ordered by `Position.Time`, the device's clock. That
had three faults:

- A device whose clock jumped forward blocked its own later updates until real time
  caught up.
- A device whose clock went backwards was never accepted again.
- Two different positions with the same timestamp could not be told apart.

No sequence contract existed anywhere in the repository before this decision. There is
no `.proto` and no other service yet, so this ADR defines it.

An update is accepted only if its key `(Epoch, Seq)` is lexicographically greater than
the stored key. `Update` and `Apply` share the same code path (`put`).

| Situation | Behaviour |
| --- | --- |
| Device clock jumps forward or backward | No effect. `Time` is carried in `Position` and returned in `Match`, but the index never reads it |
| Same `(Epoch, Seq)` arrives again | Rejected (`false`). Redelivery is idempotent. The first copy wins, even if a buggy producer sent different coordinates under the same key |
| Older key arrives late | Rejected |
| Device restarts and `Seq` starts again from 0 | Accepted only if `Epoch` went up. If the producer resets `Seq` without raising `Epoch`, the device's updates are rejected until `Seq` passes its old value. This is a producer contract violation that the index cannot detect |

The index only compares keys. Who assigns `Epoch` (a boot counter on the device, or a
session number issued by ingest) is part of the milestone 2 wire contract and is not
implemented here. No distributed epoch mechanism exists.

### Remove and late messages

`Remove(id)` stores the removed vehicle's last key in `gone`. An update for a tombstoned
ID must carry a strictly greater key to re-add the vehicle, and re-adding deletes the
tombstone. This closes the case where a position sent before the removal arrives after
it and silently brings the vehicle back.

Tombstones are never expired. Memory grows by one map entry (the ID string plus two
`uint64`) per distinct removed ID that never comes back. `BenchmarkTombstones` measured
200–256 B of heap kept per removed vehicle, including the benchmark's own input (see
BENCHMARKS.md). For a stable fleet that is bounded by the fleet size. With unbounded ID
churn it is a leak. Expiring tombstones by age is ruled out because it would let a late
message bring the vehicle back. The safe rule, per-producer epoch fencing, is described
in ADR 0002 and is not implemented.

### Batched updates

`Apply` takes a slice of positions and follows the same rules as `Update`. It computes
H3 cells outside the lock and takes the write lock once per 256 positions
(`batchMax`). At ~0.3 µs per position, that caps a single lock hold at roughly 80 µs.
That figure is estimated from the per-update cost, not measured. One lock for a whole
10k batch would hold it for ~3 ms and stall every query behind it. Invalid coordinates
are counted and skipped, so one bad message does not drop its batch.
`TestApplyMatchesUpdate` feeds the same stream through `Update` and through `Apply` in
random batch sizes and compares the counts, the live positions and the tombstones. The
stream includes duplicates, out-of-order and invalid positions, epoch changes and
interleaved removals.

### Query: exact k-nearest

`Nearest` scans H3 grid rings outward from the query's cell and keeps the k closest
vehicles in a size-k max-heap. The result is exact: it returns the same set as a linear
scan of all vehicles, under the assumptions listed below.

**Stopping rule.** After ring `r` has been scanned, every unscanned vehicle lies outside
`D_r`, the union of the cells at grid distance ≤ r. The search stops when a lower bound
`L` on the distance from the query point `q` to anything outside `D_r` exceeds the
current k-th distance, or the radius if fewer than k vehicles have been found.

**The bound.**

1. The shortest path on the sphere from `q` (inside `D_r`) to a point outside `D_r`
   crosses the boundary of `D_r`. So the distance to any outside point is at least the
   distance from `q` to that boundary.
2. A boundary edge separates a cell in `D_r` from a cell outside it. A neighbour of a
   cell at grid distance `d` is at distance `d − 1`, `d` or `d + 1`, so the outside cell
   is at distance exactly `r + 1`. Every boundary edge is therefore an edge of a cell in
   ring `r + 1`.
3. `L` = the minimum distance from `q` to all edges of all cells in ring `r + 1`. That is a
   minimum over a superset of the boundary edges, so `L` ≤ the distance to the boundary.
   The extra edges (between ring-`r+1` cells, and their outer edges) are not closer than
   the boundary, so `L` is also tight.
4. Ring `r + 1` is needed for the next iteration anyway, so computing `L` from it costs
   no extra `GridRing` call.

The distance from `q` to an edge is computed on unit vectors. It is the distance to the
edge's great circle if the perpendicular foot lies on the edge, and the distance to the
nearer endpoint otherwise. Edges are compared by squared chord length, which increases
with angle, so there is no trigonometry per edge. The smallest chord is converted to
metres once.

**Assumptions.**

- *A1: every point lies inside the boundary polygon of the cell it is assigned to.* The
  polygon is `Cell.Boundary()`, the cell is `LatLngToCell`. This was checked on 2.4
  million points across 12 resolutions, half of them near pentagons, with an exact
  point-in-polygon test (gnomonic projection centred on the point). There were zero
  violations. An earlier check that assumed convex cells reported false violations,
  because odd-resolution cells that cross an icosahedron edge get extra vertices and
  are not convex.
- *A2: every boundary segment is a great-circle arc.* H3 cell edges are straight lines in
  a gnomonic projection, and a gnomonic projection maps great circles to straight
  lines. Cells that cross an icosahedron edge get extra vertices, and each segment
  between vertices is still an arc.
- *A3: `GridRing(n)` returns exactly the cells at grid distance `n`.* h3-go's fast path
  fails near pentagons, and the library then falls back to a breadth-first traversal.

A 1 mm margin (`boundMargin`) is subtracted from `L` to absorb floating-point error.
The error of the edge distance itself is around 10⁻⁸ m. `TestRingBoundIsLowerBound`
tests the claim the code relies on directly: for random query points (global, near
pentagons, along the 30 icosahedron edges) at resolutions 0–15, no sampled point
outside `D_r` is closer than `L`.

**Trigger.** Computing `L` costs one `Boundary()` call per ring cell, so it is only done
when a cheap estimate says the search might stop: `(1.5·(r+1) − 2)·e·0.9 ≥ need`, where
`e` is the shortest edge of the query cell. The estimate only affects speed. If it is
too low, `L` is computed a ring later. If it is too high, `L` is computed and rejects
the stop. It never decides the result.

**Radius and ties.** A vehicle is included if its returned `Dist` ≤ `radius`.
Candidates are compared by their haversine term, which increases with distance. A
relative band of 10⁻⁹ around the radius is checked in metres, so the inclusion
decision matches the reported `Dist` exactly. Results are ordered by distance, then by
`ID`. Equal distance means an equal haversine term, which holds for vehicles at
identical coordinates. When k cuts through a group of equal distances, the smallest IDs
are kept.

### Superseded: heuristic stopping bound (before this revision)

The first version stopped after ring `r` once `bound(r) = (1.5·(r+1) − 2)·e` reached the
k-th distance. Here `e` was the shortest edge of the query cell times 0.9. The formula
comes from a flat, regular hex grid. The 0.9 factor was a guess meant to cover H3's
size variation. Measured against the exact `L`:

- At resolutions 1, 4, 6, 8, 10, 12 and 14, the estimate is higher than `L` in
  0.08–0.4% of checks, by up to 7% (3000 query points per resolution, disk radius 0–4). The
  cases the regression test can build are near pentagons.
- In those places the old search could stop while a closer vehicle sat just outside the
  scanned disk.
- `TestNearestWhereHeuristicFails` builds such cases: one vehicle 1 m outside the disk,
  one inside it between `L` and the estimate. It checks that the correct one is
  returned. With the old stopping rule restored, that test fails.
- The random brute-force tests never caught the problem, because random positions
  rarely land in the gap.
- Without the 0.9 factor, `TestNearestGlobal` fails too. The factor was load-bearing
  and arbitrary.

## Verification

- **Reference independence.** The reference used in tests (`refDist` in `ref_test.go`)
  computes distances with 3D vectors and `atan2`. It shares no code with the haversine
  path in `index.go`. `expectNearest` compares results with a tolerance of
  1 mm + 10⁻⁸·d: an item within that tolerance of the radius or of the k-th distance
  may go either way, everything else must match.
- **Scenarios.** Ten regional cases (including the equator, both poles and the
  antimeridian), the poles directly, all 12 pentagons at four resolutions, all 30
  icosahedron edges, uniformly global data, every resolution 0–15, vehicles exactly on
  and 10⁻⁹° beside cell boundaries, k from 1 to 100000, ties, the radius edge
  (`radius == Dist` and the next float below), churn with removals, ordering,
  remove-then-late-message, invalid input (out of range, NaN, ±Inf) and concurrent
  `Update`/`Apply`/`Remove`/`Nearest` under `-race`. `FuzzNearest` adds a seeded fuzz
  target. Plain `go test` runs only its five seed inputs.
- **Mutation checks.** Each of these was injected into a scratch copy and caught by at
  least one test:
  - ID tie order reversed
  - bound inflated by 3% or 20%
  - radius band not checked in metres
  - tombstone not written
  - swap-remove fix-up dropped
  - epoch ignored
  - invalid positions not skipped by `Apply`
  - the old heuristic used as the stopping rule
- **Not caught, by design.** Computing `L` from ring `r` instead of `r + 1`. That gives
  a weaker but still valid bound and changes only speed.

## Consequences

- **The exact bound costs time.** Measured on Linux, 4 CPUs, res 9, 20k vehicles: the
  mean went from 6.1 µs to 23.8–24.0 µs and p99 from 14.3–14.6 µs to 39.9–41.0 µs. An
  empty area at res 10 with a 20 km radius went from 1.92 ms to 2.98–3.0 ms. Hot-cell
  queries changed by 2–6%, because there the time goes into scanning candidates. Sparse
  and empty areas pay the most, because the bound needs `Boundary()` for every cell of
  the next ring. All of these are below the 5 ms target, but not by much in the worst
  cases: 3.0 ms for the empty res-10 query, and a p99 of 3.54–3.74 ms for the densest
  hot cell (100k vehicles in a 0.002° box, README).
- **Writers and readers share one lock.** Writers alone are not a problem: on Linux with
  4 CPUs, 1–16 writers reach 2.5M–3.5M updates/s, more than 100× the target. Under
  unthrottled read load on the same 4 CPUs, 4 readers leave one `Update` writer
  10.9k–11k updates/s and 16 readers leave it 5.6k, below the 20k target. Ingest has to
  batch through `Apply` or run on a node where readers do not take every core.
- **Hot-cell ingest must use `Apply`.** With 20k vehicles in a 0.002° box and one
  goroutine querying back to back, calling `Update` once per position let only a few
  thousand of the 20k updates/s through in most runs. Every call waits for the query in
  progress (~0.7 ms). With `Apply` on each 1 ms tick's worth of positions, all 20k/s
  went through (`BenchmarkHotCellUnderIngest`).
- **Cost still grows linearly with local density.** At least the cells up to ring 1 are
  scanned, and every vehicle in them is visited. 100k vehicles in a 0.002° box is the
  limit of this design. That density does not occur physically, but faulty devices all
  reporting the same coordinate could produce it. Hot-cell splitting (milestone 4) is the
  planned answer.
- **Empty areas scale with the square of the radius.** When nothing is in range, the scan
  only stops at the radius. The cell count grows with its square, and at resolution 10
  a 20 km query is the most expensive case measured.
- **Availability is not modelled.** There is no free/busy flag, so queries return every
  vehicle. That filter has to be added before the query is useful for dispatch.
- **Resolution 9 stays the default, but is no longer the fastest at base load.** With
  the exact bound, res 8 has the lower mean and p99 (20.2–20.5 µs and 33.8–35.8 µs
  against 23.8–24.0 µs and 39.9–41.0 µs). Res 10 is slower in both and costs 2–4× more
  than res 9 in an empty area. Hot cells were not measured at res 8, where each cell
  holds about 7× more vehicles. The resolution is chosen again with hot-cell splitting
  in milestone 4.
