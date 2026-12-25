# Benchmarks

Measured results only. The in-process index benchmarks of milestone 1 are in the README.

## Milestone 2: ingest over JetStream

### Setup

- Host: AMD Ryzen 7 5700X, Windows 11, Docker Desktop (WSL 2 VM with 12 CPUs and
  7.2 GB).
- `deploy/compose.yaml`. The system under test gets 4 CPUs in total: NATS 2.15.4 (2 CPUs,
  3 GB) and ingest (2 CPUs, 2 GB). The simulator and OSRM are the load generator and
  have no limit.
- Simulated vehicles drive OSRM routes in central Istanbul (40.97–41.10 N,
  28.90–29.10 E) and report once per second. Ingest index at H3 res 9.
- `bash deploy/load.sh steady|sustained|faults|resilience` starts a fresh stack (empty
  stream) for each scenario. It waits 30 s, then `cmd/loadreport` measures one window by
  scraping `/metrics` of ingest and sim at the start and the end, and polling them and
  NATS `/varz` every second in between.
- Latency is read from histograms with buckets growing ×1.1, interpolated inside the
  bucket, so a percentile can be off by up to 10%. "Producer → applied" uses the
  simulator's timestamp, and "stored → applied" uses JetStream's storage timestamp. All
  containers share one clock.
- CPU is the process's `process_cpu_seconds_total` over the window, or the mean of
  NATS `/varz` samples. RAM is peak RSS.

### Throughput and latency

| Vehicles | Window | Sent/s | Applied/s | Producer → applied p50 / p95 / p99 / p99.9 | Stored → applied p50 / p99 / p99.9 |
| --- | --- | --- | --- | --- | --- |
| 1,000 | 120 s | 1,000 | 1,000 | 0.43 / 0.50 / 0.56 / 0.85 ms | 0.25 / 0.37 / 0.59 ms |
| 5,000 | 120 s | 5,000 | 5,000 | 0.61 / 0.76 / 0.97 / 16.3 ms | 0.36 / 0.66 / 2.19 ms |
| 20,000 | 120 s | 20,000 | 20,001 | 1.42 / 2.03 / 2.78 / 46.7 ms | 0.87 / 1.83 / 14.1 ms |
| 20,000 | 600 s | 20,000 | 20,000 | 1.40 / 2.02 / 2.67 / 34.6 ms | 0.86 / 1.75 / 8.05 ms |

In every run, publish errors, skipped positions, redeliveries, dead letters and ack
errors were 0, and every vehicle was in the index. At the end of the 600 s run the
stream had stored 12,597,458 messages, and the consumer's ack floor was 12,597,458 with
nothing pending.

From p99 to p99.9 the latency jumps by about 15×. Less than a third of the p99.9 is
spent after JetStream stores the message, so most of the tail is on the way from the
simulator into the stream: the simulator's publish goroutine, its GC (600+ MB heap), or
the NATS write path. This was not narrowed down further.

### Consumer lag and resources

| Vehicles | Lag mean / max | Ack pending mean / max | Batch mean | Batch p99 | Ingest CPU / RSS | NATS CPU mean / RSS | Sim CPU / RSS |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1,000 | 0 / 0 | 0 / 0 | 4.7 | 0.07 ms | 0.05 cores / 18 MB | 0.13 cores / 37 MB | 0.08 / 59 MB |
| 5,000 | 0 / 0 | 0 / 0 | 19.9 | 0.08 ms | 0.07 / 20 MB | 0.20 / 83 MB | 0.09 / 183 MB |
| 20,000 | 0 / 0 | 0 / 0 | 22.3 | 0.14 ms | 0.19 / 30 MB | 0.60 / 317 MB | 0.26 / 654 MB |
| 20,000, 600 s | 0 / 15 | 52 / 133 | 22.4 | 0.14 ms | 0.19 / 34 MB | 0.60 / 304 MB | 0.27 / 671 MB |

At 20,000 positions/s the system under test used about 0.8 of its 4 cores. The maximum
throughput was not measured. NATS memory grows with the load. The 30 s Msg-Id
deduplication window holds about 600k IDs at this rate, but how much of the 300 MB that
accounts for was not measured.

### Faults at 20,000 vehicles

With `-faults 0.01`, 1% of positions were followed by an extra copy (120 s window):

| Injected | Count | Ingest result |
| --- | --- | --- |
| duplicate (same key, new Msg-Id) | 7,940 | `rejected{stale}` |
| stale (older seq, sent after the newer one) | 8,069 | `rejected{stale}` |
| invalid latitude 91 | 7,958 | `rejected{coords}` = 7,958, dead letters 7,957 |

Stale rejections were 16,012, against 16,009 duplicates and stale copies injected. The
difference of 3, and the one dead letter short, come from the window edges: the two
processes are scraped one after the other. The exact one-to-one match is verified in
`TestFaults`. Valid positions applied stayed at 20,000/s, the batch p99 rose to 0.54 ms
(one synchronous DLQ publish per invalid message), and the producer → applied p99 rose
to 3.08 ms.

### Resilience at 20,000 vehicles

One run, in order, on one stack:

| Event | Result |
| --- | --- |
| Ingest graceful restart | Index back to 20,000 vehicles with lag 0 after 1 s |
| Ingest `SIGKILL`, 5 s down | 84 messages were delivered and not acked at the kill. All 84 were redelivered (`retried` = 84). 29 were rejected as stale. 55 reached the empty new index before newer positions of the same vehicles. Index back to 20,000 with lag 0, 3 s after start |
| NATS restart | Lag 0 and 20,000 vehicles at the first check after NATS was healthy again. The simulator had 12 publish errors and skipped 21,440 scheduled positions (about one second of the fleet's output) while NATS was down |
| Accounting after stopping the simulator | sim sent 1,923,236 and acked 1,923,236. Stream last sequence 1,923,236. Consumer ack floor 1,923,236, pending 0, ack pending 0 |
| Simulator restart | Epoch 1 → 2. Every vehicle of a 1,000-vehicle sample held epoch 2. 20,000 vehicles in the index |

Everything JetStream stored was applied or rejected by ingest and acked. Positions
produced while NATS was down were not stored. The simulator counted them as errors or
skips, and they are lost at the producer.

The first version of this script read the counters too early: before AckWait (30 s) had
passed after the kill and after the NATS restart. It showed `retried 0` and 45
messages still ack-pending. Those messages were redelivered later. The script now waits
40 s; the table above is from the corrected run.

### Tombstones

No message in the M2 contract removes a vehicle, so no tombstones occur in these runs.
`BenchmarkTombstones` (Linux container, 4 CPUs) adds n vehicles, removes all of them,
and measures the heap:

| n | Heap per live vehicle | Heap per removed vehicle | Stale update after remove |
| --- | --- | --- | --- |
| 20,000 | 261–265 B | 236–240 B | 240–244 ns |
| 100,000 | 253 B | 199–200 B | 254–276 ns |
| 1,000,000 | 262 B | 256 B | 375–378 ns |

Both columns include the benchmark's own input slice (about 80 B per position). Removing
a vehicle frees little: the tombstone keeps the ID and key, and Go maps do not shrink
after deletes. The cost grows with the number of distinct IDs ever removed, not with the
fleet size.

### Index benchmarks after the change

`geo.Valid` was split out of the index. Linux container, 4 CPUs, 3 × 2 s: `Update` res 9
315–323 ns, `Apply` batch 256 315–320 ns per position, `Nearest` res 9 mean 24.2–24.6 µs,
p99 43–44 µs. Milestone 1 measured 309–313 ns, 304–325 ns, 23.8–24.0 µs and 39.9–41 µs.
The means are within 3%. The p99 is 5–10% higher. This was not investigated further.

## Milestone 3: WebSocket gateway

### Setup

- Same host and stack as milestone 2, plus the gateway container (4 CPUs, 2 GB) and the
  load client `cmd/wsload` in its own container without limits. 20,000 simulated
  vehicles at one position per second throughout.
- `bash deploy/load.sh ws-1k|ws-10k|ws-10k-flush|ws-slow|ws-restart|ws-ha` starts a fresh
  stack per scenario, waits 30 s, ramps the clients up, waits 20 s and measures a window.
- Viewports: street 0.004° × 0.005° (about 440 × 420 m), district 0.03° × 0.04°, city
  the whole region. Placed at random in the region, or with `-overlap` all centred on
  Eminönü (41.0082, 28.9784).
- Checks on every client: `seq` without gaps, every position inside the client's box, no
  malformed message. One client in 20 also checks increasing `(epoch, vseq)` per vehicle.
- Client latencies are exact to 10 µs (fixed buckets). Positions in the first 3 s after a
  `subscribed` are not timed, since snapshot positions carry their original timestamp.
  Gateway stage latencies come from its histograms (buckets ×1.1). All containers share
  one clock.
- CPU and memory: the gateway's own `process_cpu_seconds_total` and RSS, and `docker
  stats` samples for every container.
- CPU budget: the gateway had 4 CPUs of its own, and NATS (2 CPUs) and ingest (2 CPUs)
  ran in their own containers, so the system under test is larger than the gateway's 4
  CPUs. In the 1k run the `docker stats` means were gateway 2.28, NATS 0.90 and ingest
  0.21 cores, 3.39 together, plus 0.29 for the simulator. In the 10k street run they were
  3.48, 0.84 and 0.18, 4.50 together.
- The load client shares the host. In the runs of the results table wsload's `docker
  stats` mean was 2.6–5.2 cores, and 0.37 in the 10k one-point run.
- Each M3 scenario was run once. The numbers below are from single runs, not ranges.

### Results

Measured with the load-adaptive write interval (`-flush-max 150ms`), the membership record
and `GOMEMLIMIT=1700MiB`, all described in ADR 0003. Windows are 120 s, and 60 s for the
80/19/1 mix at 10,000 clients.

| Scenario | Clients | Vehicle events delivered/s | e2e producer → client p50 / p95 / p99 / p99.9 | Gateway CPU (of 4) | Gateway RSS | Positions applied/s |
| --- | --- | --- | --- | --- | --- | --- |
| 1k, 80 % street, 19 % district, 1 % city | 1,000 | 418,971 | 3.4 / 5.7 / 9.9 / 42.5 ms | 2.31 | 156 MB | 20,001 |
| 1k, same mix, all centred on one point | 1,000 | 362,844 | 3.3 / 5.7 / 12.3 / 43.0 ms | 1.98 | 153 MB | 20,000 |
| 10k street | 10,000 | 160,476 | 23.1 / 84.0 / 118.1 / 156.7 ms | 3.50 | 764 MB | 20,004 |
| 10k street, all on one point | 10,000 | 2,980 | 46.6 / 85.1 / 115.0 / 138.0 ms | 0.55 | 729 MB | 19,990 |
| 10k, 95 % street, 5 % district | 10,000 | 784,258 | 40.5 / 116.4 / 155.3 / 199.5 ms | 2.81 | 851 MB | 20,002 |
| 10k, 80/19/1 mix | 10,000 | 2,232,970 | over 10 s | 3.07 | 1,264 MB | 9,865 |

In every run: 0 sequence gaps, 0 positions outside a viewport, 0 order violations, 0
malformed messages and 0 disconnects. No position was dropped inside a window.

- 10,000 clients with street viewports, or with the 95/5 mix, keep up with the 20,000
  positions/s stream, and p99 stays below the 250 ms target. The street run used 3.50 of
  the gateway's 4 cores, so little is left at this load.
- The 80/19/1 mix at 10,000 clients still does not work. The gateway applied 9,865 of
  20,000 positions/s and ran tens of seconds behind the stream (stored → gateway p50
  32.5 s), and that delay has no upper bound while the load lasts. Delivering everything
  would take about 4 million events/s, ten times the 1k run. The gateway delivered 2.2
  million. It stayed below its memory limit, kept answering its metrics endpoint and lost
  no client. 13,691 positions were dropped before the window, while clients were connecting.
- 50,000 clients were not run.

### Two gateways, one restarted

`bash deploy/load.sh ws-ha`: 10,000 street clients connect through HAProxy to two gateways,
5,000 on each. 60 s into the run one gateway is restarted. Each gateway has its own 4 CPUs
and 2 GB, and HAProxy has no limit (mean 2.6 cores). 90 s windows that include the restart.
The client's reconnect policy is the one described under the single-gateway restart below.

| How | Gateway unavailable | Clients disconnected | Failed dials | Back and subscribed | Disconnect → subscribed p50 / p95 / p99 / max | e2e p50 / p95 / p99 / p99.9 |
| --- | --- | --- | --- | --- | --- | --- |
| `docker compose restart` | 4.8 s | 5,000 | 0 | 5,000 | 1.34 / 1.70 / 1.85 / 2.09 s | 60.4 / 149.9 / 412.1 / 1,040.3 ms |
| `docker compose kill` + `start` | 4.7 s | 5,000 | 0 | 5,000 | 1.15 / 1.70 / 1.83 / 2.00 s | 63.2 / 156.5 / 555.2 / 1,255.4 ms |

- The 5 s reconnect target is met with two gateways: the clients of the stopped gateway move
  to the other one and do not wait for the restart.
- The e2e p99 of these windows is above 250 ms. The window contains the 5,000
  reconnects; it was not split into the time before, during and after them.
- No sequence gaps, no positions outside a viewport, no order violations. Positions
  published between a client's disconnect and its new subscription are not replayed. The
  client gets a new snapshot.
- HAProxy is a single instance. Its own failure was not tested.

### Before the adaptive write interval

Results of the previous version: fixed write interval, separate membership maps, no
`GOMEMLIMIT`. They are kept as the baseline for the table above.

| Scenario | Clients | Vehicle events delivered/s | e2e producer → client p50 / p95 / p99 / p99.9 | Gateway CPU (of 4) | Gateway RSS | Positions applied/s |
| --- | --- | --- | --- | --- | --- | --- |
| 1k, 80 % street, 19 % district, 1 % city | 1,000 | 418,864 | 5.3 / 11.6 / 21.0 / 57.8 ms | 3.12 | 261 MB | 20,002 |
| 1k, same mix, all centred on one point | 1,000 | 362,833 | 4.6 / 9.4 / 16.0 / 68.3 ms | 2.69 | 222 MB | 20,000 |
| 10k street | 10,000 | 114,121 | over 10 s | 3.87 | 1,243 MB | 14,166 |
| 10k street, all on one point | 10,000 | 3,145 | 53.7 / 106.9 / 168.3 / 190.9 ms | 0.63 | 793 MB | 20,001 |
| 10k, 95 % street, 5 % district | 10,000 | 325,648 | over 10 s | 3.86 | 1,333 MB | 8,348 |
| 10k, 80/19/1 mix | 10,000 | 6,703 | over 10 s | unknown: metrics endpoint stopped answering | Docker 2,048 MB (limit); gateway metric 2,108 MB | unknown |
| 10k street, `-flush 100ms` | 10,000 | 123,190 | over 10 s | 3.88 | 1,244 MB | 15,318 |
| 10k, 95/5 mix, `-flush 100ms` | 10,000 | 311,492 | over 10 s | 3.87 | 1,364 MB | 8,424 |
| 10k, 80/19/1 mix, `-flush 100ms` | 10,000 | 1,967 | over 10 s | unknown | Docker 2,048 MB (limit); gateway metric 2,110 MB | unknown |

In every run: 0 sequence gaps, 0 positions outside a viewport, 0 order violations, 0
malformed messages. In the runs where gateway metrics were available, client and gateway
counts of delivered events agree within 1 % (the gateway's count includes `left` events).

Gateway RSS comes from the gateway's `process_resident_memory_bytes`, divided by 10⁶. For
the two 80/19/1 runs the table also shows the `mem_mb_max` that `docker stats` reported
for the container, because there the two differ: Docker reported 2,048 MB, the 2 GB
container limit, while the gateway's metric peaked at 2,108 and 2,110 MB. The two
sources were not reconciled.

- 1,000 clients worked. At 420,000 vehicle events/s the gateway kept up with the
  stream, p99 from producer to client was 21 ms, and the 250 ms target held with margin.
  Stages at 1k: publish → stored p99 4 ms, stored → gateway p99 13 ms, gateway queue
  p99 5.03 ms.
- 10,000 clients did not work with the gateway on 4 CPUs, except when they all watched the
  same place.
  With spread street viewports the gateway applied 14,000–15,000 of 20,000 positions/s,
  fell behind the stream by tens of seconds and stayed behind.
- With the 80/19/1 mix at 10k clients the gateway reached its 2 GB memory limit and
  stopped answering its metrics endpoint. 7,535 clients were disconnected during the
  60.5 s window. wsload read the cause counts later, when it printed the report, and by
  then they covered 7,919 disconnects: 7,211 closes with code 1001, 699 read errors and
  9 closes with code 1000. The gateway sends 1001 both for a missed pong and for
  shutdown, and wsload records only the code, so these numbers do not say how many were
  ping timeouts. The container was not OOM-killed. The queue limit is per client (4096
  vehicles), so 10,000 clients had no overall memory bound. The current version has two
  (ADR 0003, "Total memory").
- `-flush 100ms` changed little: a street client gets about 12 events/s, so it was
  already near one event per write. The profile below shows where the time goes; what
  remains per connection at 10k clients beyond the writes was not isolated.
- On one point, 10,000 clients share very few vehicles (3,145 events/s in total), so the
  gateway is nearly idle, but every position fans out to 10,000 queues at once. That is
  the likely source of the 50–190 ms; this run was not profiled.

### The routing change and the profile behind it

Results from the first version: at 10,000 street
clients it applied 6,430 positions/s in a profiled run, and the 80/19/1-mix run with
10,000 clients only 753/s. A 30 s CPU profile of the 10,000-street run:

| Where | CPU |
| --- | --- |
| Broadcast loop | 30.6 s of 30 s: one core saturated |
| of which membership map lookups (`mapaccess2_faststr`) | 20.4 s |
| Writers, of which `write` system calls | 56.4 s, 40.3 s |

The loop looked up the vehicle in the membership map of every subscriber of the old and
new cell, about 170 per position. ADR 0003 describes the replacement: a reverse member
index and per-cell box slices. After it, the same scenario profiled at 16.4 s of 30 s
in the broadcast loop and 61 s in `write` system calls, so the limit moved to writing.
At 1,000 clients the change lowered e2e p99 from 30.4 to 21.0 ms and gateway CPU from
3.37 to 3.12 cores.

### Slow readers and queue capacity

1,000 clients with the 80/19/1 mix, 20 % of them sleeping 250 ms after every message (at most
4 messages/s). 60 s windows.

Current version:

| `-queue` | Delivered/s | e2e p99 | Dropped | Coalesced | Slow disconnects | Ping-timeout closes | Queued across clients, max | Gateway RSS |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 256 | 331,361 | 33.2 ms | 379,505 | 243,073 | 38 | 139 | 13,281 | 150 MB |
| 4096 | 330,343 | 21.7 ms | 385,615 | 240,384 | 40 | 143 | 11,084 | 149 MB |
| 16384 | 332,223 | 87.7 ms | 501,028 | 329,690 | 53 | 140 | 14,100 | 151 MB |

Previous version (before the adaptive write interval):

| `-queue` | Delivered/s | e2e p99 | Dropped | Coalesced | Slow disconnects | Ping-timeout closes | Queued across clients, max | Gateway RSS |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 256 | 331,485 | 40.1 ms | 400,127 | 194,659 | 18 | 137 | 16,993 | 239 MB |
| 4096 | 330,543 | 54.7 ms | 336,440 | 184,795 | 23 | 141 | 10,461 | 233 MB |
| 16384 | 331,296 | 25.2 ms | 482,692 | 198,773 | 18 | 139 | 17,562 | 240 MB |

- In the current version the gateway applied all 20,000 positions/s in the three runs, with
  0 sequence gaps, 0 positions outside a viewport and 0 order violations.
- Total delivered events fell from 418,971/s without slow clients to about 331,000/s. wsload
  does not split delivery or latency between fast and slow clients, so how much of the drop
  is on the slow 20 % was not measured. e2e p95 was 9.0–14.4 ms, against 5.7 ms without slow
  clients. The p99.9 is above 10 s, and the slow clients' positions are included in it.
- A slow client closed by a ping timeout is a slow client too: its pong waits behind
  250 ms sleeps and a backlog. The close reason is `ping_timeout`, not `slow`, so the
  `slow_clients_disconnected` metric under-counts them.
- Slow disconnects were higher than in the previous version at all three sizes (38–53
  against 18–23). The cause was not investigated.
- Each size was run once for 60 s per version. The p99 order of the three sizes differs
  between the versions, so these runs do not show that one capacity is better. The 4096
  default is kept as a starting value.

### Single gateway restart with 10,000 connected clients

Measured with the previous version and one gateway. 10,000 street clients. 60 s into the
run the gateway is restarted. Client policy: wait 0–250 ms after the disconnect, then retry
with backoff from 100 ms doubling to 5 s, with jitter.

| How | Gateway unavailable | Clients disconnected | Failed dials | Back and subscribed | Disconnect → subscribed p50 / p95 / p99 / max |
| --- | --- | --- | --- | --- | --- |
| `docker compose restart` (SIGTERM, 1001 to every client) | 4.9 s | 10,000 | 37,688 | 10,000 | 8.6 / 9.4 / 9.6 / 9.7 s |
| `docker compose kill` + `start` | 5.3 s | 10,000 | 37,746 | 10,000 | 5.5 / 7.0 / 7.3 / 7.5 s |

- Every client came back, with no sequence gaps and no positions outside a viewport.
- With one gateway the 5 s reconnect target is not met. Most of the time is the gateway being away
  (container stop and start), and the rest is the client's backoff after several failed
  dials. In the graceful case the clients probably get the close earlier, at the start
  of shutdown, and so wait longer. This was not measured separately.
- The first kill run is not used: the script started the container before the kill had
  finished, so it never came back. The script now retries the start.

### NATS outage

From the integration test, 10 runs on Linux, in ADR 0003: positions published while
the gateway is cut off from NATS were all delivered or all lost, depending on a race in
the client library; never delivered when the outage outlasted `-consumer-idle`.

### Tests

`go vet`, `go test` and `go test -race` pass on Windows and in the Linux container.

## Not measured

- The maximum ingest throughput on 4 CPUs. Only 20,000/s was run.
- 8 GB of RAM: the VM has 7.2 GB in total.
- A NATS cluster, replicas, and network between machines. Everything ran on one host.
- Ingest latency with more than one producer.
- 50,000 WebSocket clients. 10,000 was the largest run. It keeps up with street viewports
  and the 95/5 mix, not with the 80/19/1 mix.
- WebSocket over the network between machines, and `wss://`. All load ran over Docker's
  bridge on one host, without TLS.
- More than two gateways, two gateways inside one 4-CPU budget, and a load balancer failure.
