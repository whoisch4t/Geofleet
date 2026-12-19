# ADR 0002: Position ingest over JetStream, and who owns Epoch and Seq

Status: accepted (milestone 2), 2026-11-28.

## Context

Milestone 1 left an in-process index (`internal/geo`) whose only ordering rule is the
`(Epoch, Seq)` key (ADR 0001). Nothing assigned those keys, and nothing fed the index.
This milestone connects a vehicle simulator to the index through NATS JetStream. There
was no `.proto` in the repository before this decision.

## Message contract

[`proto/geofleet/v1/position.proto`](../../proto/geofleet/v1/position.proto) is the source
of truth. Go code is generated into `internal/pb` and is never edited by hand. The
protoc command is in the README.

| Field | Rule | Checked by ingest |
| --- | --- | --- |
| `vehicle_id` | 1–128 bytes, unique per producer (see below) | yes, reason `id` |
| `lat`, `lng` | WGS84 degrees, `-90 ≤ lat ≤ 90`, `-180 ≤ lng ≤ 180`, not NaN | yes, reason `coords`, same rule as `geo.Valid` |
| `epoch` | ≥ 1, assigned once per producer run | yes, reason `key` |
| `seq` | ≥ 1, +1 per message of one vehicle within an epoch | yes, reason `key` |
| `time_unix_nano` | producer clock | no. Used only to measure latency, never for ordering |

A payload that does not decode gets reason `decode`.

## Subjects and streams

- A producer publishes to `positions.<producer>`. Stream `POSITIONS` takes `positions.>`
  with file storage and **interest retention**: a message is kept until every consumer
  has acked it. Limits are 1 h and 2 GiB, discard old. A backlog that exceeds a limit is
  lost; the limits are flags of `cmd/ingest`.
- With interest retention, a message published while no consumer exists is dropped
  immediately. Ingest creates the stream and its consumer, so it has to start first.
  The simulator refuses to start when the stream has no consumer.
- Invalid messages are copied to stream `POSITIONS_DLQ` (subject `dlq.positions`, 7 days,
  1M messages). The copy carries the headers `Geofleet-Reason`, `Geofleet-Subject` and
  `Geofleet-Stream-Seq`.

## Two kinds of deduplication

They are different mechanisms and only one of them is relied on.

1. **JetStream Msg-Id.** The simulator sets `Nats-Msg-Id` to `<id>:<epoch>:<seq>`.
   Within a 30 s window the server stores a message with an already seen ID only once.
   This removes publish retries before they take space. It says nothing about delivery:
   JetStream still delivers at least once, and a stored message can reach the consumer
   any number of times.
2. **The index key.** `Apply` changes a vehicle only for a strictly newer `(Epoch, Seq)`.
   A redelivery, a duplicate stored outside the Msg-Id window, a copy with another
   Msg-Id, and a late older message all leave the index as it was. This holds for any
   number of deliveries and any order, and it is what correctness rests on.

Neither gives exactly-once processing. The index converges to the same state as if
every message had been applied once.

## Consumer

- One durable pull consumer per ingest instance, named by `-name`. Every instance builds
  the whole index, so instances do not share a consumer. Splitting the index is
  milestone 4.
- Ack policy explicit, AckWait 30 s, MaxDeliver 20, MaxAckPending 64 × batch.
- Batching: wait for one message, then take whatever is already buffered, up to 1024.
  Under light load batches are small and latency stays low. Under load they grow on
  their own. No timer is involved.
- What happens to each message:

| Message | Index | JetStream | Metric |
| --- | --- | --- | --- |
| Valid, newer key | applied | `Ack` after `Apply` returns | `applied` |
| Valid, key not newer (duplicate, stale, redelivered) | unchanged | `Ack` | `rejected{reason="stale"}` |
| Invalid | unchanged | copy to DLQ, then `Term` | `rejected{reason=…}`, `dead` |
| Invalid, DLQ publish failed | unchanged | `NakWithDelay(1s)`, retried | `rejected`, counted again on each delivery |
| Invalid, DLQ publish failed on delivery 20 | unchanged | `Term` | `dropped` |
| Process dies before the ack | maybe applied | redelivered after AckWait | `retried` on redelivery |

A valid message has no failure path after decoding: `Apply` cannot fail for a position
that passed validation. If it ever reports one invalid, ingest logs an error and counts
`rejected{reason="index"}`, because that would be a bug.

Ack happens after `Apply`, so a crash between the two leads to redelivery. Applying the
message again is safe because of the key rule.

### Grouping by H3 cell

The task asked to group messages by H3 cell before applying them. `Apply` already
computes each cell outside the lock and takes the lock once per 256 positions. At
20,000 positions/s ingest used 0.19 CPU cores and a batch took at most 0.14 ms at p99
(BENCHMARKS.md). With nothing measured to gain, sorting batches by cell was not added.
It becomes relevant when messages are routed to shards by cell in milestone 4.

## Epoch and Seq ownership

- **Producer.** A producer is one simulator process (later, one device gateway) with a
  name given by `-name`. It owns the vehicle IDs `<name>-<n>`, so two producers with
  different names cannot collide on an ID.
- **Epoch.** At start the producer claims its epoch from the JetStream KV bucket
  `PRODUCERS`, key `<name>`. The claim is a compare-and-set of `previous + 1`
  (`bus.Epoch`). Epochs of one producer therefore increase across restarts and stay
  distinct under concurrent claims, and they survive a NATS restart because the bucket
  is file-backed. Tests: `TestEpochIncreases`, `TestEpochConcurrent`,
  `TestEpochSurvivesRestart`.
- **Seq.** Kept in memory per vehicle. It starts at 1 in every epoch and grows by one
  per message, including messages that failed to publish, so gaps are possible and
  allowed.
- **Restart.** The new run has a higher epoch, so every message it sends wins over every
  message of the old run for the same vehicle. Messages of the old run that arrive late
  are rejected (`TestRestartOrdering`). On restart the simulated vehicles start again
  from their seeded start points: the simulator does not remember where they were.
- **Two processes with the same name.** The later one claims a higher epoch and takes
  over. The earlier one's messages for a vehicle are rejected as soon as the later one
  has sent for that vehicle, which at 1 Hz is within a second. Until then the old
  process can still move it. There is no lease or fencing token. Running two producers
  with the same name is an operator error, and its effect is "last started wins".
- **Risk.** If the `PRODUCERS` bucket is deleted, epochs start again at 1. A running
  ingest then holds higher keys for those vehicles and rejects every new message until
  ingest restarts with an empty index. In production the bucket must not be deleted and
  should be replicated (`Replicas` in `bus.Config`). No clock is involved anywhere in
  ordering.

## Ingest restart

The index lives in memory and starts empty. The durable consumer resumes after its ack
floor, so nothing stored is skipped. A vehicle reappears with its next message, which
at 1 Hz takes about one interval. There is no snapshot and no replay of the stream into
a fresh index. A vehicle that reports rarely stays missing until its next report. This
is accepted for now.

## Tombstones

No message in this contract removes a vehicle, so the running system creates no
tombstones. `BenchmarkTombstones` measures what removal would cost (BENCHMARKS.md). No
expiry was added: dropping a tombstone by age would let a late message bring the vehicle
back, which ADR 0001 rules out.

A safe rule needs per-producer epoch fencing: once ingest has seen epoch `e` from
producer `P`, it rejects any message of `P` with a lower epoch. Then a tombstone with
an epoch below `P`'s current one can never be beaten and can be dropped. That needs the
producer to be explicit in the message instead of being parsed out of the ID, and a
removal to be a stream event so that tombstones survive an ingest restart. Both are
left for the milestone that introduces vehicle removal.

## Metrics

All on `/metrics` of `cmd/ingest` (default `:9101`) and `cmd/sim` (`:9102`), Prometheus
text format.

| Metric | Meaning |
| --- | --- |
| `ingest_messages_received_total` | deliveries, redeliveries included |
| `ingest_messages_applied_total` | positions that changed the index |
| `ingest_messages_rejected_total{reason}` | `stale`, `decode`, `id`, `coords`, `key`, `index` |
| `ingest_messages_retried_total` | deliveries with `NumDelivered > 1` |
| `ingest_messages_dead_total`, `_dropped_total` | copied to the DLQ, or given up |
| `ingest_batch_size` | histogram, messages per batch |
| `ingest_processing_duration_seconds` | histogram, decode + apply + ack per batch |
| `ingest_latency_seconds` | histogram, producer timestamp → applied |
| `ingest_delivery_seconds` | histogram, JetStream storage timestamp → applied |
| `ingest_updates_per_second` | gauge, applied in the last second. `rate(ingest_messages_applied_total[1m])` is the better query |
| `ingest_index_vehicles` | gauge |
| `nats_consumer_lag` | gauge, `NumPending`: stored, not yet delivered |
| `nats_consumer_ack_pending` | gauge, delivered, not yet acked |
| `sim_messages_sent_total`, `_acked_total`, `_duplicate_total` | simulator publishes and server acks |
| `sim_publish_errors_total`, `sim_messages_skipped_total` | not stored; scheduled but dropped because the publisher fell behind |
| `sim_route_requests_total`, `sim_route_errors_total{reason}` | OSRM calls, `no_route` or `unavailable` |

The latency histograms grow by a factor of 1.1 per bucket, so a reported percentile can
be off by up to 10%. `ingest_latency_seconds` compares two clocks. That is valid here
because all containers share one host clock, and it would not be valid across machines.

## Simulator

- Region: central Istanbul on both sides of the Bosphorus, 40.97–41.10 N, 28.90–29.10 E,
  clipped from the BBBike Istanbul extract with osmium. OSRM car profile, MLD.
- Each vehicle gets a route from OSRM between a random point and a random destination in
  the region. OSRM snaps both points to the nearest road, and the vehicle starts at the
  snapped point. It moves along the route geometry with OSRM's per-segment durations and
  linear interpolation inside a segment. At the end of a route it asks for a new one from
  where it stands. Random draws are seeded per vehicle, so a run is repeatable apart from
  timing.
- Positions are paced by elapsed time, `n × elapsed / interval`, spread evenly over the
  interval. If the publisher falls more than one full round behind, it skips ahead and
  counts the skipped positions.
- **OSRM failures are not hidden.** A vehicle without its first route publishes nothing.
  A vehicle whose next route fails stays where it is and keeps reporting that real
  position. Each failure is counted by reason and retried with exponential backoff up to
  30 s. `no_route` (unreachable destination, or a zero-length route) picks a new
  destination on the retry.
- `-faults p` adds, after a share `p` of positions, one duplicate, stale or invalid copy,
  and counts it. It exists only for load tests and defaults to 0.
