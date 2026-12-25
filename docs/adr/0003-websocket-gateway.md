# ADR 0003: WebSocket gateway and viewport subscriptions

Status: accepted (milestone 3), 2026-12-19. Measured results are in BENCHMARKS.md.

## Context

Ingest (ADR 0002) keeps the latest position of every vehicle in an in-memory index and
answers nearest queries. Map clients need a live feed of the vehicles inside their
viewport. Positions arrive on `positions.<producer>` (one subject per producer, not
per cell), and the `POSITIONS` stream uses interest retention: a message is deleted as
soon as every consumer that has interest in it has acked it.

## Process and data flow

`cmd/gateway` is its own process. It shares no memory with ingest.

```
JetStream POSITIONS ──(one ordered consumer per gateway process)──▶ broadcast loop
                                                                    │  gateway index (res R)
                                                                    │  cell → clients
                                                                    ▼
                                                     per-client coalescing queue
                                                                    │
                                                     per-client writer goroutine ──▶ WebSocket
```

One goroutine, the broadcast loop, owns all routing state. It applies positions to the
gateway's index, changes subscriptions, and enqueues events to clients. Viewport changes
from client reader goroutines are handed to it over a channel. One owner means there is
no lock ordering between subscriptions and positions.

## NATS: one ordered consumer per gateway process

A gateway creates one JetStream ordered consumer on `POSITIONS` with `DeliverNew`. There
is never a NATS subscription per WebSocket client.

What an ordered consumer does and does not give:

| Event | What happens |
| --- | --- |
| Gateway's connection to NATS drops briefly, NATS keeps running | The client library deletes the old consumer and creates a new one from the last stream sequence it received plus one. Positions published meanwhile may all arrive or may all be gone (measured below) |
| NATS server restarts | The same reset path. Not measured for positions published during the restart; `TestNATSServerRestart` only checks that new positions flow again |
| Gateway process restarts | No cursor survives. The new consumer starts at `DeliverNew`. Nothing from before the restart is replayed |

**The gateway does not replay past positions after a process restart. Its index is
rebuilt as vehicles send new positions. The automatic recovery of the ordered consumer is
not a durable cursor and not a complete replay after a gateway restart.**

Recovery after a disconnect is not guaranteed either. Under interest retention a
message is deleted once every consumer with interest has acked it. The ordered consumer
acks nothing (AckNone). On reconnect, nats.go v1.56 (`jetstream/ordered.go`, `reset`)
deletes the old consumer in a goroutine and creates the new one at the same time. If the
delete reaches the server first, the outage positions have no interest left for a
moment: those that ingest has acked are removed, and with no other consumer at all they
are removed too. If the create comes first, the new consumer holds interest from the
right sequence and receives everything. The gateway cannot see which case happened.

`TestNATSOutage*` cuts the gateway's NATS connection with a TCP proxy, publishes 50
positions, and restores it. 10 runs on Linux:

| Outage | Other consumer acking | Outage positions delivered |
| --- | --- | --- |
| 0.5 s, shorter than `-consumer-idle` (10 s) | none | all 50 in 6 runs, none in 4 |
| 0.5 s, shorter than `-consumer-idle` (10 s) | ingest | all 50 in 4 runs, none in 6 |
| 4 s, longer than `-consumer-idle` (1 s) | none or ingest | none in 20 of 20 |

What holds in every run: after the reconnect, new positions are delivered again, and
duplicates or older positions are not broadcast. What does not hold under any tested
condition: delivery of positions published while the gateway was disconnected. Since a
vehicle reports about once a second, each vehicle on a map is corrected by its next
position. A vehicle that stops reporting during the outage keeps its last position on the
gateway. If it left a client's viewport during the outage, that client never gets the
`left`.

`InactiveThreshold` (flag `-consumer-idle`, default 10 s, library default 5 min) is how
long the server keeps a consumer whose gateway is gone. While it exists, it holds
interest, so messages that ingest has acked are retained for it. Because of the reset
race above this does not make recovery reliable, but it bounds what a dead gateway costs:
at 20,000 positions/s, 10 s is about 200,000 retained messages. The library default of
5 minutes would hold about 6,000,000 for every gateway that dies, so it is not used.

A complete recovery would need a separate stream of live positions with limits retention
(for example `MaxMsgsPerSubject = 1` on a per-vehicle subject) and a durable consumer per
gateway. That changes subjects and the M2 contract, so it is out of scope for this
milestone.

### Initial state

A starting gateway has an empty index. A client that subscribes in its first second
receives only the vehicles that have reported since the gateway started. At one position
per vehicle per second, the snapshot is complete after about one interval. A vehicle that
reports less often stays missing until its next position. The `subscribed` reply states
how many vehicles the snapshot contained.

`subscribed` and the snapshot positions have no fixed order. The writer may take the
first snapshot positions before the reply is queued, so `subscribed` can arrive before,
between or after them. A client applies every position whenever it arrives, and `seq`
still has no gaps.

### Duplicates and stale messages

The gateway applies every position to its own `geo.Index` with `Update`. Only a position
with a strictly newer `(Epoch, Seq)` than the stored one is broadcast. Duplicates,
redeliveries and late older positions change nothing and are not sent to anyone. This is
the M1 rule, unchanged. Invalid messages are counted and skipped. The gateway does not
write to the DLQ: that is ingest's job, and the gateway must not create a second copy.

## Shared decoding: `internal/position`

`internal/position` turns a `pb.Position` payload into a `geo.Position` and validates the
contract fields from ADR 0002 (ID length, coordinates through `geo.Valid`, epoch and seq
≥ 1). It returns a reason string for invalid input. It has no metrics, no I/O and no
NATS dependency. Ingest and the gateway both call it, so neither depends on the other.
Ingest's behaviour, reasons and metrics are unchanged.

## Resolutions

These three resolutions are separate settings:

| What | Resolution | Where |
| --- | --- | --- |
| Ingest index, used by `Nearest` | 9 (flag `-res` of ingest) | ADR 0001 |
| Gateway index, latest state used for snapshots | R, equal to the subscription resolution | gateway |
| Subscription cells: a viewport is converted to cells at R, and a position is routed by its cell at R | R = 7 (flag `-res` of gateway, edge ≈ 1.4 km) | gateway |

The gateway index and the subscription cells share R, so a snapshot visits exactly the
subscribed cells, and routing needs no parent or child conversion. The gateway's index
is a second, independent index. It does not read ingest's index.

## Viewport

```json
{"v":1,"type":"subscribe","id":7,"viewport":{"south":41.0,"west":28.95,"north":41.03,"east":29.0}}
```

- Degrees in WGS84. `-90 ≤ south < north ≤ 90`, `-180 ≤ west < east ≤ 180`, all finite.
- A viewport that crosses the antimeridian (`west > east`) is rejected. This is a limit of
  protocol version 1.
- Cell cover: the box, widened by 1e-4° (about 11 m) on each side, is passed to
  `PolygonToCellsExperimental` with `ContainmentOverlapping` at R, with a cap of
  `-max-cells` (default 2000) cells. The widening absorbs the difference between the
  planar box edges and the cell boundaries. A property test checks that every point in
  the box falls in a covered cell. H3 IDs are compared as 64-bit integers; nothing
  depends on string prefixes.
- More cells than `-max-cells`: error `viewport_too_large`, and the previous subscription
  stays in place. Invalid coordinates: error `invalid_viewport`, same.
- Sending `subscribe` again replaces the viewport. At most one viewport per connection.

## Membership and `left` events

Each client has a membership set: the vehicles for which the last event queued to it was
a position inside its box. The broadcast loop also keeps the reverse map, vehicle →
clients that have it as a member. Both are changed together, and a test audit checks that
they agree after the integration tests.

A position `p` of vehicle `v`, accepted by the index, falls in cell `b` at R.

| Client | `p` inside its box | Event | Membership |
| --- | --- | --- | --- |
| subscribed to `b` | yes | `position` | add (unless the position was dropped) |
| has `v` as member | no | `left` | remove |
| anyone else | – | none | – |

Every client whose box contains `p` is subscribed to `b`, because the cover contains every
cell touching the box, so `b`'s subscribers are the only candidates for a position. The
`left` candidates are `v`'s members, wherever they are. This covers a vehicle that stays in
the same cell and leaves the box, and one that leaves through a cell boundary.

Each cell keeps its subscribers' boxes in one slice, so the inside test for a position is
a scan over contiguous boxes and touches no per-client map. The first version looked up
the vehicle in the membership set of every subscriber of the old and the new cell. With
10,000 street-sized viewports a res-7 cell has about 170 subscribers, and that lookup
alone kept the broadcast loop at 100 % of one core and let it fall behind the stream
(profile and numbers in BENCHMARKS.md).

One membership is one 32-byte record. It sits in the vehicle's list and in the client's
list, knows its slot in both, and is also what the client's queue holds. Applying a
position to a vehicle's existing members therefore needs no lookup by ID. An earlier
version kept a map per client, a map per vehicle and a map per queue; under 10,000 clients
with 5 % district viewports, hashing vehicle IDs for them was about 70 % of the loop's
time.

On a viewport change the gateway computes the new cover, removes the client from cells it
no longer covers, and walks the vehicles of the new cover with `Each`. Members outside the
new box get `left`. Vehicles inside the new box that are not members get `position`.

## Per-client queue and coalescing

Each client has one queue keyed by vehicle ID, in the order the IDs were first queued.

- A new event for an ID that is already queued replaces the queued one in place, whatever
  either kind is: the latest state wins, and `coalesced` is counted. A queued `position`
  followed by `left` becomes `left`, so an outdated position is never sent after the
  vehicle left. A queued `left` followed by `position` becomes `position`.
- **Capacity** (`-queue`, default 4096 distinct vehicles): a `position` for an ID that is
  not queued, while the queue holds `-queue` IDs, is dropped and counted (`dropped`).
  Membership is not changed for it, so the next position of that vehicle is tried again.
  The client is told how many positions were dropped since its last message (`dropped`
  field).
- **`left` is never dropped.** It may take the queue above capacity. That overshoot is
  bounded by the client's membership. Dropping a `left` would leave a vehicle on the
  client's map forever.
- A client may receive `left` for a vehicle it never got a position for, when an entry
  and an exit were coalesced into one `left`. Clients ignore `left` for unknown IDs.
- **Slow client:** if the queue stays at capacity for longer than `-stall` (default 5 s),
  the gateway closes the connection with status 1008. If one write does not finish within
  `-write-timeout` (default 5 s), the socket takes no more data, so a close frame could
  not be delivered either: the gateway closes the TCP connection without one. Both count
  in `slow_clients_disconnected`, and the close reason metric records `slow`.

**Total memory.** The queue limit is per client. Two more bounds apply to the process:

- `-max-members` (default 8,000,000) caps the memberships summed over all clients. Above
  it, a vehicle that is not yet a member of a client is not sent to it. The position counts
  as `dropped`, the client is told so in the `dropped` field, and the next position of that
  vehicle is tried again. Vehicles that are already members are not affected.
- `GOMEMLIMIT` (1700 MiB in `compose.yaml`, for a 2 GB container) makes the Go runtime
  collect garbage before the container limit is reached. Without it the heap may grow to
  twice its live size.

Event payloads are shared: all clients that receive a position point to the same bytes.
Write buffers come from a pool and are held only while a client is being written to.

The 4096 default is a starting
value. It bounds how many vehicles wait for one client. BENCHMARKS.md tests the capacity against client read rates.

Every client has exactly one writer goroutine. The broadcast loop only enqueues and
signals. It never writes to a socket and never waits for a client.

**Write interval** (`-flush`, default 0). Each write is one system call, and in the
profiled 10,000-client run those calls were about half of the gateway's CPU. With
`-flush d` a writer waits until `d` has passed since its last write, and everything queued in
between goes into that message.
It adds up to `d` of latency per position and lowers the number of writes for every
client that receives more than one event per `d`. The default keeps the lowest latency
while the gateway keeps up.

`-flush` is the lower bound. While the gateway is behind the stream, the interval grows up
to `-flush-max` (default 150 ms; 0, or a value below `-flush`, keeps it fixed at `-flush`).
All clients share one interval:

- Every 100 ms the broadcast loop reads its backlog: messages waiting in its channel plus
  the pending count JetStream reported with the last message. This is a count, not a
  latency, so it does not depend on synchronised clocks.
- Backlog ≥ 1024 messages (about 50 ms at 20,000/s): the interval doubles, from at least
  25 ms. Backlog < 256: it shrinks by 1 ms. In between it stays.
- It opens fast and closes slowly (150 ms to 0 takes 15 s), because closing too far makes
  the gateway fall behind again. At a steady overload it therefore moves in a sawtooth
  below `-flush-max`.

A writer stops waiting as soon as a full message (256 vehicles) is queued: waiting longer
saves no write, and at 150 ms a client that watches the whole city would fill its queue
and lose positions. So such a client is written to more often than once per interval.

The current value is the metric `geofleet_ws_write_interval_seconds`. The interval only
saves writes. It does not help when the broadcast loop itself is the limit.

## Wire protocol (version 1)

JSON text messages. Every message has `"v":1` and `"type"`. A message without both, or
with another `v`, is answered with an error.

Client to server:

| type | Fields |
| --- | --- |
| `subscribe` | `id` (client request ID, echoed back), `viewport` |
| `ping` | `id` |

Server to client:

| type | Fields |
| --- | --- |
| `subscribed` | `id`, `seq`, `cells`, `snapshot` (vehicles queued as the initial state), `dropped` (snapshot positions that did not fit in the queue) |
| `positions` | `seq`, `sent` (gateway clock, Unix ns, at write), `dropped`, `vehicles`: list of `{"id","lat","lng","epoch","vseq","t"}` and `{"id","left":true}` |
| `error` | `id` (if the request had one), `seq`, `code`, `message` |
| `pong` | `id`, `seq` |

- `seq` counts the server's messages on one connection, starting at 1. It increases by
  exactly one per message, so a gap would mean a bug. It starts again at 1 on a new
  connection.
- `epoch` and `vseq` are the vehicle's `(Epoch, Seq)`, so a client can reject a position
  older than one it already shows (for example across a reconnect to another gateway).
  `t` is the producer's timestamp.
- **Ordering:** positions of one vehicle on one connection arrive in increasing
  `(epoch, vseq)`. There is no ordering between vehicles, and none across connections.
- Limits: a client message may be at most 4 KiB (read limit). A server `positions`
  message holds at most 256 vehicles and at most 72 KiB, whichever is reached first; the
  rest of the queue goes into the next message. The size is checked while the message is
  built. One entry always fits: the largest is about 770 bytes, a 128-byte ID made of
  characters that JSON escapes as `\u003c`. `TestFrameFitsLimit` builds messages from
  such IDs.
- Heartbeat: the client must send a message (normally `ping`) at least every
  `-idle` (default 60 s), or the gateway closes the connection. The gateway also sends a
  WebSocket ping every 15 s and closes the connection if the pong does not come back
  within 10 s.
- Close codes: 1001 at gateway shutdown and on a missed pong, 1008 for a slow client, a
  missing `geofleet.v1` subprotocol or more than 64 replies waiting to be written, 1009
  for a message over the read limit, 1011 after a failed write.
- Error codes: `bad_message`, `unsupported_version`, `invalid_viewport`,
  `viewport_too_large`, and `internal` if the cell cover fails for another reason.

## Authentication (development only)

- The gateway is started with a list of `name:token` pairs (`GEOFLEET_WS_TOKENS`). The
  client offers the subprotocols `geofleet.v1` and `bearer.<token>`, which browsers
  support in `new WebSocket(url, protocols)`. The server answers with `geofleet.v1` only.
- An unknown token is refused with 401 before the upgrade. The identity is the
  configured name, never a client-chosen ID. The token is never logged.
- Tokens are not in the URL, so they do not end up in proxy access logs. They do travel in
  a request header, so anything except local development needs `wss://`. The gateway can
  terminate TLS itself (`-tls-cert`, `-tls-key`). This path is not tested; all load ran
  without TLS.
- This is not production authentication: tokens never expire, cannot be revoked without
  a restart, and are compared from a static list. Short-lived tickets issued by a real
  identity service are the production path.

## Limits and shutdown

- `-max-conns` (total) and `-max-conns-per-user`. Above them the upgrade is refused with
  503 or 429.
- On SIGTERM the gateway stops accepting, closes every connection with status 1001
  (going away), waits for the writers, and exits. While it shuts down, `/healthz` answers
  503. State on a new connection starts from a new snapshot.

## Two gateways

Gateways share no state: each has its own ordered consumer and its own index, so any client
can connect to any gateway. `docker compose --profile ha` starts a second gateway and
HAProxy (`deploy/haproxy.cfg`), which balances by open connections, checks `/healthz` every
250 ms, and retries a refused or 503 upgrade on the other gateway. When one gateway stops,
its clients reconnect to the other. Each gateway must have the capacity for all clients.

- Clients do not move back when a gateway returns. It fills up again with new connections.
- The load balancer itself is a single instance here.

## Latency stages

All the clocks below are compared directly, which is valid only if they are
synchronised. In the load test every process runs on one host and shares its clock.

| Stage | From → to | Measured by |
| --- | --- | --- |
| publish → stored | producer `t` → JetStream timestamp | gateway, histogram |
| stored → gateway | JetStream timestamp → gateway received | gateway, histogram |
| gateway queue | received → write starts | gateway, histogram |
| write | write start → write returned | gateway, `client_write_duration` |
| network + client | `sent` → client received | load client |
| end to end | producer `t` → client received | load client |
