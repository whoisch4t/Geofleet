# GeoFleet

GeoFleet is a real-time vehicle location platform written in Go. It ingests vehicle positions, keeps them in an H3-based spatial index, answers nearest-vehicle queries, and streams live updates to WebSocket map clients.

The project works through the problems a real-time location system has to solve: spatial indexing, high-throughput ingestion, message ordering, backpressure, concurrent access, and horizontal scaling (not built yet).

Everything so far is in Go. A Rust version of the ingest and indexing path is planned so the two languages can be compared under the same workloads.

## Project status

| Milestone | Description | Status |
|---|---|---|
| 1 | In-process H3 spatial index and nearest-vehicle queries | Complete |
| 2 | NATS JetStream ingestion and Istanbul vehicle simulator | Complete |
| 3 | WebSocket gateway with viewport subscriptions | Built and measured; 50,000 clients not tested |
| 4 | Horizontal sharding and multi-node architecture | Planned |
| 5 | Rust implementation and Go/Rust comparison | Planned |

Milestones 1–3 have working implementations and documented measurements. See [BENCHMARKS.md](BENCHMARKS.md) for the methodology, results, and limitations.

## Architecture

```text
                  Vehicle Simulator
                   (OSRM routes)
                         |
                         v
                  NATS JetStream
                         |
                         v
                   Go Ingest
                         |
                    Batch Apply
                         |
                         v
                  H3 Spatial Index
                    (in-memory)
                         |
               +---------+---------+
               |                   |
               v                   v
          Nearest API        WebSocket Gateway
                                   |
                            Viewport Routing
                                   |
                                   v
                              Map Clients
```

The ingest service consumes position messages from JetStream and applies them to the in-memory index in batches.

The WebSocket gateway keeps its own index, consumes the same position stream, and routes each update to the clients whose subscribed viewport it falls in.

Gateways share no state, so a second one can run behind a load balancer: each consumes the full position stream and can serve any client. This gives failover, not sharding. Sharding and multi-node operation have not been implemented.

## Technology stack

- **Go** — ingestion, spatial indexing, gateway and simulation services.
- **H3** — hierarchical hexagonal spatial indexing.
- **NATS JetStream** — durable messaging and position ingestion.
- **Protocol Buffers** — position message contract.
- **WebSocket** — real-time client updates.
- **OSRM** — route-based vehicle simulation.
- **OpenStreetMap** — Istanbul road network data.
- **Docker Compose** — local deployment and load testing.

## Repository structure

| Path | Description |
|---|---|
| `proto/geofleet/v1` | Position message contract |
| `internal/geo` | H3 spatial index and nearest queries |
| `internal/bus` | JetStream streams and producer epochs |
| `internal/ingest` | Position consumer and batch application |
| `internal/sim` | Route-based vehicle simulator |
| `internal/position` | Shared message decoding and validation |
| `internal/gateway` | WebSocket gateway and viewport routing |
| `cmd/ingest` | Ingestion service |
| `cmd/sim` | Vehicle simulator |
| `cmd/gateway` | WebSocket gateway |
| `cmd/loadreport` | Ingestion load measurements |
| `cmd/wsload` | WebSocket load generator |
| `deploy` | Docker configuration, HAProxy configuration and load scripts |
| `docs/adr` | Architecture Decision Records |
| `BENCHMARKS.md` | Benchmark methodology and results |

## Requirements

- Go 1.27.5 or later
- Docker
- A C toolchain for `go test -race`

The tests start an embedded NATS server with JetStream, so you don't need a separate NATS instance to run them.

## Getting started

Run the static checks and tests:

```bash
go vet ./...
go test ./...
go test -race ./...
```

### Run the stack

The simulator requires an OSRM graph for Istanbul. Create the Docker volume and prepare the graph once:

```bash
docker volume create geofleet-osrm

docker run --rm \
  -v geofleet-osrm:/data \
  alpine:3 sh -c \
  'apk add -q curl && curl -sSfL \
  -o /data/istanbul.osm.pbf \
  https://download.bbbike.org/osm/bbbike/Istanbul/Istanbul.osm.pbf'
```

Extract the region:

```bash
docker run --rm \
  -v geofleet-osrm:/data \
  debian:stable-slim sh -c \
  'apt-get update -qq &&
   apt-get install -y -qq osmium-tool &&
   osmium extract -b 28.90,40.97,29.10,41.10 \
   --strategy=complete_ways \
   /data/istanbul.osm.pbf \
   -o /data/region.osm.pbf --overwrite'
```

Build the OSRM graph:

```bash
for step in \
  "osrm-extract -p /opt/car.lua /data/region.osm.pbf" \
  "osrm-partition /data/region.osrm" \
  "osrm-customize /data/region.osrm"
do
  docker run --rm \
    -v geofleet-osrm:/data \
    ghcr.io/project-osrm/osrm-backend:latest \
    $step
done
```

Start the services from `deploy/`:

```bash
docker compose up -d nats osrm ingest

VEHICLES=20000 docker compose up -d sim
```

Query the nearest-vehicle endpoint:

```bash
curl 'localhost:9101/nearest?lat=41.035&lng=29.0&k=10&radius=2000'
```

Run an ingestion load scenario:

```bash
bash load.sh steady
```

The other scenarios are `sustained`, `faults`, `resilience`, and `all`.

Start the ingest service before the simulator. Ingest creates the stream and consumer, and the simulator won't publish until they exist.

### Run the WebSocket gateway

```bash
docker compose up -d gateway

docker compose run --rm wsload -clients 1000 -window 60s
```

Gateway scenarios:

```bash
bash load.sh ws-1k
bash load.sh ws-10k
bash load.sh ws-slow
bash load.sh ws-restart
bash load.sh ws-ha
bash load.sh ws-all
```

The gateway accepts WebSocket connections on `:8080/ws`.

To run two gateways behind HAProxy, start the `ha` profile and connect to `:8081/ws`:

```bash
docker compose --profile ha up -d gateway gateway2 lb
```

Development tokens are set through `GEOFLEET_WS_TOKENS`. The default Compose token is for local development only. Don't use it in production.

Example browser connection:

```javascript
const ws = new WebSocket(
  "ws://localhost:8080/ws",
  ["geofleet.v1", "bearer." + token]
);
```

Send a viewport subscription:

```json
{
  "v": 1,
  "type": "subscribe",
  "id": 1,
  "viewport": {
    "south": 41.0,
    "west": 28.95,
    "north": 41.03,
    "east": 29.0
  }
}
```

See [ADR 0003](docs/adr/0003-websocket-gateway.md) for the protocol specification.

## Engineering details

### Position ordering

Each position carries an `(Epoch, Seq)` pair.

The index accepts an update only if its key is newer than the key it has stored for that vehicle. Keys are compared lexicographically. Wall-clock timestamps play no part in ordering.

Producers claim epochs from the `PRODUCERS` JetStream KV bucket at startup. Sequence numbers increase per vehicle within an epoch.

### Batch ingestion

The ingest service applies positions through `Apply`, which takes the index lock once per batch of up to 256 positions.

A message is acknowledged only after its batch has been applied. Invalid messages go to a dead-letter stream with a reason header. Duplicates, redeliveries and stale messages are acknowledged and leave the index unchanged.

### Spatial index

The index stores the latest position of each vehicle in H3 cells.

`Nearest` returns the closest vehicles within a requested radius. Distances are haversine, a vehicle exactly on the radius is included, and equal distances are broken by vehicle ID.

The search stops based on a geometric lower bound on the distance to any vehicle outside the disk it has already scanned.

**Known limitation:** A numerical investigation found reproducible cases where the current `ringBound` implementation exceeds the high-precision reference, even after subtracting its 1 mm safety margin. Ring-level violations were reproduced at H3 resolutions 13 and 15. Measurements at resolutions 9 and 10 did not find such violations, but they do not constitute a mathematical correctness proof.

The numerical fix and more regression tests are still pending. [ADR 0001](docs/adr/0001-h3-nearest-index.md) describes the algorithm and its assumptions.

Removing a vehicle leaves a tombstone so that an older message can't bring it back. Tombstones are never expired at the moment.

### WebSocket gateway

The gateway uses an H3 resolution 7 index and one ordered JetStream consumer per process.

Clients subscribe to rectangular viewports. The gateway turns each viewport into a set of H3 cells and sends an update only to the clients whose viewport contains the vehicle.

Each client has a bounded queue keyed by vehicle ID, where a newer update replaces a queued one for the same vehicle. When the queue is full, new position updates are dropped, but `left` events never are. A client whose queue stays full, or whose writes block, is disconnected.

When the gateway falls behind the stream, it writes to clients less often and puts more updates in each message, waiting up to 150 ms between writes. When it catches up, the interval shrinks back to zero. Memory across all clients is bounded by a limit on the total number of tracked vehicle–client pairs and by the Go memory limit.

The gateway does not guarantee that positions published while it was disconnected from NATS will be replayed, or that updates missed across a gateway restart will be recovered.

Authentication currently uses static development tokens and is not production-ready.

## Performance and measured results

These results come from the current implementation and say nothing about a multi-node deployment.

| Target | Measurement | Status |
|---|---|---|
| Sustained ingestion | 20,000 positions/s for 10 minutes | Met in the tested single-host setup |
| Nearest query | p99 below 5 ms | Met in tested scenarios, with known numerical limitations |
| Position-to-client latency | p99 below 250 ms | Met at 1,000 clients, and at 10,000 with street viewports or 5% district viewports; not met at 10,000 with the wider 80/19/1 mix |
| Concurrent viewers | 50,000 | Not tested |
| Gateway recovery | Below 5 seconds | Met with two gateways (p99 reconnect 1.9 s); not met with one (7.3 s after a kill, 9.6 s after a graceful restart, previous version) |

### Index performance

With 20,000 vehicles and H3 resolution 9:

- Mean nearest-query latency: approximately 24 µs.
- p99 nearest-query latency: approximately 40–41 µs.
- With concurrent 20,000 positions/s updates: p99 approximately 65 µs.
- Dense 200 m × 200 m scenarios with 100,000 vehicles reached approximately 3.5–3.7 ms p99.

These are in-process measurements, without serialization, network or the NATS hop.

### Ingestion performance

A 10-minute run at 20,000 positions/s processed 12.59 million acknowledged messages.

NATS and ingest together used about 0.8 CPU cores. After the ingest process was killed, the index was repopulated in about 1–3 seconds.

### WebSocket performance

At 1,000 connected clients:

- Approximately 420,000 vehicle events/s.
- Producer-to-client p99 latency: 10 ms.
- p99.9 latency: 43 ms.

At 10,000 clients, with the full 20,000 positions/s workload:

| Viewports | Vehicle events/s | p99 latency | Keeps up |
|---|---|---|---|
| All street-sized | 160,000 | 118 ms | Yes |
| 95% street, 5% district | 784,000 | 155 ms | Yes |
| 80% street, 19% district, 1% whole city | 2,230,000 | over 10 s | No, it applies about half of the positions |

With 10,000 clients on two gateways, stopping one moved its 5,000 clients to the other within 2.1 seconds. Each gateway had its own 4 CPUs in that test.

NATS and ingest ran in separate containers during these gateway runs, and the whole system used more than the intended 4-vCPU budget. Each reported scenario was run once.

[BENCHMARKS.md](BENCHMARKS.md) has the full measurements, test conditions, resource usage, failure scenarios and limitations.

## Design decisions

- [ADR 0001 — H3 nearest-neighbor index](docs/adr/0001-h3-nearest-index.md)
- [ADR 0002 — Ingest and producer epochs](docs/adr/0002-ingest-and-epochs.md)
- [ADR 0003 — WebSocket gateway](docs/adr/0003-websocket-gateway.md)

Working notes and milestone checklists are in Turkish, under `docs/notes/` and in `todo.md`.

## Roadmap

- [x] In-process H3 spatial index
- [x] Nearest-vehicle query implementation
- [x] NATS JetStream ingestion
- [x] Istanbul route-based vehicle simulator
- [x] WebSocket viewport subscriptions
- [x] Initial load and failure testing
- [ ] Stabilize nearest-bound numerical correctness
- [x] Improve gateway memory budgeting and recovery
- [ ] Serve 10,000 clients with wide viewports, and test 50,000
- [ ] Horizontal sharding and multi-node operation
- [ ] Rust ingest and index implementation
- [ ] Controlled Go/Rust performance comparison

## License

License information will be added before the first public release.