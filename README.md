# platform
Umbrella repo for the portfolio ecosystem: owns docker compose, shared contracts and docs.
See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Status

| Project | Submodule | State |
|---|---|---|
| [customer-api-vertx](https://github.com/bataillec/customer-api-vertx) | `customer-api-vertx/` | v1, the transactional outbox and the Gatling benchmark are done (build steps 1 and 2). Idempotency and the usage applier are still to do |
| load-generator | `load-generator/` | Gatling benchmark of the consume endpoint (build step 2) and the usage feed of the normalizer (`run-usage.sh`, M3). First results below |
| [data-stream-normalizer](https://github.com/bataillec/data-stream-normalizer) | `data-stream-normalizer/` | M1, M2 and M4 done: Kafka raw JSON, CSV files and HTTP ingest (`503` backpressure) to `usage.recorded.v1`, DLQ, dedup with Bloom filter and Postgres. Fed by the load generator (M3, about 12,500 records/s end to end on one machine). Sales events (M5: `sales.transaction.v1`, from Kafka only) have their contract here but are not in the pinned version yet. Benchmark and replay are still to do |
| sales-analytics-spark | not yet | not started |
| billing-service-zio | not yet | not started |

Where the built service differs from the plan: [section 12 of the architecture doc](docs/ARCHITECTURE.md#12-as-built-customer-api-vertx-v1).

## Benchmark

`load-generator/` drives the packaged stack with Gatling, through its public API only (`./run.sh spread`, see its
[README](load-generator/README.md)). First results, on a laptop that also runs the stack
([details and caveats](load-generator/results.md)):

| | Result |
|---|---|
| Many customers | p99 < 20 ms up to about 750 rps. Degraded at 875 to 1,000 rps. Collapse from 2,000 rps |
| One hot customer | about 300 rps |
| Target (5,000 rps, p99 < 20 ms) | **not reached** |

## Getting the code

```
git clone --recurse-submodules git@github.com:bataillec/platform.git
# or, in an existing clone:
git submodule update --init
```

## Running the stack

```
docker compose up -d                           # Postgres, Kafka, Kafka UI, the topic customer.events.v1
docker compose --profile apis up -d --build    # also customer-api-vertx (builds the image from the submodule)
curl localhost:8080/health/ready
```

`docker compose` and `podman compose` both work. Kafka UI is at http://localhost:8090, Postgres at `localhost:5432`
(`customers`/`customers`), and Kafka for tools on the host at `localhost:29092`. Set `HTTP_PORT`, `PG_PORT`,
`KAFKA_HOST_PORT` or `KAFKA_UI_PORT` when a port is taken. `docker compose down -v` deletes the data.

## Contracts

- `contracts/openapi/customer-api.v1.yaml` is a copy of the service's own `openapi.yaml`, which is the source of
  truth. Refresh it after moving the submodule pin:
  `cp customer-api-vertx/src/main/resources/openapi.yaml contracts/openapi/customer-api.v1.yaml`.
- `contracts/events/` holds the JSON Schemas of the Kafka events, written to match what the producers emit.
