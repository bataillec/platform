# platform
Umbrella repo for the portfolio ecosystem: owns docker compose, shared contracts and docs.
See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Status

| Project | Submodule | State |
|---|---|---|
| [customer-api-vertx](https://github.com/bataillec/customer-api-vertx) | `customer-api-vertx/` | v1, the transactional outbox and the Gatling benchmark are done (build steps 1 and 2). Idempotency and the usage applier are still to do |
| load-generator | `load-generator/` | Gatling benchmark of the consume endpoint (build step 2) and the usage feed of the normalizer (`run-usage.sh`, M3). First results below |
| [data-stream-normalizer](https://github.com/bataillec/data-stream-normalizer) | `data-stream-normalizer/` | Milestones M0 to M7 done (build step 3): Kafka raw JSON, CSV files and HTTP ingest (`503` backpressure) to `usage.recorded.v1`, DLQ, dedup with Bloom filter and Postgres. Fed by the load generator (M3). Sales and refunds from Kafka go to `sales.transaction.v1`. Benchmarked (M6, [results](load-generator/results-normalizer.md)): about 20,000 records/s once warm and 14,000/s just started, on one laptop. A `replay` command re-sends fixed dead letters |
| sales-analytics-spark | not yet | not started |
| billing-service-zio | not yet | not started |

Where the built services differ from the plan: sections [12](docs/ARCHITECTURE.md#12-as-built-customer-api-vertx-v1) (customer API) and
[14](docs/ARCHITECTURE.md#14-as-built-data-stream-normalizer-m1-to-m7) (normalizer) of the architecture doc.

## Benchmark

`load-generator/` drives the packaged stack with Gatling, through its public API only (`./run.sh spread`, see its
[README](load-generator/README.md)). First results, on a laptop that also runs the stack
([details and caveats](load-generator/results.md)):

| | Result |
|---|---|
| Many customers | p99 < 20 ms up to about 750 rps. Degraded at 875 to 1,000 rps. Collapse from 2,000 rps |
| One hot customer | about 300 rps. The audit trail keeps up since the relay change (re-run 2026-12-09), the consume latency did not improve |
| Target (5,000 rps, p99 < 20 ms) | **not reached** |

## Getting the code

```
git clone --recurse-submodules git@github.com:bataillec/platform.git
# or, in an existing clone:
git submodule update --init
```

## Running the stack

```
docker compose up -d                           # Postgres, Kafka, Kafka UI, the topics
docker compose --profile apis up -d --build    # also customer-api-vertx (builds the image from the submodule)
docker compose --profile streaming up -d       # also data-stream-normalizer (image from GHCR)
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
