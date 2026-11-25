# Results: consume benchmark, 2026-11-24

`POST /customers/{id}/entitlements/consume` of `customer-api-vertx`, driven by this project (`./run.sh`).

## Conditions

| | |
|---|---|
| Machine | laptop, Intel Core i7-8550U (4 cores, 8 threads), 31 GB RAM, Linux 7.0, **generator and stack on the same machine** |
| Stack | `docker-compose.yml`, profile `apis`: 1 `http`, 2 `customer`, 1 `audit`, Postgres 18.7, Kafka 4.4.0 (all default settings, `PG_POOL_SIZE` 16), run through podman compose. Kafka UI stopped |
| Service | `customer-api-vertx` `69fb2c4` (with the outbox) and, for the comparison, `23ba812` (before it) |
| Load | open model, ramp 15 s from 1 to the rate, then 45 s at the rate, 1 consume of amount 1 per request. Spread: 200 PRO customers. Hot: 1 ENTERPRISE customer |
| Generator | Gatling 3.16.1, at most 256 connections, a request over 10 s is a failure |
| Assertions | p99 < 20 ms, 99.9% of 200 |
| Runs | **one run per cell**, on a stack just started for the first cell of each series (cold JVMs) |

Times are Gatling response times in ms. "Served" is the share of requests that got a 200 within 10 s. The event-loop-blocked
warnings of the services were **0 in every run**.

## Summary

- **The 5,000 rps target is not reached, by far.** On this machine the nominal case holds p99 < 20 ms up to about
  **750 rps**, is degraded at 875 to 1,000 rps, and collapses from 2,000 rps (about 70% of the requests fail).
- **A single customer is limited to about 300 rps** (hot scenario): at 500 rps, 30% of the requests failed.
- **The outbox relay does not keep up with a single customer** from 200 rps on: the backlog grows during the load
  and takes seconds to drain afterwards. With many customers it keeps up.
- **Which component limits the throughput was not identified.** The container CPU readings of this session were not
  reliable, so none is reported. Profiling is the next step, before any change.

## Spread: many customers (current build, `69fb2c4`)

| Rate asked | Served | p50 | p95 | p99 | max | Outbox: max backlog, drain after the load |
|---:|---:|---:|---:|---:|---:|---|
| 500 | 100% | 4 | 8 | **13** | 50 | 78, 0 s |
| 750 | 100% | 4 | 10 | **16** | 45 | 154, 0 s |
| 875 | 100% | 5 | 12 | 25 | 105 | 190, 0 s |
| 1,000 | 100% | 5 | 52 | 142 | 244 | 216, 0 s |
| 2,000 | 28% | 11,372 | 18,740 | 24,486 | 29,002 | 222, 0 s |
| 3,000 | 31% | 25,313 | 62,248 | 68,641 | 69,488 | 246, 1 s |

The 500 to 1,000 rps rows are from the final series. The 2,000 and 3,000 rps rows are from an earlier series with the
same settings (10 s timeout, Kafka UI stopped).
The first series of 500 and 1,000 rps (same stack, first run of the day) gave p99 27 ms and 971 ms: **at and above
750 rps a single run is not reproducible**, and the p99 of 1,000 rps varied between 142 and 971 ms. Read the knee as
"between 750 and 1,000 rps", not as a number. An earlier attempt at 5,000 rps, before the generator was limited to 256
connections, ran out of local ports and served 30% of the requests: it says nothing about the service.

### Hot: one customer takes all the load (current build)

| Rate asked | Served | p50 | p95 | p99 | Outbox: max backlog, oldest event, drain after the load |
|---:|---:|---:|---:|---:|---|
| 200 | 100% | 4 | 6 | **8** | 1,391 events, 6 s, 6.6 s |
| 300 | 100% | 4 | 9 | **19** | 6,188 events, 20 s, 34.9 s |
| 500 | 70% | 6,970 | 10,000 | 10,001 | at least 10,000 (the service stops counting there), 33 s, 81.7 s |

Every consume of one customer takes the row lock of that customer, so they run one after the other. The ceiling is
between 300 and 500 rps, and it is the "before" number for the asynchronous usage applier (build step 4).

The events of one customer are relayed one after the other, each one acknowledged by Kafka before the next. With a
hot customer the relay falls behind already at 200 rps (backlog of 1,391 events), so the audit trail is late by
seconds, and late without bound if the load lasts. Nothing is lost, but a consumer of `customer.events.v1` sees a
hot customer's events late.

## What the outbox costs (`23ba812` against `69fb2c4`)

| Scenario | Build | Served | p95 | p99 |
|---|---|---:|---:|---:|
| Spread 750 | before the outbox | 100% | 71 | 254 |
| Spread 750 | with the outbox | 100% | 10 | 16 |
| Spread 1,000 | before the outbox | 100% | 16 | 127 |
| Spread 1,000 | with the outbox | 100% | 52 | 142 |
| Hot 300 | before the outbox | 100% | 7 | 29 |
| Hot 300 | with the outbox | 100% | 9 | 19 |
| Hot 500 | before the outbox | 100% (p50 2,772) | 4,957 | 5,006 |
| Hot 500 | with the outbox | 70% (p50 6,970) | 10,000 | 10,001 |

- **For many customers, no cost is visible**: the differences go both ways (the "before" run at 750 rps was the
  first one on a freshly started stack and was the slower), so they are noise at one run per cell. The outbox does not
  show on the nominal case.
- **For the hot customer, the outbox seems to lower the ceiling.** At 500 rps the old build served everything but
  slowly (p50 2.8 s, and the load generator's own queue is part of that), the new one failed 30% of the requests.
  This fits the extra `INSERT` held under the customer's row lock, but it is **one run each and the mechanism was not
  measured**. Repeat it before relying on it.

## Not done

- The `refusal` scenario was only run as a smoke test (200 rps).
- No repeated runs, so no confidence interval. Past 750 rps, treat every number as indicative.
- The service was not profiled: Postgres (one row lock, one commit per consume), the single `HttpServerVerticle`
  instance, the pool of 16 connections per `customer` node and the machine itself are all candidates.
- Kafka consumer lag was not measured (nothing consumes the topic yet).

## Reports

The Gatling reports of three runs are kept, as HTML (open `index.html`): [spread 750 rps](results/reports/2026-11-24-spread-750/index.html),
[hot 300 rps](results/reports/2026-11-24-hot-300/index.html) and [hot 500 rps](results/reports/2026-11-24-hot-500/index.html).
The raw `simulation.log` files were left out (several MB each).
