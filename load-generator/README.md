# load-generator

[Gatling](https://gatling.io/) load tests of the platform. They talk to the **public HTTP API only** (default
`http://localhost:8080`), so they need no change in the services and measure the packaged stack of
`../docker-compose.yml`.

Today: the synchronous quota check of `customer-api-vertx`, `POST /customers/{id}/entitlements/consume` (Gatling), and
the usage feed of `data-stream-normalizer` (build step 3, [below](#usage-feed-for-data-stream-normalizer)).

## Run

```
# from the repository root
git submodule update --init
docker compose --profile apis up -d --build        # or: podman compose ...
docker compose stop kafka-ui                       # optional: less noise on the machine

cd load-generator
./run.sh spread                                    # 1000 rps for 2 minutes, many customers
./run.sh hot -Drate=2000 -DdurationSeconds=60      # one customer takes all the load
./run.sh refusal                                   # every consume is refused (429)
```

Java 25 and Maven are enough (`mise install` in `customer-api-vertx/` sets them up). `run.sh` forwards its other
arguments to Maven. Every knob is a system property:

| Property | Default | Meaning |
|---|---|---|
| `baseUrl` | `http://localhost:8080` | the HTTP entry point |
| `rate` | `1000` | target requests per second |
| `rampSeconds` | `30` | linear ramp from 1 to `rate` |
| `durationSeconds` | `120` | time held at `rate` |
| `customers` | `200` | customers of `spread` and `refusal` |
| `amount` | `1` | amount of each consume |
| `connections` | `256` | connections the generator keeps open: a slow service makes requests queue instead of exhausting the local ports |
| `p99Ms` | `20` | assertion: 99th percentile of the response time |
| `minSuccessPercent` | `99.9` | assertion: share of expected answers |
| `drainTimeoutSeconds` | `120` | how long to wait for the outbox to empty after the load |

A request slower than 10 s is a failure (`src/test/resources/gatling.conf`, or the environment variable
`GATLING_REQUEST_TIMEOUT_MS`).

The run fails (exit code 1) when an assertion misses. The defaults of the two assertions are the targets of
`docs/ARCHITECTURE.md` section 7.

## Scenarios

| Scenario | Who consumes | What it shows |
|---|---|---|
| `spread` | `customers` PRO customers, round robin | the nominal case: no hot row |
| `hot` | one ENTERPRISE customer | every consume serialises on one row lock (`SELECT ... FOR UPDATE`). This is the "before" number of the asynchronous usage applier (build step 4) |
| `refusal` | FREE_TIER customers asking for 2 `STORAGE_GB` of 1 | the slow path of a 429: two more reads, and a `QUOTA_EXCEEDED` event |

The customers are created through the API before the injection (`POST /customers`, `POST .../subscriptions`), with
emails unique to the run (`bench-<run>-...@bench.local`). They stay in the database: `docker compose down -v` resets it.
The run refuses to start if its quota is too small for the planned number of requests (PRO holds 100 000 calls,
ENTERPRISE 10 000 000), because the 429s would hide the result.

## What a run reports

- **Gatling**, in `target/gatling/<run>/index.html`: response times, percentiles, throughput, errors.
- **Outbox**, from `/health/ready`: the backlog is sampled every 2 s into `target/outbox-<scenario>-<run>.csv`, and after
  the load the run waits for it to drain. The summary gives the maximum backlog, the age of the oldest event and the time
  to drain. It tells whether the Kafka relay keeps up with the consume rate.
- **Event-loop warnings**: `run.sh` counts the Vert.x "has been blocked" lines of the service logs during the run
  (target 0).
- **Setup**: `target/run-info-<scenario>.txt` (machine, versions, commits, arguments), so that a number is never
  separated from the conditions that made it.

## Reading a result honestly

- The generator and the whole stack run on **one machine**. They compete for the same CPUs, so a laptop result is a
  lower bound for the service, not a limit of it. Say which machine it is.
- The model is **open**: requests arrive at the target rate whatever the service answers. Past its capacity the
  service does not slow down politely, the queue grows and everything times out. Read the *throughput that was
  served*, not only the rate that was asked for.
- Quotas are consumed for real. A second run on the same database uses new customers, so it is not affected.
- Latency measured by Gatling includes the generator's own queueing when it is saturated (`connections`).

Results of the reference runs: [results.md](results.md).

## Usage feed for `data-stream-normalizer`

Gatling has no Kafka support in its open source edition, so `UsageFeed` is a plain Java program of the same project. It
writes to `usage.raw.v1` through the host listener of the broker (`localhost:29092`), then reads `usage.recorded.v1` and
`normalizer.dlq.v1` and compares them with what it expected.

```
docker compose --profile streaming up -d      # NORMALIZER_TAG=local to use an image built in the submodule
cd load-generator
./run-usage.sh                                # 100 000 records at 5000/s
./run-usage.sh -Drate=20000 -Drecords=500000
```

The mix is seeded (`seed`), so a run is reproducible: unique valid records in the three spellings of the normalizer
README, exact duplicates of earlier records (same key, another spelling), and malformed records of six kinds, one per
error code it can be made to produce. Every `source_record_id` carries the run id, so the check ignores whatever else is
on the topics. The exit code is 1 when the number of records on `usage.recorded.v1` (and of distinct `event_id`) differs
from the number of unique valid records, or when the dead letters per `error_code` differ from the malformed ones sent.

| Property | Default | Meaning |
|---|---|---|
| `kafka` | `localhost:29092` | bootstrap servers |
| `rate` | `5000` | records sent per second (`0`: as fast as possible) |
| `records` | `100000` | records of the run |
| `customers` | `1000` | distinct customer UUIDs |
| `duplicatePercent` | `5` | share of records that repeat an earlier one |
| `malformedPercent` | `2` | share of malformed records |
| `phases` | none | `rate:seconds,...`, a run at changing rates (a burst). Replaces `rate` and `records` |
| `afterSend` | none | shell command run once everything is sent, e.g. to start the service on a filled topic |
| `drainTimeoutSeconds` | `120` | how long to wait for the outputs after the last send |
| `seed` | `42` | the random seed of the mix |

It prints the send rate, the time from the last send to the last expected output, an end to end rate, the output rate
(from the record timestamps) and, for a paced run, the latency of each phase. The services share the machine with the
generator and the broker: say so with any number.

### Benchmark

`bench-usage.sh` runs the feed against a stack of its own (compose project `dsnbench`, so the volumes of the normal
stack are kept; stop the normal stack first, the ports are the same) and adds the heap from the GC log, the peak memory
of the process and the warnings of the service.

```
NORMALIZER_TAG=main ./bench-usage.sh up          # fresh stack
NORMALIZER_TAG=main ./bench-usage.sh drain       # 1,000,000 records waiting, then the service starts (cold)
NORMALIZER_TAG=main ./bench-usage.sh warm-drain  # the same with the service paused: wait 10 minutes of traffic first
NORMALIZER_TAG=main ./bench-usage.sh feed -Dphases=4000:60,20000:60,4000:60
NORMALIZER_TAG=main ./bench-usage.sh down
```

Results: [results-normalizer.md](results-normalizer.md).
