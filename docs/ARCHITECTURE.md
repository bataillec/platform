# Portfolio Architecture — "Subscription & Usage Data Platform"

> One coherent ecosystem instead of four unrelated demos. Every repo is a
> service in the same fictional SaaS company, so a recruiter can follow one
> event from an HTTP call, through Kafka, into a Spark gold table.

Status: **in progress** (updated 2026-12-09). Build step 1 (`customer-api-vertx` v1) is done and
linked as a submodule; build step 3 (`data-stream-normalizer`) has its milestones M0 to M7 done (M3, the feed, lives in `load-generator`) and is linked too;
the other steps are not started. Sections 12 and 14 list where the built services differ from this plan.

---

## 1. The story (what a reviewer should understand in 30 seconds)

A B2B SaaS company sells plans (`FREE_TIER`, `PRO`, `ENTERPRISE`) with usage
quotas. The platform has to:

1. Serve **low-latency, high-throughput APIs** for customers, subscriptions and
   quota checks (Vert.x, non-blocking end to end).
2. **Ingest messy usage and sales data** from several sources in real time,
   normalize it, deduplicate it and route bad records to a DLQ (ZIO Streams + Kafka).
3. **Apply usage asynchronously at volume** back onto quotas without hot-row
   contention (Vert.x Kafka consumer, micro-batched).
4. **Compute business analytics in batch** over hundreds of millions of rows
   (Spark + Delta Lake): MRR, churn, usage vs. quota, revenue anomalies.
5. **Bill customers** from subscription and usage events (ZIO 2, typed errors).

Each repo stands on its own (own README, tests, CI, benchmark), and a
`platform` repo wires them together with one `docker compose up`.

---

## 2. Repositories and bounded contexts

| Repo | Bounded context | Owns (system of record) | Stack | CV signal |
|---|---|---|---|---|
| `platform` (umbrella) | — | Contracts (OpenAPI, JSON Schema), docker-compose, load generator, dashboards, this doc | Docker Compose, JSON Schema, Gatling | System thinking, contract-first design |
| `customer-api-vertx` **(v1 done)** | Customers & Entitlements | `customers`, `subscriptions`, `entitlements`, `plan_quotas` tables; `customer.events.v1` topic | Scala 3, **Vert.x 5.2**, Maven, vertx-pg-client, vertx-kafka-client, Hazelcast cluster event bus | Core expertise: verticles, event loop, reactive PG, clustered event bus, transactional outbox, Testcontainers + Cucumber e2e (5k rps benchmark still to do) |
| `data-stream-normalizer` | Ingestion | `usage.recorded.v1`, `sales.transaction.v1`, `normalizer.dlq.v1` topics | Scala 3, ZIO 2, ZIO Streams, ZIO Kafka, FastParse | Streaming, backpressure, dedup, DLQ, exactly-once-ish semantics |
| `sales-analytics-spark` | Analytics | Delta tables (bronze/silver/gold) on MinIO (S3) | Scala 2.13, Spark 3.5, Delta Lake | Distributed volumetric processing, skew handling, partitioning |
| `billing-service-zio` *(see decision D1)* | Billing | `invoices`, `invoice_lines` tables; `billing.invoice.v1` topic | Scala 3, ZIO 2, ZIO HTTP or Tapir, Skunk/Doobie, ZLayer | Modern FP, typed domain errors, layered DI |

> Spark is the one place where Scala 2.13 is the pragmatic choice (Spark 3.5
> publishes 2.13 artifacts; Spark 4 Scala 3 support is still not first-class).
> Saying that explicitly in the README is itself a good signal.

### Ownership rules

- A service **only writes its own tables**. Cross-context data moves through
  Kafka events, never shared database access.
- The Spark job is the one exception that *reads* Postgres (a nightly JDBC
  snapshot of dimensions), read-only, from a replica-style read role.

---

## 3. Communication: Vert.x EventBus *and* Kafka (decision)

**Decision: Kafka between services, Vert.x EventBus inside a service.**

| Concern | Vert.x EventBus (local) | Kafka |
|---|---|---|
| Scope | Inside one JVM / one service | Between services |
| Durability | None (fire-and-forget, lost on crash) | Replicated log, replayable |
| Replay for Spark / new consumers | No | Yes (retention, compaction) |
| Ordering | Per handler | Per partition (keyed by `customer_id`) |
| Latency | µs | ms |

Why not a **clustered** EventBus (Hazelcast/Infinispan) between services? It
couples deployments to one cluster manager, offers no persistence, and nothing
downstream (Spark, ZIO) can read it. Using both, each where it fits, is the
stronger story to tell in an interview.

**Broker choice:** Apache Kafka 3.x in **KRaft** mode (no ZooKeeper) +
no schema registry for now. Events are **JSON** validated against **JSON Schema**
files (draft 2020-12) kept in `platform/contracts/events/`; each producer and
consumer validates against them in contract tests, and schema changes must be
backward compatible (additive, optional fields only), checked in CI.
Migrating to Avro + Schema Registry is tracked as future work (section 10).

### 3.1 Topics

| Topic | Key | Partitions (local) | Retention | Producer → consumers |
|---|---|---|---|---|
| `customer.events.v1` | `customer_id` | 6 | 30d, `delete` policy (**not** compacted, see below) | customer-api → billing, spark |
| `usage.raw.v1` | source id | 12 | 3d | load generator / external → normalizer |
| `usage.recorded.v1` | `customer_id` | 12 | 7d | normalizer → customer-api (quota applier), spark, billing |
| `sales.transaction.v1` | `customer_id` | 6 | 30d | normalizer → spark, billing |
| `normalizer.dlq.v1` | source id | 3 | 14d | normalizer → (ops, replay tool) |
| `billing.invoice.v1` | `customer_id` | 6 | 30d | billing → spark |

**Why `customer.events.v1` is not compacted:** it is an event log (created, plan changed, quota exceeded), not a
state topic. Compaction by `customer_id` would eventually keep one event per customer and drop the history the
billing and Spark consumers need. `docker-compose.yml` creates it with 6 partitions and 30 days of retention.

Envelope fields on every event: `event_id` (UUID, idempotency key),
`event_type`, `occurred_at`, `producer`, `schema_version`, plus a W3C
`traceparent` Kafka header for end-to-end tracing. Schemas live in
[`events/`](../contracts/events/) (JSON Schema).

---

## 4. Data flow

```mermaid
flowchart LR
  subgraph Clients
    C1[API clients]
    GEN[Load generator]
    SRC[CSV drops / webhooks / log files]
  end

  subgraph customer-api-vertx
    HTTP[HttpServerVerticle xN] -- local EventBus --> SVC[CustomerServiceVerticle]
    SVC --> PG1[(Postgres: customers)]
    SVC -- same TX --> OUT[(outbox table)]
    RELAY[AuditVerticle: outbox relay] --> OUT
    QA[UsageApplierVerticle]
  end

  subgraph data-stream-normalizer
    ING[Sources: Kafka raw / HTTP / files] --> PARSE[FastParse + validate]
    PARSE --> DEDUP[Dedup window]
    DEDUP --> SINK[Canonical producer]
    PARSE -- invalid --> DLQ[DLQ producer]
  end

  subgraph Kafka
    T1[[customer.events.v1]]
    T2[[usage.raw.v1]]
    T3[[usage.recorded.v1]]
    T4[[sales.transaction.v1]]
    T5[[normalizer.dlq.v1]]
    T6[[billing.invoice.v1]]
  end

  subgraph billing-service-zio
    BILL[Invoice engine] --> PG2[(Postgres: billing)]
  end

  subgraph sales-analytics-spark
    BR[Bronze ingest<br/>Kafka → Delta, availableNow] --> SI[Silver: cleaned, joined]
    SI --> GO[Gold: MRR, churn, usage vs quota, anomalies]
  end

  C1 --> HTTP
  GEN --> T2
  GEN --> HTTP
  SRC --> ING
  T2 --> ING
  RELAY --> T1
  SINK --> T3
  SINK --> T4
  DLQ --> T5
  T3 --> QA
  QA --> PG1
  T1 --> BILL
  T3 --> BILL
  BILL --> T6
  T1 --> BR
  T3 --> BR
  T4 --> BR
  T6 --> BR
  BR --> S3[(MinIO / Delta Lake)]
```

### 4.1 Two paths for quota consumption (the high-volume centrepiece)

1. **Synchronous check** — `POST /customers/{id}/entitlements/consume`.
   One atomic conditional `UPDATE … WHERE consumed + $amount <= allocated
   RETURNING …`. Strongly consistent, used when the caller must know *now*.
2. **Asynchronous metering** — usage arrives as events on `usage.recorded.v1`.
   `UsageApplierVerticle` consumes in batches (e.g. 500 records or 200 ms),
   **aggregates per `(customer_id, feature_key)` in memory**, then issues one
   `UPDATE` per key in a single transaction and commits offsets *after* the DB
   commit. Idempotency: processed `event_id`s go into a
   `processed_events(event_id PK, processed_at)` table inside the same
   transaction (`INSERT … ON CONFLICT DO NOTHING`), pruned daily.

Why this matters: at 5k events/s for one big ENTERPRISE customer, path 1
serialises on a single row lock; path 2 turns 5,000 row updates into ~25.
The Gatling report comparing both is the headline benchmark of the repo.

### 4.2 Transactional outbox (replaces fire-and-forget audit)

> **Built** in `customer-api-vertx` (2026-11-24), with these differences from the design below: the relay is the
> existing `AuditVerticle`, not an `OutboxRelayVerticle`; it reads in `id` order under a Postgres **advisory lock**
> (one leader at a time, the others stand by) instead of `SKIP LOCKED`, because `SKIP LOCKED` would let a later row of
> a customer overtake an earlier one; it polls every 200 ms, batches of 100, without `LISTEN/NOTIFY`; sent rows are
> pruned after 7 days; `/health/ready` reports the backlog. There is no `AuditLogVerticle`.

The current spec's RG-05 publishes audit events on the local EventBus after the
DB write: if the JVM dies in between, the event is lost. Instead:

- Write the domain change **and** an `outbox` row in the same PG transaction.
- `OutboxRelayVerticle` polls `SELECT … FOR UPDATE SKIP LOCKED LIMIT 500`,
  produces to Kafka (idempotent producer, `acks=all`), marks rows sent.
  Optionally wake it with `LISTEN/NOTIFY` (supported by vertx-pg-client) to cut
  latency without busy polling.
- `AuditLogVerticle` stays, but now as a local EventBus consumer for logs
  only; the durable audit trail is Kafka.

### 4.3 Normalizer pipeline (ZIO Streams)

```
sources (merge) → parse (FastParse, mapZIOPar) → validate (typed errors)
  → dedup (keyed window) → route: valid ⇒ canonical topics, invalid ⇒ DLQ
  → commit offsets in batches (ZIO Kafka Committer, aggregateAsync)
```

- **Backpressure:** bounded buffers end to end; `mapZIOPar(n)` with `n` from
  config; HTTP ingest returns `503 + Retry-After` when the internal queue is full.
- **Dedup:** two tiers. A per-partition in-memory **time-bucketed Bloom filter**
  (rotate every 10 min, keep 2 buckets) for the hot path, backed by a Postgres
  `seen_events` check only when the Bloom filter says "maybe". Deterministic
  `event_id` = UUIDv5(source, source_record_id) makes re-ingested files
  idempotent.
- **DLQ:** original payload + error code + source offset + stack-free reason,
  so a `replay` CLI can re-inject fixed records.
- **Delivery semantics:** at-least-once to Kafka + idempotent consumers
  downstream. Mention Kafka transactions as a considered-and-rejected option
  (more complexity, consumers are idempotent anyway).

### 4.4 Spark analytics (medallion)

| Layer | Content | Partitioning | Notes |
|---|---|---|---|
| Bronze | Raw JSON events from Kafka, as-is | `ingest_date`, `topic` | Structured Streaming with `Trigger.AvailableNow` — a batch job that remembers offsets in its checkpoint |
| Silver | Typed `Dataset[UsageEvent]`, `Dataset[SalesTx]`, deduped, joined with customer/plan dims (JDBC snapshot) | `event_date` | `MERGE INTO` on `event_id` for idempotent reloads |
| Gold | `mrr_monthly`, `churn_monthly`, `usage_vs_quota_daily`, `revenue_anomalies` | `month` | Anomaly = robust z-score (median/MAD) per customer segment |

Big-data techniques to *show* (each with a before/after Spark UI screenshot in
the README): **salting** of the ENTERPRISE-heavy join key (the generator makes
1% of customers produce 60% of usage on purpose), AQE skew-join comparison,
broadcast of plan dims, `OPTIMIZE … ZORDER BY (customer_id)`, partition pruning.
Target dataset: **≥100M usage rows** generated locally (~5–8 GB Parquet).

### 4.5 Billing (ZIO)

Consumes `customer.events.v1` (plan changes) and `usage.recorded.v1`
(overage), keeps a per-customer billing period, closes it on schedule, emits
`billing.invoice.v1`. Domain errors as a sealed ADT
(`PlanNotFound | PeriodAlreadyClosed | …`) in the `E` channel; services wired by
`ZLayer`; `ZIO.foreachPar` for period closing across customers.

---

## 5. API design principles (all HTTP services)

- **Contract-first:** the OpenAPI file in [`openapi/`](../contracts/openapi/) is the source
  of truth; CI lints it (Redocly) and the Vert.x service validates requests
  against it with `vertx-openapi` / `RouterBuilder`. The ZIO service uses Tapir
  and CI diffs its generated spec against the committed one.
- **Versioning:** URI major version (`/api/v1`), additive changes only within v1.
- **Errors:** RFC 9457 `application/problem+json` with a stable `code`
  (`QUOTA_EXCEEDED`, `EMAIL_ALREADY_EXISTS`, …) and `trace_id`.
- **Idempotency:** `Idempotency-Key` header on every non-idempotent `POST`
  (customers, subscriptions, consume). Stored 24h with the response; a replay
  with a different body returns `422`.
- **Concurrency control:** `ETag` / `If-Match` on `PATCH` customer.
- **Pagination:** cursor-based (`?limit=&cursor=`), opaque base64 cursor, `next_cursor` in body.
- **Naming:** `snake_case` JSON, plural resource nouns, sub-resources for
  ownership (`/customers/{id}/subscriptions`).
- **Created resources:** `201` + `Location` header.
- **Ops endpoints:** `/health/live`, `/health/ready` (checks PG + Kafka), `/metrics` (Prometheus).

---

## 6. Review of the existing `customer-api-vertx` specs

The specs in `customer-api-vertx/` are a good base. Things the architecture
changes or fixes:

| # | Spec today | Problem | Proposal |
|---|---|---|---|
| 1 | `UNIQUE (customer_id, status)` on `subscriptions` | Blocks a customer from ever having two `CANCELED` rows, so the 2nd plan change fails | Partial unique index `CREATE UNIQUE INDEX … ON subscriptions(customer_id) WHERE status = 'ACTIVE'` |
| 2 | Says sbt 1.9+, then ships a Maven `pom.xml` | Contradiction | **sbt** for all repos (Scala norm, multi-module, sbt-gatling, sbt-native-packager) |
| 3 | Vert.x 4.5.1 | Vert.x 5 is the current major (Future-only API, no callbacks) | Vert.x 5.x; the Future-only API also simplifies the Scala adapter |
| 4 | `CustomerServiceVerticle` as worker | Its I/O is non-blocking; a worker wastes threads and hides event-loop discipline | Standard verticle; only genuinely blocking code (Flyway at boot) via `executeBlocking` |
| 5 | `consumeQuota` returns `None` for both "not found" and "exceeded" | Can't return 404 vs 429 correctly | CTE returning a discriminator, or a second lookup on the miss path only |
| 6 | `case AsyncResult.succeeded(res)` | Does not compile (no such extractor) | Convert to `scala.concurrent.Future` once, or use `onSuccess/onFailure` |
| 7 | RG-05 via local EventBus publish | Lost on crash (see §4.2) | Transactional outbox → Kafka |
| 8 | `subscribe` returns `200` with `subscription_id` | Inconsistent with other resources | `201` + `Location`, field `id` |
| 9 | `idx_customers_email`, `idx_entitlements_lookup` | Duplicate the indexes the UNIQUE constraints already create | Drop them |
| 10 | Jackson for Scala 3 enums | jackson-module-scala needs extra work for Scala 3 enums | Either `jackson-module-scala3-enum` or switch to **jsoniter-scala** (faster, compile-time codecs, nice benchmark story) |
| 11 | No idempotency on `/consume` | Client retries double-count usage | `Idempotency-Key` (see §5) |
| 12 | Event bus `request` with `JsonObject` | JSON round-trip inside one JVM | Register a local `MessageCodec` for case classes; measure the difference |

---

## 7. Cross-cutting

- **Observability:** Micrometer → Prometheus → Grafana (one dashboard per
  service + one "platform" dashboard: rps, p99, consumer lag, DLQ rate,
  outbox backlog). OpenTelemetry traces with `traceparent` propagated over
  HTTP and Kafka headers, viewed in Jaeger.
- **Config:** Typesafe/HOCON (Vert.x: `vertx-config`, ZIO: `zio-config`),
  overridable by env vars, 12-factor.
- **Testing pyramid:** unit (pure domain), integration with Testcontainers
  (Postgres, Kafka), contract tests against the OpenAPI file and JSON Schemas,
  Spark transformation tests on small DataFrames, Gatling load tests in a
  separate sbt config, not in CI.
- **CI (OneDev build spec per repo):** `scalafmtCheck`, compile with
  `-Werror`, tests, OpenAPI lint, Docker image build. Badges in each README.
- **Local runtime:** `platform/docker-compose.yml` with Postgres 16, Kafka
  (KRaft), MinIO, Prometheus, Grafana, Jaeger; each service's
  image added behind compose profiles (`--profile apis`, `--profile streaming`).

### Performance targets (to measure and publish, not claim)

| Service | Target |
|---|---|
| customer-api `/consume` (sync) | 5,000 rps, p99 < 20 ms on a laptop, 0 event-loop blocked warnings |
| customer-api usage applier | ≥ 20,000 events/s applied, consumer lag recovers < 30 s after a 1M-event burst |
| normalizer | ≥ 20,000 records/s, DLQ rate visible, bounded heap under a 5× burst |
| spark | 100M rows bronze→gold in a documented time, with and without salting |

---

## 8. Build order

Each step ends with something demo-able and pushable, so the portfolio
looks good even if later steps slip.

| Step | Deliverable | Done when |
|---|---|---|
| 0 | `platform` repo: compose stack, `portfolio-contracts` artifact (JSON Schemas, OpenAPI), CI template, this doc | `docker compose up` gives a healthy Kafka + PG; schemas validated in CI |
| 1 | **Done** (2026-11). `customer-api-vertx` v1: customers, subscriptions, entitlements, sync consume, problem+json. **Not delivered:** idempotency (see section 12) | Testcontainers suite green (unit, integration, Cucumber e2e on the packaged image), OpenAPI validation on, 85% coverage gate, CI with GHCR publish. README has setup and test docs, but not curl examples |
| 2 | `customer-api-vertx` outbox → `customer.events.v1` + Gatling sync benchmark | Events visible in Kafka; Gatling report committed. **Outbox and the Gatling benchmark done (2026-11-24)**. The 5,000 rps target is **not reached**: see section 13 |
| 3 | `data-stream-normalizer`: Kafka raw + file sources, FastParse, DLQ, dedup | Fed by load generator; DLQ + dedup proven by tests |
| 4 | `customer-api-vertx` `UsageApplierVerticle` + sync vs async benchmark | Headline benchmark table in README |
| 5 | `sales-analytics-spark`: bronze/silver/gold + salting comparison | 100M-row run documented with Spark UI screenshots |
| 6 | `billing-service-zio` | Invoices emitted from real event flow |
| 7 | Polish: Grafana dashboards, tracing across all hops, architecture diagram in each README, a clear portfolio presentation (public mirror later, if wanted) | One trace spans HTTP → Kafka → applier |

---

## 9. Open decisions

- **D1 — Role of the ZIO service.** Proposed: turn `customer-api-zio` into
  `billing-service-zio` (a distinct bounded context). **Confirmed by Cam (2026-10-05).**
- **D2 — Repo layout.** **Decided:** every project is its own monorepo
  (sbt multi-module inside: e.g. `domain`, `app`, `benchmarks`). `platform` is a
  separate repo that links all the others as **git submodules** (pinned commits)
  and owns compose, contracts, load generator and dashboards.
- **D3 — Event format.** **Decided:** JSON Schema for now, Avro deferred (section 10).
- **D4 — Contract ownership.** **Decided (2026-11-24):** `customer-api-vertx/src/main/resources/openapi.yaml` is the
  source of truth for the customer API. `contracts/openapi/customer-api.v1.yaml` is a copy of it, refreshed by hand
  (`cp customer-api-vertx/src/main/resources/openapi.yaml contracts/openapi/customer-api.v1.yaml`) whenever the
  submodule pin moves. This replaces the "platform owns the contracts and services consume the artifact" rule of
  section 11 for the OpenAPI files. The event JSON Schemas stay owned by `platform/contracts/events/`, written to
  match what the producer really emits.
- **D5 — Build tool and CI.** **Decided (2026-11-24):** Maven and GitHub Actions, as in `customer-api-vertx`. This
  supersedes the sbt and OneDev statements of sections 6, 7 and 11 and step 0 of section 8; `portfolio-contracts`
  publishing to OneDev is dropped for now. The Scala 2.13 Spark repo can use Maven too.

## 10. Future improvements

- **Avro + Schema Registry** for events: compatibility enforced by the broker
  side registry, compact binary payloads, better Spark/Kafka tooling. The
  JSON Schemas in `events/` are the migration source; `event_id`/envelope
  fields are already Avro-friendly. Draft Avro versions of both events were
  prototyped and are kept in `events/avro-draft/`.

## 11. Repo layout

```
platform/                      (git submodules below)
├── contracts/                 openapi/, events/ (JSON Schema)
├── docker-compose.yml
├── load-generator/            Gatling (Maven), see its README
├── customer-api-vertx/     -> submodule (present, pinned at 262f7fc)
├── data-stream-normalizer/ -> submodule (present, M7, pinned at 032a748)
├── sales-analytics-spark/  -> submodule (not created yet)
└── billing-service-zio/    -> submodule (not created yet)
```

### Shared contracts as a platform deliverable (decided)

`platform` **publishes** the contracts as a versioned artifact, and each
project **consumes** that artifact; no project owns or copies contract files.

- **Artifact:** `portfolio-contracts`, semver-versioned, built and released
  from `platform/contracts/` (OpenAPI files + JSON Schemas, plus generated
  Scala case classes / codecs for the events).
- **Consumption:** each project declares a normal dependency on a pinned
  version (e.g. sbt `"com.portfolio" %% "portfolio-contracts" % "1.2.0"`), so
  every repo still builds standalone and upgrades are explicit commits.
- **Compatibility:** CI in `platform` blocks breaking changes within a major
  version (OpenAPI diff + JSON Schema backward-compatibility check).
- **Publishing target:** the private OneDev instance (decided by Cam, 2026-10-05).
  Nothing is published to GitHub for now. OneDev hosts the git repos and
  submodule links; for the artifact, check at step 0 whether OneDev's package
  registry covers Maven/sbt, otherwise use `publishLocal` or a small private
  Maven repository next to OneDev.
- **CI:** GitHub Actions no longer applies; pipelines are defined as OneDev
  build specs (`.onedev-buildspec.yml`) running the same checks (scalafmt,
  tests, contract diffs).

---

## 12. As built: `customer-api-vertx` v1

Linked as a submodule at `customer-api-vertx/`, pinned to commit `262f7fc` (public repo,
<https://github.com/bataillec/customer-api-vertx>). Its own docs have the detail: `README.md` for setup, tests and
CI, `docs/ARCHITECTURE.md` for C4 diagrams, sequence diagrams and the schema. Update the pin with
`git submodule update --remote customer-api-vertx` and commit it.

### What it is

One image, three kinds of process, each running one verticle: `HttpServerVerticle` (validates against OpenAPI,
maps replies to HTTP), `CustomerVerticle` (rules and SQL, any number of instances) and `AuditVerticle` (the outbox
relay: reads unsent events from Postgres and writes them to Kafka). They talk over a **Hazelcast-clustered Vert.x event bus**. Postgres 18 is the store (Flyway migrations V1 to
V7, V7 being the `outbox` table), and Kafka 4.4 (KRaft) receives the audit events.

- **Topic produced:** `customer.events.v1`, key `customer_id`, envelope v1 with the five event types of
  `customer-event.v1.schema.json` (`CUSTOMER_CREATED`, `CUSTOMER_UPDATED`, `SUBSCRIPTION_CHANGED`, `QUOTA_EXCEEDED`, `QUOTA_CONSUMED`).
- **Plans and feature keys that exist today:** `FREE_TIER`, `PRO`, `ENTERPRISE`, with `API_CALLS_MONTHLY` (resets
  on the 1st, UTC) and `STORAGE_GB` (never resets). The usage generator and the normalizer must use these
  `feature_key` values.
- **Tests:** unit, Testcontainers integration (migrations, SQL, Kafka audit, resilience, three-node cluster) and 18
  Cucumber scenarios against the packaged image (`mvn verify -Pe2e`).

### Where it differs from this plan

| # | Plan | As built | Consequence |
|---|---|---|---|
| 1 | Section 3 rejects a clustered event bus, and says the event bus stays inside one service | Matches in spirit: the cluster is inside the service, not between services. Kafka is the only inter-service path | No change. Note that Hazelcast has no auth or TLS (the service README lists it as a known limitation) |
| 2 | Transactional outbox, `OutboxRelayVerticle` (4.2, step 2) | **Done** (issue #21). Each event is a row of the `outbox` table written in the transaction of its change, and `AuditVerticle` relays the rows to Kafka (see the note in 4.2) | Delivery is at-least-once: consumers deduplicate on `event_id` |
| 3 | `Idempotency-Key` on every `POST`, `ETag`/`If-Match` on `PATCH` (section 5) | Neither. A retried `consume` after a 504 can double count. Timeouts do not cancel the work in the customer verticle | Add with step 2 or 4. Until then, a 504 on consume means "outcome unknown" |
| 4 | URI prefix `/api/v1` | Routes are at the root: `/customers`, `/plans`, `/health/*`, `/openapi.json` | Resolved by D4: the contract in `contracts/openapi/` is now the service's file, so it has no prefix either. Section 5's `/api/v1` rule is not applied yet |
| 5 | `/metrics` (Prometheus), OpenTelemetry, `traceparent` Kafka header | Not present. Problem responses carry a `trace_id`, and `/health/live` and `/health/ready` exist | Observability is step 7 |
| 6 | sbt, OneDev build spec | Maven (Java 25, Scala 3), GitHub Actions, image published to GHCR (`ghcr.io/bataillec/customer-api-vertx`) | Resolved by D5. The platform compose builds the image from the submodule |
| 7 | Postgres 16, Kafka 3.x | Postgres 18.7, Kafka 4.4.0 | Resolved: the platform `docker-compose.yml` uses the same versions |
| 8 | `subscribe` returns `201` + `Location`, partial unique index on `ACTIVE`, list uses cursor pagination, RFC 9457 problems | Done as planned (review items 1, 5, 8 and 9 of section 6, plus section 5) | None |
| 9 | Review item 10: jsoniter-scala or the Scala 3 enum module | Jackson codec (`JsonSupport`) | Fine, but the "jsoniter-scala" benchmark story is gone unless it is added later |
| 10 | Review item 12: local `MessageCodec` for case classes | JSON strings over the event bus, which a clustered bus needs anyway | Closed: not worth measuring on a clustered bus |
| 11 | Review item 2: sbt for all repos | Maven for this one | Resolved by D5 |

### The `customer.events.v1` format, as really emitted

Checked in the code and on a running stack (2026-11-24, at commit `69fb2c4`). The schema in
`contracts/events/customer-event.v1.schema.json` describes exactly this, and the real events validate against it.

- **Record:** key = `customer_id` as a plain string, value = a JSON object as a string, **no Kafka headers** (so no
  `traceparent`). `acks=all`, idempotent producer, a single relay at a time, so the order per customer is kept.
- **Envelope fields on every event:** `event_id` (random UUID), `event_type`, `occurred_at` (ISO-8601 UTC with
  nanoseconds, e.g. `2026-11-24T21:07:44.663507534Z`), `producer` = `customer-api`, `schema_version` = `1`,
  `customer_id`. The version was **not** bumped when the format changed: nothing consumed the topic yet.
- **Absent fields are left out**, never `null`. The payload goes through a Postgres `JSONB` column, so the order of
  the keys in the JSON is not the order of writing: do not depend on it.

| `event_type` | Emitted when | Extra fields |
|---|---|---|
| `CUSTOMER_CREATED` | `POST /customers` succeeds | none: no email, no company name |
| `CUSTOMER_UPDATED` | any `PATCH /customers/{id}` that succeeds, including a soft delete | `old_status`, `new_status` (always both, real values), `company_name` (stored value after the update, absent if the customer has none) |
| `SUBSCRIPTION_CHANGED` | `POST /customers/{id}/subscriptions` succeeds | `plan_type`, and `previous_plan_type` unless it is the first subscription |
| `QUOTA_EXCEEDED` | a consume is refused for lack of quota (429) | `feature_key` |
| `QUOTA_CONSUMED` | `POST /customers/{id}/entitlements/consume` succeeds (200) | `feature_key`, `amount` (integer, >= 1), `consumed_quota` (total after the call), `allocated_quota` |

What a consumer must know:

1. **At-least-once.** An event is written in the transaction of its change, so a rolled back change leaves no event
   and a committed one is not lost, even if the process dies or Kafka is down for a while. A crash between the Kafka
   acknowledgement and the `sent_at` update publishes a row twice, with the same `event_id`: deduplicate on it.
2. **Order is per customer only** (one key, one partition). There is no order between customers.
3. **`CUSTOMER_UPDATED` is emitted for every successful `PATCH`**, also when the status does not change
   (`old_status` equals `new_status`, for example a rename).
4. **A refused consume keeps its `QUOTA_EXCEEDED` event** although the request fails. Other failures (404, 409) emit
   nothing.
5. **`QUOTA_CONSUMED` is an audit event, not a metering feed.** It costs one `INSERT` in the consume transaction.
   Usage and revenue at volume still come from `usage.recorded.v1`, which it does not replace.
6. **An event does not carry the whole new state** (no email, no entitlements). A consumer that needs it has to call
   the API or keep its own state from the events.
7. The Avro drafts in `contracts/events/avro-draft/` were written for the planned format and do not match this
   one. They are not updated.

### Not delivered from step 1

Idempotency (row 3), curl examples in the README, and the `/metrics` endpoint. Everything else in the step 1 "done
when" column is met.

---

## 13. Measured: the consume endpoint (2026-11-24, hot customer repeated 2026-12-09)

First benchmark, by `load-generator/` (Gatling, Maven, public API only). Full tables, conditions and caveats:
[`load-generator/results.md`](../load-generator/results.md). One run per cell, on a laptop (i7-8550U, 4 cores) that also
ran the generator and the whole stack, so these are **lower bounds for the service**, not its limits.

| Question | Answer |
|---|---|
| Target of section 7: 5,000 rps, p99 < 20 ms | **Not reached.** p99 < 20 ms up to 750 rps (many customers). Degraded at 875 to 1,000 rps. Collapse from 2,000 rps (about 70% of the requests fail) |
| Event-loop-blocked warnings | 0 in every run |
| One hot customer (build step 4's "before") | about 300 rps. 30% of the requests fail at 500 rps |
| Does the outbox keep up? | With many customers, yes (backlog under 250 events). With one hot customer, **it did not on 2026-11-24**: the backlog grew from 200 rps on (1,391 events, then 6,188 at 300 rps), and events were seconds late. **Since `customer-api-vertx` #41 it does**: under 100 events at 200, 300 and 500 rps (re-run 2026-12-09, two runs each, with a control build of the same day) |
| Did #41 change the hot customer's consume latency? | Not for the better, and possibly for the worse at 500 rps (48 to 51% served, control 63 to 72%). Two runs per cell: an indication. The November latency numbers were not reproduced by either build on 2026-12-09. See [`results.md`](../load-generator/results.md#re-run-after-the-relay-change-2026-12-09) |
| Cost of the outbox (`23ba812` against `69fb2c4`) | Not visible with many customers. Possibly a lower ceiling for the hot customer, from one run each: to be repeated |
| Bottleneck | **Not identified.** No reliable CPU data, no profile. Candidates: the row lock and commit in Postgres, the single `HttpServerVerticle`, the pool of 16 connections per node, the machine |

What follows from it:

1. ~~The relay sends the events of one customer one after the other.~~ It did on 2026-11-24, which limited a hot
   customer's audit trail to under 200 events per second. `customer-api-vertx` #41 (2026-12-09) removed the wait: a
   batch is sent without waiting between records, the idempotent producer (5 requests in flight) keeps the order, and
   on a failure a customer's rows are sent again from the failed one, so a later row can be published twice (consumers
   deduplicate on `event_id` anyway). Measured effect: see the table above and `results.md`.
2. The asynchronous usage applier of step 4 is justified by a number now: one customer cannot go much beyond 300 rps
   synchronously on this machine.
3. Before optimising anything, profile (a Gatling run with the Postgres statistics and a JFR recording of the services).

---

## 14. As built: `data-stream-normalizer` M1 to M7

Linked as a submodule at `data-stream-normalizer/`, pinned to commit `032a748` (public repo,
<https://github.com/bataillec/data-stream-normalizer>). Its README has setup, the raw record variants and the DLQ format.
Milestones M1, M2, M4, M5, M6 and M7 of its plan exist, and M3 (the feed) lives here, in `load-generator`. Where it differs from section 4.3:

| Plan | As built |
|---|---|
| Sources merged (Kafka, files, HTTP) | Done (M4), all three feed the same parse, dedup and write path. Kafka raw JSON (`usage.raw.v1`); CSV files dropped in a folder (`source` = `CSV`, polled every 5 s, no multi-line fields); `POST /ingest` on port 8081 (`source` = `HTTP`). Log files (`source` = `LOG`) are not built |
| HTTP ingest answers `503 + Retry-After` when the queue is full | Done. `202 {"accepted":n}` means **queued, not durable**: the records reach Kafka afterwards, and are lost if the process crashes before that. A client that loses the response posts again (ids are stable, dedup drops the repeats). `503` is all or nothing, at 10,000 records accepted and not yet acknowledged by Kafka. A Kafka outage fills the queue, so clients see `503`. `400` for a body that is not JSON, `413` above 1 MiB. No health endpoint |
| CSV files | A file is moved to `processed/` when all its rows were acknowledged, to `failed/` when it has no usable header, and stays (read again) if Kafka fails. Without an `id` column the record id is `<file>:<line>`, so the same file dropped again produces the same `event_id`s and dedup drops them. Bad rows go to the DLQ (`INVALID_CSV` is the new code) and are **written to the DLQ again** when the file is dropped again, since only valid events are deduplicated |
| Sales on `sales.transaction.v1` (M5) | Sales share `usage.raw.v1` with usage: `record_type` `sale` or `refund` routes to the sales topic, `usage` or none is usage, anything else goes to the DLQ. **Kafka only**: sales over CSV or HTTP are dead-lettered (`SALES_NOT_ACCEPTED`). `amount_minor` is a positive integer for both types, `currency` is on an allow-list (`EUR`, `USD`, `GBP`), and a transaction id is required (no content hash). Sales `event_id`s have their own UUIDv5 namespace and include the transaction type |
| DLQ keys | Kafka: the source key. CSV: the file name (`source_topic` = `csv:<file>`, `source_offset` = line number). HTTP: `X-Source-Id`, default `http`, with a sequence number that restarts at 0 with the process |
| Dedup with Bloom filter buckets and Postgres `seen_events` | Done (M2). A Bloom filter per source partition (two buckets, rotated every 10 minutes) answers "never seen"; only a "maybe" is checked in the `seen_events` table of the `normalizer` database (rows purged after 3 days). A filter younger than one bucket answers "maybe" to everything, so after a restart every id goes to Postgres. Ids are recorded after the Kafka write is acknowledged and before the offsets are committed. When Postgres is down the service continues on the in-memory tier, so duplicates can get through: they carry the same `event_id` (UUIDv5 of `KAFKA:<source_record_id>`) and the consumers still have to deduplicate. The window is per partition: the same record under two different keys can land in two partitions and is then missed once the filters are warm |
| `source_record_id` may be null | Required, and a string. When the raw record has none, the service uses a SHA-256 hash (first 16 bytes, hex) of customer, feature, amount and time. Two legitimately identical records then collapse into one. The schema `usage-recorded.v1` was changed in place (no `null`, required), as nothing consumes the topic yet |
| `customer_id` could be resolved from other keys | Not resolved: it must already be a UUID, otherwise the record goes to the DLQ (`INVALID_CUSTOMER_ID`) |
| `feature_key` free text up to 100 characters | Allow-list in the service configuration (`API_CALLS_MONTHLY`, `STORAGE_GB`), written in upper case with `_`. An unknown key goes to the DLQ (`UNKNOWN_FEATURE`) |
| Offsets committed in batches after the write | As planned: records are written in batches (500 records or 100 ms), then their offsets are committed. At-least-once, and the `event_id` is stable on a replay |
| DLQ record | JSON with `error_code`, `reason`, `source_topic`, `source_partition`, `source_offset`, `failed_at`, the original `payload`, and `source_key` and `traceparent` when present. Twelve error codes, listed in the service README. `normalizer.dlq.v1` has no JSON Schema yet |
| A `replay` CLI re-injects fixed records | Done (M7), as `replay export` and `replay send` of the service binary. `send` refuses a record the normalizer would reject again, and puts the others on `usage.raw.v1`. A replayed record therefore has `source` = `KAFKA`, also when it first came over CSV or HTTP, and a sale refused with `SALES_NOT_ACCEPTED` is then accepted. Nothing is removed from the DLQ |

Proven by an integration test with a real Kafka (Testcontainers): valid records arrive on `usage.recorded.v1` and
validate against the JSON Schema (with format checks), invalid ones arrive on the DLQ with their original payload, the
committed offsets cover every record, and a record sent twice produces one output, and re-reading the whole raw topic with an empty filter (a restart) produces no new output. Another test sends usage and sales together and validates the sales events against `sales-transaction.v1`. The tests use copies of the
schemas, kept in the service repo; refresh them when the schemas here change.

**Fed by the load generator (M3).** `load-generator/run-usage.sh` produces a seeded mix (valid records in three spellings,
5% duplicates, 2% malformed of six kinds) and checks the outputs by count: valid records once on `usage.recorded.v1`, every
duplicate dropped, each malformed kind on the DLQ under its `error_code`. It passed at 2,000/s (20,000 records) and at
20,000/s (500,000 records: 465,391 valid, 23,000 duplicates dropped, 9,837 dead letters, all exact).

**Benchmark (M6, 2026-12-07)**, details in [`load-generator/results-normalizer.md`](../load-generator/results-normalizer.md).
One laptop for generator, broker, Postgres and service. Against the targets of section 7: 20,000 records/s is **missed
just after a start** (about 14,000/s) and **only at the line once warm** (median 20,800/s of input over three runs); the
heap stays bounded under a 5× burst (272 MB used at most, 512 MB allowed); the DLQ rate can only be read from the topic,
because the service exposes no metrics. No JMH benchmark and no profiling were done.

**Compose.** `kafka-init` now creates the four topics of section 3.1, and `docker compose --profile streaming up -d`
starts the service from its GHCR image, with the CSV source on (drop folder `./data/normalizer-csv` on the host, overridable with
`NORMALIZER_CSV_DIR`) and `POST /ingest` published on `localhost:8081` (`NORMALIZER_HTTP_PORT`). The image runs as a non-root
system user, so a `normalizer-init` job (root, same image) makes the folder world-writable before the service starts;
files created by the service in `processed/` and `failed/` belong to that user on the host. Drop CSV files by writing them elsewhere
and renaming them into the folder. The `postgres-init` job creates the `normalizer` role and database in the shared Postgres (idempotent, also on an existing volume); the service creates its own table with Flyway. `load-generator/run-usage.sh` feeds `usage.raw.v1`.

**Replaying dead letters** in this stack, with the file in `./replay` on the host (create the folder first):

```
docker compose --profile streaming run --rm --no-deps --user 0 -v "$PWD/replay:/replay" normalizer replay export /replay/dead.jsonl
# edit replay/dead.jsonl, then the same command with: replay send /replay/dead.jsonl
```

`--user 0` is for rootless Podman, where it is your own user on the host (tried on 2026-12-08). With a rootful Docker
Engine use `--user "$(id -u)"` instead (not tried).
