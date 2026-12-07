# Results: normalizer benchmark, 2026-12-07

`data-stream-normalizer` from `usage.raw.v1` to `usage.recorded.v1` and `normalizer.dlq.v1`, fed by `UsageFeed` and
driven by [bench-usage.sh](bench-usage.sh). Milestone M6 of the normalizer.

## Conditions

| | |
|---|---|
| Machine | laptop, Intel Core i7-8550U (4 cores, 8 threads), 31 GB RAM, Linux 7.0, **generator and stack on the same machine**, desktop applications left open |
| Stack | `docker-compose.yml`, profile `streaming`, plus `normalizer-bench.compose.yml`: 1 normalizer, 1 Postgres 18.7, 1 Kafka 4.4.0, run through podman compose in its own project. Kafka UI not started |
| Service | built from `8c8e5a3` (same main code as the pinned `4689efd`), Temurin 25.0.5, `-Xmx512m`, G1. Defaults: parallelism 4, batch of 500 records or 100 ms |
| Topics | `usage.raw.v1` and `usage.recorded.v1` 12 partitions, `normalizer.dlq.v1` 3 |
| Load | seeded mix of usage records: three spellings of the field names, 5% duplicates, 2% malformed (six kinds), 1,000 customers picked uniformly. **No sales records** |
| Runs | three per drain scenario, **one per burst** |

**Cold and warm.** For 10 minutes after the first record of a partition, the dedup Bloom filter of that partition
answers "maybe" to everything, so every id is looked up in Postgres. A *cold* drain starts the service on a topic
already holding 1,000,000 records, on a fresh stack. A *warm* drain pauses a service that has run for more than 10
minutes, fills the topic with 1,000,000 records and unpauses it.

## Summary

| Target (`docs/ARCHITECTURE.md` section 7) | Result |
|---|---|
| At least 20,000 records/s | **Missed when cold** (about 14,000/s). **At the line when warm**: median 20,800/s of input, one of three runs below 20,000/s. No margin |
| DLQ rate visible | **Partly.** The dead letters can be counted on their topic, but the service exposes no metrics |
| Bounded heap under a 5× burst | **Met** in these runs: 272 MB of heap used at most (limit 512 MB), no full collection, no `OutOfMemoryError` |

- Every run produced exactly the expected records: every unique valid record once, every duplicate dropped, every
  malformed record on the DLQ under its `error_code`. The service logged no warning and no error.
- **A burst from 4,000 to 20,000/s is absorbed late**: p99 3.3 s during the burst, against 0.1 s before it.
- **A freshly started service is slow**: at 5,000/s, p50 was 5 s over the first 10 seconds.

## Drain: 1,000,000 records already on the topic

The time is from the first to the last output record. *Input* counts the 1,000,000 records read, *output* the 950,302
written (duplicates are dropped), of which 19,800 dead letters (1.98% of the input).

| Run | Time | Input records/s | Output records/s | Heap used, max | Resident memory, peak |
|---|---:|---:|---:|---:|---:|
| cold 1 | 72.6 s | 13,800 | 13,100 | 234 MB | 531 MB |
| cold 2 | 70.6 s | 14,200 | 13,500 | 217 MB | 480 MB |
| cold 3 | 66.6 s | 15,000 | 14,300 | 247 MB | 500 MB |
| warm 1 | 51.7 s | 19,300 | 18,400 | 231 MB | 495 MB |
| warm 2 | 48.0 s | 20,800 | 19,800 | 269 MB | 538 MB |
| warm 3 | 46.3 s | 21,600 | 20,500 | 287 MB | 565 MB |

- The gap between cold and warm is **not only the filter**: a cold run also has a JVM that has just started. The two
  effects were not separated.
- The three warm runs got faster one after the other, on the same process. Three runs do not show where it settles.
- The resident memory peak is counted since the start of the process, so the warm runs include the runs before them.

## Burst: five times the rate for one minute

On the warm service of the drains. Latency is from the moment a record was due to be sent to the timestamp of its
canonical event, so it includes any delay of the generator.

| Rates (60 s each) | Step | p50 | p99 | max |
|---|---|---:|---:|---:|
| 2,000 → 10,000 → 2,000 | 2,000/s | 57 ms | 107 ms | 223 ms |
| | 10,000/s | 37 ms | 64 ms | 114 ms |
| | 2,000/s | 57 ms | 107 ms | 121 ms |
| 4,000 → 20,000 → 4,000 | 4,000/s | 60 ms | 110 ms | 141 ms |
| | 20,000/s | 854 ms | 3,343 ms | 4,002 ms |
| | 4,000/s | 61 ms | 1,298 ms | 2,288 ms |

| Rates | Records sent | Dead letters | Heap used, max | Heap after a collection, max | Longest GC pause |
|---|---:|---:|---:|---:|---:|
| 2,000 → 10,000 → 2,000 | 840,000 | 16,558 (1.97%) | 269 MB | 90 MB | 10 ms |
| 4,000 → 20,000 → 4,000 | 1,680,000 | 33,384 (1.99%) | 272 MB | 112 MB | 14 ms |

- At 10,000/s the service keeps up. The latency is even lower than at 2,000/s, probably because a batch of 500 fills
  before its 100 ms window ends (not measured).
- At 20,000/s a backlog of a few seconds builds up, and part of it spills into the first records of the next step.
  This fits the warm drain: 20,000/s is about all the service can do on this machine.

## Right after a start

50,000 records at 5,000/s to a service started 15 seconds before, with nothing processed yet: p50 **4,975 ms**, p99
7,510 ms, max 8,454 ms. All records came out. A restart under load costs some seconds of delay.

## Not done

- No JMH benchmark of the parser or of the dedup stage: only the packaged service was measured.
- No profiling, so what limits the throughput is not known (CPU of the service, Postgres, the broker, or the machine,
  which the generator shares: it reads the outputs while the service drains).
- No run on separate machines, with more than one instance, or with other settings of parallelism and batch size.
- No skewed load (a customer or a partition taking most of the records), no sales records, no CSV or HTTP source.
- Bursts of one minute and one run each: they say nothing about hours of load.
- The target "DLQ rate visible" needs a metric from the service.

## Raw summary

The lines printed by the runs: [results/reports/2026-12-07-normalizer.txt](results/reports/2026-12-07-normalizer.txt).
