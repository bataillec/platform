package dev.portfolio.loadgen.usage;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * Feeds {@code usage.raw.v1} with messy usage records, then checks what data-stream-normalizer made of them.
 *
 * <p>Gatling has no Kafka support in its open source edition, so this is a plain Java program of the same project. It
 * produces a known mix: unique valid records (in three spellings of the field names), exact duplicates, and malformed
 * records of known kinds. Every record carries the run id, so the expected outcome is computed up front and compared
 * with what arrives on {@code usage.recorded.v1} and on the dead-letter topic, whatever else is on those topics.
 *
 * <p>Exit code 0 when the counts match; 1 otherwise. Settings are system properties, see {@code load-generator/README.md}.
 */
public final class UsageFeed {
    private static final String BOOTSTRAP = System.getProperty("kafka", "localhost:29092");
    private static final String RAW = System.getProperty("rawTopic", "usage.raw.v1");
    private static final String RECORDED = System.getProperty("recordedTopic", "usage.recorded.v1");
    private static final String DLQ = System.getProperty("dlqTopic", "normalizer.dlq.v1");
    private static final int RATE = Integer.getInteger("rate", 5000);
    /** {@code rate:seconds,...}: a run at changing rates (a burst). Overrides {@code rate} and {@code records}. */
    private static final List<int[]> PHASES = parsePhases(System.getProperty("phases", ""));
    private static final int RECORDS = PHASES.isEmpty()
            ? Integer.getInteger("records", 100_000)
            : PHASES.stream().mapToInt(p -> p[0] * p[1]).sum();
    /** A shell command run once everything is sent, for example to start the service on a pre-filled topic. */
    private static final String AFTER_SEND = System.getProperty("afterSend", "");
    private static final int CUSTOMERS = Integer.getInteger("customers", 1000);
    private static final double DUPLICATE_PERCENT = Double.parseDouble(System.getProperty("duplicatePercent", "5"));
    private static final double MALFORMED_PERCENT = Double.parseDouble(System.getProperty("malformedPercent", "2"));
    private static final int DRAIN_TIMEOUT_SECONDS = Integer.getInteger("drainTimeoutSeconds", 120);
    private static final long SEED = Long.getLong("seed", 42L);
    private static final String RUN_ID = System.getProperty("runId", Long.toString(System.currentTimeMillis(), 36));

    private static final String[] FEATURES = {"API_CALLS_MONTHLY", "STORAGE_GB"};
    private static final String[] MALFORMED_CODES = {
        "NOT_JSON", "UNKNOWN_FEATURE", "INVALID_AMOUNT", "INVALID_CUSTOMER_ID", "MISSING_FIELD", "INVALID_TIMESTAMP"
    };
    private static final Pattern SOURCE_ID = Pattern.compile("\"source_record_id\"\\s*:\\s*\"(lg-" + RUN_ID + "-[^\"]*)\"");
    private static final Pattern EVENT_ID = Pattern.compile("\"event_id\"\\s*:\\s*\"([^\"]+)\"");
    private static final Pattern ERROR_CODE = Pattern.compile("\"error_code\"\\s*:\\s*\"([A-Z_]+)\"");

    private UsageFeed() {}

    public static void main(String[] args) throws Exception {
        Plan plan = Plan.build();
        System.out.printf("run %s: %d records to %s at %s (%d valid, %d duplicates, %d malformed)%n",
                RUN_ID, plan.total(), RAW, PHASES.isEmpty() ? RATE + "/s" : "phases " + System.getProperty("phases"),
                plan.valid, plan.duplicates, plan.malformed());

        Map<TopicPartition, Long> recordedStart = endOffsets(RECORDED);
        Map<TopicPartition, Long> dlqStart = endOffsets(DLQ);

        long startMillis = System.currentTimeMillis();
        long sendNanos = produce(plan);
        if (!AFTER_SEND.isEmpty()) {
            int exit = new ProcessBuilder("sh", "-c", AFTER_SEND).inheritIO().start().waitFor();
            if (exit != 0) {
                System.err.println("afterSend failed with exit code " + exit);
                System.exit(2);
            }
        }

        long drainStart = System.nanoTime();
        Outcome out = collect(recordedStart, dlqStart, plan);
        long drainNanos = out.reachedNanos - drainStart;

        report(plan, out, sendNanos, drainNanos);
        reportTimings(out, startMillis);
        System.exit(out.matches(plan) ? 0 : 1);
    }

    // ---- what to send -----------------------------------------------------------------------------------------

    /** The messages of a run, in sending order, and what each should become. */
    private record Plan(List<String[]> messages, long valid, long duplicates, Map<String, Long> malformedByCode) {
        long malformed() {
            return malformedByCode.values().stream().mapToLong(Long::longValue).sum();
        }

        long total() {
            return messages.size();
        }

        static Plan build() {
            Random random = new Random(SEED);
            List<UUID> customers = new ArrayList<>();
            for (int i = 0; i < CUSTOMERS; i++) {
                customers.add(new UUID(random.nextLong(), random.nextLong()));
            }
            List<String[]> messages = new ArrayList<>(RECORDS);
            List<String[]> sentValid = new ArrayList<>();
            Map<String, Long> malformed = new TreeMap<>();
            long valid = 0;
            long duplicates = 0;
            for (int n = 0; n < RECORDS; n++) {
                double roll = random.nextDouble() * 100;
                if (roll < MALFORMED_PERCENT) {
                    String code = MALFORMED_CODES[random.nextInt(MALFORMED_CODES.length)];
                    messages.add(new String[] {"lg-" + RUN_ID + "-bad-" + n, malformedRecord(code, n, customers.get(random.nextInt(CUSTOMERS)), random)});
                    malformed.merge(code, 1L, Long::sum);
                } else if (roll < MALFORMED_PERCENT + DUPLICATE_PERCENT && !sentValid.isEmpty()) {
                    // Same source id and key: lands in the same partition, which is the case the dedup stage covers.
                    String[] original = sentValid.get(random.nextInt(sentValid.size()));
                    messages.add(new String[] {original[0], respell(original, random)});
                    duplicates++;
                } else {
                    String sourceId = "lg-" + RUN_ID + "-" + n;
                    UUID customer = customers.get(random.nextInt(CUSTOMERS));
                    String feature = FEATURES[random.nextInt(FEATURES.length)];
                    long amount = 1 + random.nextInt(1000);
                    long at = Instant.now().getEpochSecond() - random.nextInt(3600);
                    String[] message = {sourceId, validRecord(random.nextInt(3), sourceId, customer, feature, amount, at), customer + "|" + feature + "|" + amount + "|" + at};
                    messages.add(message);
                    if (sentValid.size() < 10_000) {
                        sentValid.add(message);
                    }
                    valid++;
                }
            }
            return new Plan(messages, valid, duplicates, malformed);
        }

        /** The same record in another spelling of the field names. */
        private static String respell(String[] original, Random random) {
            String[] parts = original[2].split("\\|");
            return validRecord(random.nextInt(3), original[0], UUID.fromString(parts[0]), parts[1], Long.parseLong(parts[2]), Long.parseLong(parts[3]));
        }

        /** The three spellings of the normalizer README: canonical, camelCase with aliases, and spreadsheet-style. */
        private static String validRecord(int variant, String sourceId, UUID customer, String feature, long amount, long epochSeconds) {
            return switch (variant) {
                case 0 -> "{\"customer_id\":\"%s\",\"feature_key\":\"%s\",\"amount\":%d,\"occurred_at\":\"%s\",\"source_record_id\":\"%s\"}"
                        .formatted(customer, feature, amount, Instant.ofEpochSecond(epochSeconds), sourceId);
                case 1 -> "{\"customerId\":\"%s\",\"feature\":\"%s\",\"quantity\":\"%s\",\"timestamp\":%d,\"id\":\"%s\"}"
                        .formatted(customer.toString().toUpperCase(), feature.toLowerCase().replace('_', '-'), String.format(java.util.Locale.ROOT, "%,d", amount), epochSeconds, sourceId);
                default -> "{\"Account\":\"%s\",\"Metric\":\"%s\",\"Value\":\" %d.0 \",\"time\":%d,\"id\":\"%s\"}"
                        .formatted(customer, feature.toLowerCase().replace('_', ' '), amount, epochSeconds * 1000, sourceId);
            };
        }

        private static String malformedRecord(String code, int n, UUID customer, Random random) {
            String id = "lg-" + RUN_ID + "-bad-" + n;
            String now = Instant.now().toString();
            return switch (code) {
                case "NOT_JSON" -> "this is not json " + id;
                case "UNKNOWN_FEATURE" -> "{\"customer_id\":\"%s\",\"feature_key\":\"TELEPORTS\",\"amount\":1,\"occurred_at\":\"%s\",\"source_record_id\":\"%s\"}".formatted(customer, now, id);
                case "INVALID_AMOUNT" -> "{\"customer_id\":\"%s\",\"feature_key\":\"STORAGE_GB\",\"amount\":12.5,\"occurred_at\":\"%s\",\"source_record_id\":\"%s\"}".formatted(customer, now, id);
                case "INVALID_CUSTOMER_ID" -> "{\"customer_id\":\"not-a-uuid\",\"feature_key\":\"STORAGE_GB\",\"amount\":1,\"occurred_at\":\"%s\",\"source_record_id\":\"%s\"}".formatted(now, id);
                case "MISSING_FIELD" -> "{\"customer_id\":\"%s\",\"feature_key\":\"STORAGE_GB\",\"occurred_at\":\"%s\",\"source_record_id\":\"%s\"}".formatted(customer, now, id);
                default -> "{\"customer_id\":\"%s\",\"feature_key\":\"STORAGE_GB\",\"amount\":1,\"occurred_at\":\"yesterday-ish\",\"source_record_id\":\"%s\"}".formatted(customer, id);
            };
        }
    }

    // ---- producing --------------------------------------------------------------------------------------------

    /** Sends the plan at {@code RATE} per second and waits for every acknowledgement. Returns the time it took. */
    private static long produce(Plan plan) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.LINGER_MS_CONFIG, "5");
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        AtomicLong failed = new AtomicLong();
        long start = System.nanoTime();
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            long n = 0;
            for (String[] message : plan.messages()) {
                long offset = dueNanos(n);
                if (offset > 0) {
                    long wait;
                    while ((wait = start + offset - System.nanoTime()) > 0) {
                        // sleep rather than spin: the generator shares the CPUs with the service it measures
                        LockSupport.parkNanos(wait);
                    }
                }
                producer.send(new ProducerRecord<>(RAW, message[0], message[1]), (metadata, error) -> {
                    if (error != null) {
                        failed.incrementAndGet();
                    }
                });
                n++;
            }
            producer.flush();
        }
        long took = System.nanoTime() - start;
        if (failed.get() > 0) {
            System.err.println(failed.get() + " sends failed");
            System.exit(2);
        }
        return took;
    }

    private static List<int[]> parsePhases(String spec) {
        List<int[]> phases = new ArrayList<>();
        for (String phase : spec.split(",")) {
            if (!phase.isBlank()) {
                String[] parts = phase.trim().split(":");
                phases.add(new int[] {Integer.parseInt(parts[0]), Integer.parseInt(parts[1])});
            }
        }
        return phases;
    }

    /** When record {@code n} is due, from the start of the sending. 0 when the rate is unlimited. */
    private static long dueNanos(long n) {
        if (PHASES.isEmpty()) {
            return RATE > 0 ? n * 1_000_000_000L / RATE : 0;
        }
        long before = 0;
        long elapsed = 0;
        for (int[] phase : PHASES) {
            long count = (long) phase[0] * phase[1];
            if (n < before + count) {
                return elapsed + (n - before) * 1_000_000_000L / phase[0];
            }
            before += count;
            elapsed += phase[1] * 1_000_000_000L;
        }
        return elapsed;
    }

    // ---- checking ---------------------------------------------------------------------------------------------

    private record Outcome(long recorded, long distinctEventIds, long distinctSourceIds, Map<String, Long> dlqByCode, long reachedNanos,
            Span recordedSpan, Span dlqSpan, List<long[]> arrivals) {
        boolean matches(Plan plan) {
            return recorded == plan.valid && distinctEventIds == plan.valid && distinctSourceIds == plan.valid
                    && dlqByCode.equals(plan.malformedByCode);
        }
    }

    /** First and last timestamp of the records of this run on a topic. */
    private static final class Span {
        long first = Long.MAX_VALUE;
        long last;
        long count;

        void add(long timestamp) {
            first = Math.min(first, timestamp);
            last = Math.max(last, timestamp);
            count++;
        }

        double seconds() {
            return count == 0 ? 0 : (last - first) / 1000.0;
        }
    }

    private static Map<TopicPartition, Long> endOffsets(String topic) throws Exception {
        try (KafkaConsumer<String, String> consumer = consumer()) {
            List<TopicPartition> partitions = consumer.partitionsFor(topic).stream()
                    .map(info -> new TopicPartition(topic, info.partition())).toList();
            return Map.copyOf(consumer.endOffsets(partitions));
        }
    }

    /** Reads both output topics from where they were before the run, until the counts are reached or the timeout passes. */
    private static Outcome collect(Map<TopicPartition, Long> recordedStart, Map<TopicPartition, Long> dlqStart, Plan plan) {
        Set<String> eventIds = new HashSet<>();
        Set<String> sourceIds = new HashSet<>();
        Map<String, Long> dlq = new TreeMap<>();
        long recorded = 0;
        long dlqCount = 0;
        long deadline = System.nanoTime() + Duration.ofSeconds(DRAIN_TIMEOUT_SECONDS).toNanos();
        long reached = 0;
        Span recordedSpan = new Span();
        Span dlqSpan = new Span();
        // {index of the record in the plan, timestamp of its canonical event}
        List<long[]> arrivals = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = consumer()) {
            List<TopicPartition> all = new ArrayList<>(recordedStart.keySet());
            all.addAll(dlqStart.keySet());
            consumer.assign(all);
            for (Map.Entry<TopicPartition, Long> e : recordedStart.entrySet()) {
                consumer.seek(e.getKey(), e.getValue());
            }
            for (Map.Entry<TopicPartition, Long> e : dlqStart.entrySet()) {
                consumer.seek(e.getKey(), e.getValue());
            }
            // Keep reading a little after the expected counts, so an unexpected extra record is seen too.
            long quietUntil = 0;
            while (System.nanoTime() < deadline) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(200))) {
                    String value = record.value();
                    if (record.topic().equals(RECORDED)) {
                        Matcher source = SOURCE_ID.matcher(value);
                        if (source.find()) {
                            recorded++;
                            sourceIds.add(source.group(1));
                            recordedSpan.add(record.timestamp());
                            String sourceId = source.group(1);
                            arrivals.add(new long[] {Long.parseLong(sourceId.substring(sourceId.lastIndexOf('-') + 1)), record.timestamp()});
                            Matcher id = EVENT_ID.matcher(value);
                            if (id.find()) {
                                eventIds.add(id.group(1));
                            }
                        }
                    } else if (value.contains("lg-" + RUN_ID + "-")) {
                        dlqCount++;
                        dlqSpan.add(record.timestamp());
                        Matcher code = ERROR_CODE.matcher(value);
                        dlq.merge(code.find() ? code.group(1) : "?", 1L, Long::sum);
                    }
                }
                if (recorded >= plan.valid && dlqCount >= plan.malformed()) {
                    if (quietUntil == 0) {
                        reached = System.nanoTime();
                        quietUntil = System.nanoTime() + Duration.ofSeconds(3).toNanos();
                    } else if (System.nanoTime() > quietUntil) {
                        break;
                    }
                }
            }
        }
        return new Outcome(recorded, eventIds.size(), sourceIds.size(), dlq, reached == 0 ? System.nanoTime() : reached,
                recordedSpan, dlqSpan, arrivals);
    }

    private static KafkaConsumer<String, String> consumer() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "5000");
        return new KafkaConsumer<>(props);
    }

    /**
     * Output throughput from the record timestamps, and when the sending was paced, the time from the moment a record was
     * due to its canonical event, per phase.
     */
    private static void reportTimings(Outcome out, long startMillis) {
        Span all = new Span();
        all.first = Math.min(out.recordedSpan.first, out.dlqSpan.first);
        all.last = Math.max(out.recordedSpan.last, out.dlqSpan.last);
        all.count = out.recordedSpan.count + out.dlqSpan.count;
        if (all.seconds() == 0) {
            return;
        }
        System.out.printf("output:             %d records written in %.1f s (%.0f/s), of which %d dead letters (%.0f/s)%n",
                all.count, all.seconds(), all.count / all.seconds(), out.dlqSpan.count, out.dlqSpan.count / all.seconds());
        if (!AFTER_SEND.isEmpty() || (PHASES.isEmpty() && RATE <= 0)) {
            return;
        }
        List<int[]> phases = PHASES.isEmpty() ? List.of(new int[] {RATE, (int) Math.ceil((double) RECORDS / RATE)}) : PHASES;
        long before = 0;
        for (int[] phase : phases) {
            long from = before;
            long to = before + (long) phase[0] * phase[1];
            long[] latencies = out.arrivals.stream().filter(a -> a[0] >= from && a[0] < to)
                    .mapToLong(a -> a[1] - startMillis - dueNanos(a[0]) / 1_000_000L).sorted().toArray();
            if (latencies.length > 0) {
                System.out.printf("latency at %6d/s for %3d s: p50 %d ms, p99 %d ms, max %d ms%n", phase[0], phase[1],
                        latencies[latencies.length / 2], latencies[(int) (latencies.length * 0.99)], latencies[latencies.length - 1]);
            }
            before = to;
        }
    }

    private static void report(Plan plan, Outcome out, long sendNanos, long drainNanos) {
        double sendSeconds = sendNanos / 1e9;
        double totalSeconds = (sendNanos + drainNanos) / 1e9;
        System.out.println();
        System.out.println("== Result of run " + RUN_ID);
        System.out.printf("sent:               %d records in %.1f s (%.0f/s)%n", plan.total(), sendSeconds, plan.total() / sendSeconds);
        System.out.printf("usage.recorded.v1:  %d records, %d distinct event_id, %d distinct source ids (expected %d each)%n",
                out.recorded, out.distinctEventIds, out.distinctSourceIds, plan.valid);
        System.out.printf("dead letters:       %s (expected %s)%n", out.dlqByCode, plan.malformedByCode);
        System.out.printf("last output seen %.1f s after the last send; end to end %.0f records/s%n", drainNanos / 1e9, plan.total() / totalSeconds);
        System.out.println(out.matches(plan) ? "OK: the outcome is the expected one" : "FAILED: the outcome differs from the expected one");
    }
}
