package dev.portfolio.loadgen;

import java.io.IOException;
import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;

/**
 * Samples the outbox backlog of /health/ready while a run is going, into a CSV, then measures how long the relay needs to
 * empty it once the load has stopped. It answers: does the Kafka relay keep up with the consume rate?
 */
final class OutboxWatch {
    private final PlatformApi api;
    private final Path csv;
    private volatile boolean running = true;
    private volatile long maxBacklog;
    private volatile long maxOldestAge;
    private volatile boolean reported;
    private Thread sampler;

    OutboxWatch(PlatformApi api, String name) {
        this.api = api;
        this.csv = Path.of("target", "outbox-" + name + "-" + Settings.RUN_ID + ".csv");
    }

    void start() {
        try {
            Files.createDirectories(csv.getParent());
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
        sampler = new Thread(this::sample, "outbox-watch");
        sampler.setDaemon(true);
        sampler.start();
    }

    private void sample() {
        try (PrintWriter out = new PrintWriter(Files.newBufferedWriter(csv))) {
            out.println("time,outbox_backlog,outbox_oldest_age_seconds");
            while (running) {
                record(out, api.outbox());
                Thread.sleep(2000);
            }
        } catch (IOException e) {
            System.err.println("outbox-watch: " + e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void record(PrintWriter out, PlatformApi.Outbox o) {
        reported |= o.reported();
        if (o.reported() && o.backlog() >= 0) {
            maxBacklog = Math.max(maxBacklog, o.backlog());
            maxOldestAge = Math.max(maxOldestAge, o.oldestAgeSeconds());
        }
        out.println(Instant.now() + "," + o.backlog() + "," + o.oldestAgeSeconds());
        out.flush();
    }

    /** Stops sampling, waits for the backlog to reach 0, and returns the lines of the summary. */
    String finish() {
        running = false;
        try {
            sampler.join(5000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (!reported) {
            return "outbox: not reported by /health/ready (a service without an outbox)";
        }
        long start = System.nanoTime();
        PlatformApi.Outbox o = api.outbox();
        while (o.backlog() > 0 && (System.nanoTime() - start) / 1_000_000_000L < Settings.DRAIN_TIMEOUT_SECONDS) {
            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            o = api.outbox();
            maxBacklog = Math.max(maxBacklog, o.backlog());
        }
        double drained = (System.nanoTime() - start) / 1e9;
        String end = o.backlog() == 0
                ? String.format("drained %.1f s after the end of the load", drained)
                : "NOT drained after " + Settings.DRAIN_TIMEOUT_SECONDS + " s, backlog still " + o.backlog();
        return "outbox: max backlog " + maxBacklog + " events, max age of the oldest " + maxOldestAge + " s, " + end
                + " (samples: " + csv + ")";
    }
}
