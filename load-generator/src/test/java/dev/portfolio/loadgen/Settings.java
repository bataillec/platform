package dev.portfolio.loadgen;

/** Every knob is a system property, so a run is described by its command line (and by the summary it prints). */
final class Settings {
    /** The HTTP entry point of customer-api-vertx. */
    static final String BASE_URL = System.getProperty("baseUrl", "http://localhost:8080");
    /** Target arrival rate of consume requests, per second. */
    static final int RATE = Integer.getInteger("rate", 1000);
    static final int RAMP_SECONDS = Integer.getInteger("rampSeconds", 30);
    static final int DURATION_SECONDS = Integer.getInteger("durationSeconds", 120);
    /** Number of customers of the spread scenario. */
    static final int CUSTOMERS = Integer.getInteger("customers", 200);
    static final int AMOUNT = Integer.getInteger("amount", 1);
    /** Connections the generator keeps to the service. Bounded: a slow service must queue requests, not exhaust local ports. */
    static final int CONNECTIONS = Integer.getInteger("connections", 256);
    /** Assertions: the targets of docs/ARCHITECTURE.md section 7. */
    static final int P99_MS = Integer.getInteger("p99Ms", 20);
    static final double MIN_SUCCESS_PERCENT = Double.parseDouble(System.getProperty("minSuccessPercent", "99.9"));
    /** Seconds to wait for the outbox to drain after the run. */
    static final int DRAIN_TIMEOUT_SECONDS = Integer.getInteger("drainTimeoutSeconds", 120);
    /** Distinguishes the customers (emails) of one run from the ones of the previous runs. */
    static final String RUN_ID = Long.toString(System.currentTimeMillis(), 36);

    private Settings() {}

    /** Requests of the whole run, ramp included: what the quotas have to absorb. */
    static long totalRequests() {
        return (long) RATE * RAMP_SECONDS / 2 + (long) RATE * DURATION_SECONDS;
    }
}
