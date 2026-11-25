package dev.portfolio.loadgen;

import static io.gatling.javaapi.core.CoreDsl.*;
import static io.gatling.javaapi.http.HttpDsl.*;

import io.gatling.javaapi.core.ScenarioBuilder;
import io.gatling.javaapi.core.Simulation;
import io.gatling.javaapi.http.HttpProtocolBuilder;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Stream;

/**
 * Open-model load on POST /customers/{id}/entitlements/consume: ramp up to {@code rate} requests per second, then hold it.
 * The customers are created through the public API in the setup, before the injection, on the plan of the profile.
 */
abstract class ConsumeSimulation extends Simulation {

    /** What a scenario varies: who consumes, what, and which answer is the expected one. */
    record Profile(String name, String plan, int customers, String featureKey, int amount, int expectedStatus, long quotaPerCustomer) {}

    private final PlatformApi api = new PlatformApi(Settings.BASE_URL);
    private final Profile profile;
    private final OutboxWatch watch;
    private volatile List<String> customerIds = List.of();

    /** Runs once, before the injection: checks the stack, creates the customers, starts sampling the outbox. */
    @Override
    public void before() {
        Profile p = profile;
        api.requireReady();
        checkQuota(p);
        System.out.printf("%n== %s: creating %d customer(s) on %s ...%n", p.name(), p.customers(), p.plan());
        customerIds = api.createSubscribedCustomers(p.name(), p.plan(), p.customers());
        watch.start();
        System.out.printf("== %s: %d customers ready, injecting %d rps (ramp %d s, then %d s)%n",
                p.name(), customerIds.size(), Settings.RATE, Settings.RAMP_SECONDS, Settings.DURATION_SECONDS);
    }

    /** Runs once, after the injection: waits for the outbox to drain and prints the summary of the run. */
    @Override
    public void after() {
        Profile p = profile;
        String outbox = watch.finish();
        String summary = String.format(
                "scenario %s | plan %s | customers %d | rate %d rps | ramp %d s | duration %d s | amount %d | expected status %d%n%s%n",
                p.name(), p.plan(), p.customers(), Settings.RATE, Settings.RAMP_SECONDS, Settings.DURATION_SECONDS,
                p.amount(), p.expectedStatus(), outbox);
        System.out.printf("%n== SUMMARY%n%s", summary);
        try {
            Files.createDirectories(Path.of("target"));
            Files.writeString(Path.of("target", "summary-" + p.name() + "-" + Settings.RUN_ID + ".txt"), summary);
        } catch (IOException e) {
            System.err.println("Cannot write the summary: " + e);
        }
    }

    protected ConsumeSimulation(Profile p) {
        this.profile = p;
        this.watch = new OutboxWatch(api, p.name());

        HttpProtocolBuilder protocol = http.baseUrl(Settings.BASE_URL)
                .acceptHeader("application/json")
                .contentTypeHeader("application/json")
                .shareConnections()
                .maxConnectionsPerHost(Settings.CONNECTIONS)
                .disableCaching();

        // One customer per request, round robin. The list is filled by before(), which runs before the first call
        AtomicInteger next = new AtomicInteger();
        Supplier<Map<String, Object>> pick = () -> Map.of("customerId", customerIds.get(Math.floorMod(next.getAndIncrement(), customerIds.size())));
        Iterator<Map<String, Object>> feeder = Stream.generate(pick).iterator();

        String body = "{\"feature_key\":\"" + p.featureKey() + "\",\"amount\":" + p.amount() + "}";
        ScenarioBuilder scn = scenario(p.name())
                .feed(feeder)
                .exec(http("consume")
                        .post("/customers/#{customerId}/entitlements/consume")
                        .body(StringBody(body))
                        .check(status().is(p.expectedStatus())));

        setUp(scn.injectOpen(
                        rampUsersPerSec(1).to(Settings.RATE).during(Settings.RAMP_SECONDS),
                        constantUsersPerSec(Settings.RATE).during(Settings.DURATION_SECONDS)))
                .protocols(protocol)
                .assertions(
                        global().successfulRequests().percent().gte(Settings.MIN_SUCCESS_PERCENT),
                        global().responseTime().percentile(99).lt(Settings.P99_MS));
    }

    /** A run that exhausts a quota ends in 429s that are not the ones expected: refuse to start it instead. */
    private static void checkQuota(Profile p) {
        if (p.expectedStatus() != 200) {
            return;
        }
        long needed = Settings.totalRequests() * p.amount();
        long available = p.quotaPerCustomer() * p.customers();
        if (needed > available * 9 / 10) {
            throw new IllegalStateException(String.format(
                    "The run consumes %,d %s but the %d customer(s) hold %,d: raise -Dcustomers, or lower -Drate/-DdurationSeconds",
                    needed, p.featureKey(), p.customers(), available));
        }
    }
}
