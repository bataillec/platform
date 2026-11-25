package dev.portfolio.loadgen;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** The few calls of the setup and of the checks around a run. Plain JDK, public API only. */
final class PlatformApi {
    private static final Pattern ID = Pattern.compile("\"id\"\\s*:\\s*\"([0-9a-fA-F-]{36})\"");
    private static final Pattern BACKLOG = Pattern.compile("\"outbox_backlog\"\\s*:\\s*(\\d+)");
    private static final Pattern OLDEST = Pattern.compile("\"outbox_oldest_age_seconds\"\\s*:\\s*(\\d+)");

    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private final String baseUrl;

    PlatformApi(String baseUrl) {
        this.baseUrl = baseUrl;
    }

    record Outbox(long backlog, long oldestAgeSeconds, boolean reported) {}

    /** Fails fast, with a message that says what to start, when the stack is not there. */
    void requireReady() {
        try {
            HttpResponse<String> r = get("/health/ready");
            if (r.statusCode() != 200) {
                throw new IllegalStateException("GET " + baseUrl + "/health/ready answered " + r.statusCode() + ": " + r.body());
            }
        } catch (IOException e) {
            throw new IllegalStateException("Cannot reach " + baseUrl + ". Start the stack: docker compose --profile apis up -d --build", e);
        }
    }

    /** The outbox backlog reported by /health/ready, or a "not reported" value for a service without an outbox. */
    Outbox outbox() {
        try {
            String body = get("/health/ready").body();
            Matcher b = BACKLOG.matcher(body);
            if (!b.find()) {
                return new Outbox(0, 0, false);
            }
            Matcher o = OLDEST.matcher(body);
            return new Outbox(Long.parseLong(b.group(1)), o.find() ? Long.parseLong(o.group(1)) : 0, true);
        } catch (IOException e) {
            return new Outbox(-1, -1, false);
        }
    }

    /** Creates {@code count} customers on a plan, in parallel, and returns their ids. */
    List<String> createSubscribedCustomers(String prefix, String plan, int count) {
        ExecutorService pool = Executors.newFixedThreadPool(16);
        try {
            List<Future<String>> futures = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                int n = i;
                futures.add(pool.submit(() -> createSubscribedCustomer(prefix + "-" + n, plan)));
            }
            List<String> ids = new ArrayList<>();
            for (Future<String> f : futures) {
                ids.add(f.get());
            }
            return ids;
        } catch (Exception e) {
            throw new IllegalStateException("Setup failed: " + e.getMessage(), e);
        } finally {
            pool.shutdownNow();
        }
    }

    private String createSubscribedCustomer(String name, String plan) throws IOException, InterruptedException {
        // The email is unique per run: a deleted customer keeps its email, and a rerun must not collide
        HttpResponse<String> created = post("/customers",
                "{\"email\":\"bench-" + Settings.RUN_ID + "-" + name + "@bench.local\",\"company_name\":\"bench " + name + "\"}");
        expect(created, 201, "POST /customers");
        Matcher m = ID.matcher(created.body());
        if (!m.find()) {
            throw new IllegalStateException("No id in " + created.body());
        }
        String id = m.group(1);
        expect(post("/customers/" + id + "/subscriptions", "{\"plan_type\":\"" + plan + "\"}"), 201, "POST subscriptions");
        return id;
    }

    private static void expect(HttpResponse<String> r, int status, String what) {
        if (r.statusCode() != status) {
            throw new IllegalStateException(what + " answered " + r.statusCode() + " instead of " + status + ": " + r.body());
        }
    }

    private HttpResponse<String> get(String path) throws IOException {
        return send(HttpRequest.newBuilder(URI.create(baseUrl + path)).timeout(Duration.ofSeconds(10)).GET().build());
    }

    private HttpResponse<String> post(String path, String json) throws IOException, InterruptedException {
        return send(HttpRequest.newBuilder(URI.create(baseUrl + path)).timeout(Duration.ofSeconds(35))
                .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(json)).build());
    }

    private HttpResponse<String> send(HttpRequest request) throws IOException {
        try {
            return http.send(request, HttpResponse.BodyHandlers.ofString());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException(e);
        }
    }
}
