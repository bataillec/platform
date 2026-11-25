package dev.portfolio.loadgen;

/**
 * One big ENTERPRISE customer takes all the load: every consume serialises on its row lock. This is the "before" number of
 * the asynchronous usage applier (build step 4).
 */
public class HotCustomerSimulation extends ConsumeSimulation {
    public HotCustomerSimulation() {
        // ENTERPRISE: 10 000 000 API_CALLS_MONTHLY
        super(new Profile("hot", "ENTERPRISE", 1, "API_CALLS_MONTHLY", Settings.AMOUNT, 200, 10_000_000L));
    }
}
