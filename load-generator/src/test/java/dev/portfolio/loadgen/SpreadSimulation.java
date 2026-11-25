package dev.portfolio.loadgen;

/** Nominal case: the load is spread over many PRO customers, so no row is hot. */
public class SpreadSimulation extends ConsumeSimulation {
    public SpreadSimulation() {
        // PRO: 100 000 API_CALLS_MONTHLY, seeded by the migration V2
        super(new Profile("spread", "PRO", Settings.CUSTOMERS, "API_CALLS_MONTHLY", Settings.AMOUNT, 200, 100_000L));
    }
}
