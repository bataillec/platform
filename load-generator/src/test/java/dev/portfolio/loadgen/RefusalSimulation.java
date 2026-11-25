package dev.portfolio.loadgen;

/**
 * Every consume is refused (429): a FREE_TIER customer holds 1 STORAGE_GB, and the request asks for 2. The refusal takes
 * the slow path (two more reads, and a QUOTA_EXCEEDED event in the outbox).
 */
public class RefusalSimulation extends ConsumeSimulation {
    public RefusalSimulation() {
        super(new Profile("refusal", "FREE_TIER", Settings.CUSTOMERS, "STORAGE_GB", 2, 429, 1L));
    }
}
