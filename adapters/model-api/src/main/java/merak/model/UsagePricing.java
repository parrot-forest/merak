package merak.model;

/** Provider pricing is host-supplied, never silently inferred from another model's price list. */
@FunctionalInterface
public interface UsagePricing {
    long costMicros(long inputTokens, long outputTokens);
}
