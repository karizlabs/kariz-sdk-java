package net.kariz.queue;

import java.time.Instant;
import java.util.Objects;

/**
 * Outcome of extending a message's lease by ID.
 */
public final class LeaseResult {
    private final boolean accepted;
    private final Instant leaseUntil;

    public LeaseResult(boolean accepted, Instant leaseUntil) {
        this.accepted = accepted;
        this.leaseUntil = leaseUntil;
    }

    /** False when the message is not in flight or its lease already expired. */
    public boolean accepted() {
        return accepted;
    }

    /** New lease expiration time (epoch of the server value when not accepted). */
    public Instant leaseUntil() {
        return leaseUntil;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof LeaseResult)) return false;
        LeaseResult that = (LeaseResult) o;
        return accepted == that.accepted && Objects.equals(leaseUntil, that.leaseUntil);
    }

    @Override
    public int hashCode() {
        return Objects.hash(accepted, leaseUntil);
    }

    @Override
    public String toString() {
        return "LeaseResult[accepted=" + accepted + ", leaseUntil=" + leaseUntil + "]";
    }
}
