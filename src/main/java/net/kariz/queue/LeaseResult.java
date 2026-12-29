package net.kariz.queue;

import java.time.Instant;

/**
 * Outcome of extending a message's lease by ID.
 *
 * @param accepted false when the message is not in flight or its lease already expired
 * @param leaseUntil new lease expiration time (epoch of the server value when not accepted)
 */
public record LeaseResult(boolean accepted, Instant leaseUntil) {}
