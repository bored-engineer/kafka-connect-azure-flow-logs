package com.github.boredengineer.kafka.connect.azure.flowlogs;

import java.util.List;

/** Operations on a queue notification. Each lease is scoped to one delivery of the message. */
interface PullTransport {

    record Lease(String id, String token, byte[] payload, long timestamp, long expiresAt) {}

    List<Lease> receive(int limit);

    /** Returns false if the lease was lost. */
    boolean acknowledge(Lease lease);

    /** Returns the renewed lease, or null if it was lost. Queue Storage may issue a new receipt. */
    Lease renew(Lease lease);
}
