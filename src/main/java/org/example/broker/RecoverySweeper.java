package org.example.broker;

import org.example.persistence.Persistence;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Periodically requeues stale in-flight messages so they can be redelivered after crashes.
 */
public class RecoverySweeper {
    private final Persistence persistence;
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    private final long staleMillis = 10_000; // consider messages stale after 10s

    public RecoverySweeper(Persistence persistence) {
        this.persistence = persistence;
    }

    public void start() {
        // initial pass
        try { persistence.requeueStaleInFlight(staleMillis); } catch (Exception ignored) {}
        scheduler.scheduleWithFixedDelay(() -> {
            try {
                int moved = persistence.requeueStaleInFlight(staleMillis);
                if (moved > 0) System.out.println("RecoverySweeper requeued messages: " + moved);
                // also handle outbox requeue and eviction
                int outRe = persistence.requeueStaleOutbox(staleMillis);
                if (outRe > 0) System.out.println("RecoverySweeper requeued outbox: " + outRe);
                int evicted = persistence.evictDeliveredOutboxOlderThan(24 * 60 * 60 * 1000); // 24h default
                if (evicted > 0) System.out.println("RecoverySweeper evicted outbox rows: " + evicted);
            } catch (Exception ex) {
                System.err.println("RecoverySweeper error: " + ex.getMessage());
            }
        }, 5, 5, TimeUnit.SECONDS);
    }

    public void stop() {
        scheduler.shutdownNow();
    }
}


