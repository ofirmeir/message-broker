package org.example.broker;

import org.example.persistence.Persistence;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Periodically requeues stale in-flight messages so they can be redelivered after crashes.
 */
public class RecoverySweeper {
    private static final Logger log = LoggerFactory.getLogger(RecoverySweeper.class);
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
                if (moved > 0) log.debug("requeued messages: {}", moved);
                // also handle outbox requeue and eviction
                int outRe = persistence.requeueStaleOutbox(staleMillis);
                if (outRe > 0) log.debug("requeued outbox: {}", outRe);
                int evicted = persistence.evictDeliveredOutboxOlderThan(24 * 60 * 60 * 1000); // 24h default
                if (evicted > 0) log.debug("evicted outbox rows: {}", evicted);
            } catch (Exception ex) {
                log.error("RecoverySweeper error", ex);
            }
        }, 5, 5, TimeUnit.SECONDS);
    }

    public void stop() {
        scheduler.shutdownNow();
    }
}


