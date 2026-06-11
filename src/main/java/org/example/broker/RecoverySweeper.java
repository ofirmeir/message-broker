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
                if (moved > 0) System.out.println("RecoverySweeper requeued " + moved + " messages");
            } catch (Exception ex) {
                System.err.println("RecoverySweeper error: " + ex.getMessage());
            }
        }, 5, 5, TimeUnit.SECONDS);
    }

    public void stop() {
        scheduler.shutdownNow();
    }
}

