package org.example.broker;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.example.persistence.Persistence;
import org.example.protocol.Message;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.*;

/**
 * DeliveryManager polls connected recipients and claims messages for them while enforcing
 * strict per-recipient ordering: only one in-flight message per recipient is allowed.
 */
public class DeliveryManager {
    private static final Logger log = LoggerFactory.getLogger(DeliveryManager.class);
    private final Persistence persistence;
    private final Map<String, ConnectionContext> connections;
    private final Map<String, String> inFlight = new ConcurrentHashMap<>(); // recipient -> messageId
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    private final ObjectMapper mapper = new ObjectMapper();

    public DeliveryManager(Persistence persistence, Map<String, ConnectionContext> connections) {
        this.persistence = persistence;
        this.connections = connections;
    }

    public void start() {
        scheduler.scheduleWithFixedDelay(this::pollAndDeliver, 100, 200, TimeUnit.MILLISECONDS);
    }

    public void stop() {
        scheduler.shutdownNow();
    }

    private void pollAndDeliver() {
        try {
            Set<String> recipients = connections.keySet();
            for (String recipient : recipients) {
                // skip if already has in-flight
                if (inFlight.containsKey(recipient)) continue;
                ConnectionContext ctx = connections.get(recipient);
                if (ctx == null) continue;
                // try to claim from outbox
                Optional<Message> opt = persistence.claimOutboxForRecipient(recipient, "worker-" + Thread.currentThread().getId());
                if (opt.isPresent()) {
                    Message m = opt.get();
                    // enqueue to connection
                    byte[] payload = mapper.writeValueAsString(m).getBytes(StandardCharsets.UTF_8);
                    ByteBuffer framed = ByteBuffer.allocate(4 + payload.length);
                    framed.putInt(payload.length);
                    framed.put(payload);
                    framed.flip();
                    ctx.enqueueOutbound(framed);
                    inFlight.put(recipient, m.getId());
                }
            }
        } catch (SQLException ex) {
            // log and continue
            log.error("SQLException in pollAndDeliver", ex);
        } catch (Exception ex) {
            log.error("Exception in pollAndDeliver", ex);
        }
    }

    public void onAck(String recipient, String messageId) {
        // Clear in-flight if messageId matches expected
        String current = inFlight.get(recipient);
        if (current != null && current.equals(messageId)) {
            // remove in-flight marker so next claim is allowed
            inFlight.remove(recipient);
            // immediately try to claim and deliver the next message for this recipient
            try {
                // call directly (synchronized inside) to avoid scheduling races
                claimAndDeliver(recipient);
            } catch (Exception ex) {
                log.error("onAck claimAndDeliver failed for recipient={}", recipient, ex);
            }
        }
    }

    /**
     * Trigger immediate delivery attempts for a specific client when it becomes available.
     */
    public void onClientAvailable(String clientId) {
        try {
            // trigger claim attempt asynchronously
            scheduler.execute(() -> {
                try { claimAndDeliver(clientId); } catch (Exception ex) { log.error("onClientAvailable claim failed for clientId={}", clientId, ex); }
            });
        } catch (Exception ex) {
            log.error("onClientAvailable failed for clientId={}", clientId, ex);
        }
    }

    /**
     * Called when a client connection is closed; clear any in-memory in-flight tracking
     * so requeued messages can be claimed.
     */
    public void onClientDisconnected(String clientId) {
        inFlight.remove(clientId);
    }

    /**
     * Handle a client disconnect atomically: clear in-memory in-flight and requeue any DB
     * in_flight outbox rows for the recipient. This avoids races between close and delivery.
     */
    public void handleDisconnect(String clientId) {
        try {
            synchronized (this) {
                inFlight.remove(clientId);
                try {
                    int moved = persistence.requeueRecipientOutbox(clientId);
                    log.debug("handleDisconnect: requeued={} for {}", moved, clientId);
                } catch (Exception ex) {
                    log.error("handleDisconnect requeue failed for clientId={}", clientId, ex);
                }
            }
        } catch (Exception ex) {
            log.error("handleDisconnect exception for clientId={}", clientId, ex);
        }
    }

    /**
     * Attempt to claim and deliver a single pending outbox message for recipient.
     * Respects single in-flight constraint.
     */
    private void deliverNextFor(String recipient) {
        // delegate to claimAndDeliver which performs synchronized claim+enqueue
        try {
            claimAndDeliver(recipient);
        } catch (Exception ex) {
            log.error("deliverNextFor exception for recipient={}", recipient, ex);
        }
    }

    /**
     * Claim and deliver a single outbox item for recipient. This method is synchronized
     * to avoid races updating the inFlight map and claiming DB rows.
     */
    private synchronized void claimAndDeliver(String recipient) {
        try {
            if (inFlight.containsKey(recipient)) return;
            ConnectionContext ctx = connections.get(recipient);
            if (ctx == null) return;
            // minimal sanity checks: ensure channel is open and clientId matches
            try {
                if (ctx.getClientId() == null || !recipient.equals(ctx.getClientId()) || !ctx.channel().isOpen()) {
                    // cannot deliver now
                    return;
                }
            } catch (Exception ex) {
                return;
            }
            Optional<Message> opt = persistence.claimOutboxForRecipient(recipient, "claim-" + recipient + "-" + System.nanoTime());
            if (opt.isPresent()) {
                Message m = opt.get();
                byte[] payload = mapper.writeValueAsString(m).getBytes(StandardCharsets.UTF_8);
                ByteBuffer framed = ByteBuffer.allocate(4 + payload.length);
                framed.putInt(payload.length);
                framed.put(payload);
                framed.flip();
                ctx.enqueueOutbound(framed);
                log.debug("claimAndDeliver: enqueued message={} to={}", m.getId(), recipient);
                inFlight.put(recipient, m.getId());
            }
        } catch (SQLException ex) {
            log.error("SQLException in claimAndDeliver for recipient={}", recipient, ex);
        } catch (Exception ex) {
            log.error("Exception in claimAndDeliver for recipient={}", recipient, ex);
        }
    }
}










