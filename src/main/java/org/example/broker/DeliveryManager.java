package org.example.broker;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.example.persistence.Persistence;
import org.example.protocol.Message;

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
                // try to claim
                Optional<Message> opt = persistence.claimNextMessageForRecipient(recipient, "worker-" + Thread.currentThread().getId());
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
            System.err.println("DeliveryManager SQLException: " + ex.getMessage());
        } catch (Exception ex) {
            System.err.println("DeliveryManager exception: " + ex.getMessage());
        }
    }

    public void onAck(String recipient, String messageId) {
        // Clear in-flight if messageId matches expected
        String current = inFlight.get(recipient);
        if (current != null && current.equals(messageId)) {
            inFlight.remove(recipient);
        }
    }
}

