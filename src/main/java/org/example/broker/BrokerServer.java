package org.example.broker;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.example.persistence.Persistence;
import org.example.protocol.Message;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.*;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Simple NIO TCP broker server.
 */
public class BrokerServer implements Runnable {
    private final int port;
    private final Persistence persistence;
    private final Map<String, ConnectionContext> connections = new ConcurrentHashMap<>();
    private final ObjectMapper mapper = new ObjectMapper();
    private DeliveryManager deliveryManager;
    private RecoverySweeper recoverySweeper;
    // server resources kept as fields so we can stop the server from another thread
    private volatile Selector selector;
    private volatile ServerSocketChannel serverChannel;

    public BrokerServer(int port, Persistence persistence) {
        this.port = port;
        this.persistence = persistence;
    }

    public void run() {
        try {
            selector = Selector.open();
            serverChannel = ServerSocketChannel.open();
            serverChannel.bind(new InetSocketAddress(port));
            serverChannel.configureBlocking(false);
            serverChannel.register(selector, SelectionKey.OP_ACCEPT);

            deliveryManager = new DeliveryManager(persistence, connections);
            deliveryManager.start();

            recoverySweeper = new RecoverySweeper(persistence);
            recoverySweeper.start();

            // mark persisted clients unavailable on startup so they must reconnect
            try {
                persistence.markAllClientsUnavailable();
            } catch (Exception ex) {
                System.err.println("Failed to mark clients unavailable on startup: " + ex.getMessage());
            }

            System.out.println("BrokerServer listening on port " + port);

            while (!Thread.currentThread().isInterrupted()) {
                selector.select();
                Iterator<SelectionKey> it = selector.selectedKeys().iterator();
                while (it.hasNext()) {
                    SelectionKey key = it.next();
                    it.remove();
                    try {
                        if (key.isAcceptable()) {
                            handleAccept(key, selector);
                        } else if (key.isReadable()) {
                            handleRead(key);
                        } else if (key.isWritable()) {
                            Object att = key.attachment();
                            if (att instanceof ConnectionContext) {
                                ConnectionContext ctx = (ConnectionContext) att;
                                ctx.handleWrite();
                            }
                        }
                    } catch (CancelledKeyException cke) {
                        // ignore
                    }
                }
            }
        } catch (ClosedSelectorException cse) {
            // expected when stopping
        } catch (IOException ex) {
            System.err.println("BrokerServer IO error: " + ex.getMessage());
        } finally {
            if (deliveryManager != null) deliveryManager.stop();
            if (recoverySweeper != null) recoverySweeper.stop();
            // close resources if still open
            try {
                if (serverChannel != null && serverChannel.isOpen()) serverChannel.close();
            } catch (IOException ignored) {}
            try {
                if (selector != null && selector.isOpen()) selector.close();
            } catch (IOException ignored) {}
        }
    }

    /**
     * Stop the broker gracefully by closing the server socket and selector.
     */
    public void stop() {
        try {
            if (serverChannel != null) serverChannel.close();
        } catch (IOException ignored) {}
        try {
            if (selector != null) selector.wakeup();
            if (selector != null) selector.close();
        } catch (IOException ignored) {}
        try {
            persistence.markAllClientsUnavailable();
        } catch (Exception ignore) {}
    }

    private void handleAccept(SelectionKey key, Selector selector) throws IOException {
        ServerSocketChannel server = (ServerSocketChannel) key.channel();
        SocketChannel client = server.accept();
        client.configureBlocking(false);
        SelectionKey clientKey = client.register(selector, SelectionKey.OP_READ);
        ConnectionContext ctx = new ConnectionContext(client, clientKey);
        clientKey.attach(ctx);
    }

    private void handleRead(SelectionKey key) {
        ConnectionContext ctx = (ConnectionContext) key.attachment();
        SocketChannel ch = (SocketChannel) key.channel();
        ByteBuffer buf = ctx.readBuffer();
        try {
            int r = ch.read(buf);
            if (r == -1) {
                closeContext(ctx);
                return;
            }
            buf.flip();
            // parse frames: 4-byte length + payload
            while (buf.remaining() >= 4) {
                buf.mark();
                int len = buf.getInt();
                if (len <= 0 || len > 10_000_000) {
                    // invalid length
                    closeContext(ctx);
                    return;
                }
                if (buf.remaining() < len) {
                    buf.reset();
                    break; // wait for more data
                }
                byte[] payload = new byte[len];
                buf.get(payload);
                handleFrame(ctx, payload);
            }
            // compact for next read
            buf.compact();
        } catch (IOException ex) {
            closeContext(ctx);
        }
    }

    private void handleFrame(ConnectionContext ctx, byte[] payload) {
        try {
            JsonNode node = mapper.readTree(payload);
            String type = node.has("type") ? node.get("type").asText() : "";
            switch (type) {
                case "register":
                    String clientId = node.get("client_id").asText();
                    ctx.setClientId(clientId);
                    connections.put(clientId, ctx);
                    try {
                        persistence.addClient(clientId);
                        // mark available
                        persistence.setClientAvailable(clientId, true);
                        // trigger immediate delivery for any pending outbox messages
                        if (deliveryManager != null) deliveryManager.onClientAvailable(clientId);
                    } catch (Exception ex) {
                        System.err.println("Failed to persist client registration: " + ex.getMessage());
                    }
                    System.out.println("Registered client " + clientId);
                    break;
                case "deregister":
                    String delId = node.get("client_id").asText();
                    // remove from active registry and persistence
                    connections.remove(delId);
                    try {
                        persistence.removeClient(delId);
                    } catch (Exception ex) {
                        System.err.println("Failed to remove client from persistence: " + ex.getMessage());
                    }
                    System.out.println("Deregistered client " + delId);
                    break;
                case "send":
                    // build message
                    String id = node.has("id") ? node.get("id").asText() : java.util.UUID.randomUUID().toString();
                    String from = node.get("from").asText();
                    String to = node.get("to").asText();
                    Long seq = node.has("seq") ? node.get("seq").asLong() : null;
                    String body = node.has("body") ? node.get("body").asText() : "";
                    Message m = new Message(id, from, to, seq, body, null);
                    boolean inserted = persistence.insertMessageWithOutbox(m);
                    // send quick ack to producer
                    JsonNode ack = mapper.createObjectNode().put("type", "send_ack").put("id", id).put("accepted", inserted);
                    sendJsonToContext(ctx, ack.toString());
                    break;
                case "ack":
                    String messageId = node.get("message_id").asText();
                    String recipient = ctx.getClientId();
                    if (recipient != null) {
                        boolean ok = persistence.markOutboxDelivered(messageId, recipient);
                        if (ok) {
                            deliveryManager.onAck(recipient, messageId);
                        }
                    }
                    break;
                default:
                    System.err.println("Unknown frame type: " + type);
            }
        } catch (Exception ex) {
            System.err.println("Failed to handle frame: " + ex);
            ex.printStackTrace();
        }
    }

    private void sendJsonToContext(ConnectionContext ctx, String json) {
        byte[] payload = json.getBytes(StandardCharsets.UTF_8);
        ByteBuffer buf = ByteBuffer.allocate(4 + payload.length);
        buf.putInt(payload.length);
        buf.put(payload);
        buf.flip();
        ctx.enqueueOutbound(buf);
    }

    private void closeContext(ConnectionContext ctx) {
        try {
            String cid = ctx.getClientId();
            if (cid != null) {
                connections.remove(cid);
                try { persistence.setClientAvailable(cid, false); } catch (Exception ignore) {}
            }
            ctx.channel().close();
        } catch (IOException e) {
            // ignore
        }
    }
}










