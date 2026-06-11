package org.example.broker;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.SocketChannel;
import java.util.ArrayDeque;
import java.util.Queue;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Holds per-connection state: read buffer, outbound queue and client id.
 */
@SuppressWarnings("resource")
public class ConnectionContext {
    private static final Logger log = LoggerFactory.getLogger(ConnectionContext.class);
    private final SocketChannel channel;
    private final SelectionKey key;
    private final ByteBuffer readBuffer = ByteBuffer.allocate(8192);
    private final Queue<ByteBuffer> outbound = new ArrayDeque<>();
    private volatile String clientId;

    public ConnectionContext(SocketChannel channel, SelectionKey key) {
        this.channel = channel;
        this.key = key;
    }

    public SocketChannel channel() { return channel; }
    public SelectionKey key() { return key; }

    public ByteBuffer readBuffer() { return readBuffer; }

    @SuppressWarnings("resource")
    public synchronized void enqueueOutbound(ByteBuffer buf) {
        // clone buffer to decouple position from caller
        ByteBuffer copy = ByteBuffer.allocate(buf.remaining());
        copy.put(buf);
        copy.flip();
        outbound.add(copy);
        log.debug("enqueueOutbound: queued bytes={} for key={} clientId={}", copy.remaining(), key, clientId);
        // ensure OP_WRITE is set if key still valid
        try {
            if (key != null && key.isValid()) {
                key.interestOps(key.interestOps() | SelectionKey.OP_WRITE);
                if (key.selector() != null) key.selector().wakeup();
            }
        } catch (java.nio.channels.CancelledKeyException ignored) {
            // key cancelled/connection closed; drop outbound
        }
    }

    @SuppressWarnings("resource")
    public synchronized void handleWrite() throws IOException {
        while (!outbound.isEmpty()) {
            ByteBuffer b = outbound.peek();
            int before = b.remaining();
            int written = channel.write(b);
            log.debug("handleWrite: wrote={} bytes (before={}) to key={} clientId={}", written, before, key, clientId);
            if (b.hasRemaining()) {
                // socket buffer full; keep remaining for later
                break;
            }
            outbound.remove();
        }
        if (outbound.isEmpty()) {
            // clear OP_WRITE
            key.interestOps(key.interestOps() & ~SelectionKey.OP_WRITE);
        }
    }


    public void setClientId(String clientId) { this.clientId = clientId; }
    public String getClientId() { return clientId; }
}




