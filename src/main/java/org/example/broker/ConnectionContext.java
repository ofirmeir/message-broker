package org.example.broker;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.SocketChannel;
import java.util.ArrayDeque;
import java.util.Queue;

/**
 * Holds per-connection state: read buffer, outbound queue and client id.
 */
public class ConnectionContext {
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

    public synchronized void enqueueOutbound(ByteBuffer buf) {
        // clone buffer to decouple position from caller
        ByteBuffer copy = ByteBuffer.allocate(buf.remaining());
        copy.put(buf);
        copy.flip();
        outbound.add(copy);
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

    public synchronized void handleWrite() throws IOException {
        while (!outbound.isEmpty()) {
            ByteBuffer b = outbound.peek();
            channel.write(b);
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

    public synchronized int outboundQueueSize() {
        return outbound.size();
    }

    public void setClientId(String clientId) { this.clientId = clientId; }
    public String getClientId() { return clientId; }
}


