package org.example.harness;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashSet;
import java.util.HashMap;
import java.util.Set;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Simple blocking TCP client simulator used by StressHarness.
 */
public class ClientSimulator {
    private final String id;
    private final String host;
    private final int port;
    private Socket socket;
    private OutputStream out;
    private InputStream in;
    private final ObjectMapper mapper = new ObjectMapper();
    private final Set<String> received = Collections.synchronizedSet(new HashSet<>());
    private final List<String> receivedOrder = Collections.synchronizedList(new ArrayList<>());
    private final Map<String, Long> receivedAtNanos = Collections.synchronizedMap(new HashMap<>());

    public ClientSimulator(String id, String host, int port) {
        this.id = id; this.host = host; this.port = port;
    }

    public void connect() throws Exception {
        socket = new Socket(host, port);
        out = socket.getOutputStream();
        in = socket.getInputStream();
        sendJson(mapper.createObjectNode().put("type","register").put("client_id", id).toString());
        // start reader thread
        Thread t = new Thread(this::readLoop, "client-reader-"+id);
        t.setDaemon(true);
        t.start();
    }

    public void sendMessage(String messageId, String to, String body) throws Exception {
        String json = mapper.createObjectNode()
                .put("type","send").put("id",messageId).put("from", id).put("to", to).put("body", body)
                .toString();
        sendJson(json);
    }

    private void sendJson(String json) throws Exception {
        byte[] payload = json.getBytes(StandardCharsets.UTF_8);
        ByteBuffer bb = ByteBuffer.allocate(4 + payload.length);
        bb.putInt(payload.length);
        bb.put(payload);
        out.write(bb.array());
        out.flush();
    }

    private void readLoop() {
        try {
            byte[] lenBuf = new byte[4];
            while (true) {
                int read = in.read(lenBuf);
                if (read < 0) break;
                while (read < 4) {
                    int r = in.read(lenBuf, read, 4 - read);
                    if (r < 0) break;
                    read += r;
                }
                ByteBuffer lb = ByteBuffer.wrap(lenBuf);
                int len = lb.getInt();
                byte[] payload = new byte[len];
                int got = 0;
                while (got < len) {
                    int r = in.read(payload, got, len - got);
                    if (r < 0) break;
                    got += r;
                }
                JsonNode node = mapper.readTree(payload);
                String type = node.has("type") ? node.get("type").asText() : "";
                if (!"send_ack".equals(type) && node.has("id")) {
                    String mid = node.get("id").asText();
                    receivedAtNanos.putIfAbsent(mid, System.nanoTime());
                    received.add(mid);
                    receivedOrder.add(mid);
                    // send ack
                    String ack = mapper.createObjectNode().put("type","ack").put("message_id", mid).toString();
                    sendJson(ack);
                }
            }
        } catch (Exception ex) {
            // ignore
        }
    }

    public Set<String> getReceived() { return received; }
    public List<String> getReceivedOrder() { return receivedOrder; }
    public Map<String, Long> getReceivedAtNanos() { return receivedAtNanos; }
    public void close() throws Exception { if (socket != null) socket.close(); }
}



