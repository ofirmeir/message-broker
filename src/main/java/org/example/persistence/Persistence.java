package org.example.persistence;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.example.protocol.Message;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.Optional;

public class Persistence {
    private static final Logger log = LoggerFactory.getLogger(Persistence.class);
    private final Connection conn;
    private final ObjectMapper mapper = new ObjectMapper();

    public Persistence(String dbFile) throws Exception {
        String url = "jdbc:sqlite:" + dbFile;
        this.conn = DriverManager.getConnection(url);
        this.conn.setAutoCommit(true);
        initDatabase();
    }

    public void close() {
        try {
            if (conn != null && !conn.isClosed()) conn.close();
        } catch (Exception ignored) {}
    }

    private void initDatabase() throws Exception {
        // Apply PRAGMA and create tables from resources/schema.sql
        try (Statement s = conn.createStatement()) {
            s.execute("PRAGMA journal_mode=WAL;");
            s.execute("PRAGMA synchronous=NORMAL;");
        }

        // read schema.sql from resources
        try (InputStream in = getClass().getResourceAsStream("/schema.sql")) {
            if (in == null) {
                throw new IllegalStateException("schema.sql resource not found");
            }
            StringBuilder sb = new StringBuilder();
            try (BufferedReader r = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
                String line;
                while ((line = r.readLine()) != null) {
                    sb.append(line).append('\n');
                }
            }
            // split statements by ; and execute non-empty
            String[] parts = sb.toString().split(";\n");
            try (Statement s = conn.createStatement()) {
                for (String p : parts) {
                    String t = p.trim();
                    if (!t.isEmpty()) {
                        s.execute(t + ";");
                    }
                }
            }
        }
    }

    public synchronized boolean insertMessage(Message m) throws SQLException {
        String sql = "INSERT OR IGNORE INTO messages(id, from_client, to_client, seq, body, state, created_at, updated_at) VALUES (?, ?, ?, ?, ?, 'queued', ?, ?)";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, m.getId());
            ps.setString(2, m.getFrom());
            ps.setString(3, m.getTo());
            if (m.getSeq() == null) ps.setNull(4, Types.BIGINT); else ps.setLong(4, m.getSeq());
            ps.setString(5, m.getBody());
            long now = System.currentTimeMillis();
            ps.setLong(6, now);
            ps.setLong(7, now);
            int updated = ps.executeUpdate();
            return updated == 1;
        }
    }

    /**
     * Insert message and create an outbox row in a single transaction so acceptance is durable
     * and the message is immediately available for delivery via outbox.
     */
    public synchronized boolean insertMessageWithOutbox(Message m) throws SQLException {
        boolean origAuto = conn.getAutoCommit();
        try {
            conn.setAutoCommit(false);
            String insertMsg = "INSERT OR IGNORE INTO messages(id, from_client, to_client, seq, body, state, created_at, updated_at) VALUES (?, ?, ?, ?, ?, 'queued', ?, ?)";
            try (PreparedStatement ps = conn.prepareStatement(insertMsg)) {
                ps.setString(1, m.getId());
                ps.setString(2, m.getFrom());
                ps.setString(3, m.getTo());
                if (m.getSeq() == null) ps.setNull(4, Types.BIGINT); else ps.setLong(4, m.getSeq());
                ps.setString(5, m.getBody());
                long now = System.currentTimeMillis();
                ps.setLong(6, now);
                ps.setLong(7, now);
                ps.executeUpdate();
            }
            String insertOut = "INSERT OR IGNORE INTO outbox(id, message_id, to_client, state, created_at) VALUES (?, ?, ?, 'pending', ?)";
            try (PreparedStatement ps2 = conn.prepareStatement(insertOut)) {
                ps2.setString(1, m.getId());
                ps2.setString(2, m.getId());
                ps2.setString(3, m.getTo());
                long now = System.currentTimeMillis();
                ps2.setLong(4, now);
                int u = ps2.executeUpdate();
                conn.commit();
                log.debug("insertMessageWithOutbox: id={} to={} outboxInserted={}", m.getId(), m.getTo(), u);
                return u == 1;
            }
        } catch (SQLException ex) {
            try { conn.rollback(); } catch (Exception ignore) {}
            throw ex;
        } finally {
            conn.setAutoCommit(origAuto);
        }
    }

    public synchronized boolean insertOutboxEntry(String messageId, String toClient) throws SQLException {
        String sql = "INSERT OR IGNORE INTO outbox(id, message_id, to_client, state, created_at) VALUES (?, ?, ?, 'pending', ?)";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, messageId);
            ps.setString(2, messageId);
            ps.setString(3, toClient);
            ps.setLong(4, System.currentTimeMillis());
            return ps.executeUpdate() == 1;
        }
    }

    public synchronized java.util.Optional<Message> claimOutboxForRecipient(String recipient, String workerId) throws SQLException {
        String update = "UPDATE outbox SET state='in_flight', locked_by=?, locked_at=?, attempts = attempts + 1 WHERE id = (SELECT id FROM outbox WHERE to_client=? AND state='pending' ORDER BY created_at LIMIT 1)";
        long now = System.currentTimeMillis();
        try (PreparedStatement ps = conn.prepareStatement(update)) {
            ps.setString(1, workerId);
            ps.setLong(2, now);
            ps.setString(3, recipient);
            int changed = ps.executeUpdate();
            if (changed == 0) return java.util.Optional.empty();
        }
        String select = "SELECT m.id, m.from_client, m.to_client, m.seq, m.body, m.created_at FROM messages m JOIN outbox o ON o.message_id = m.id WHERE o.locked_by=? AND o.state='in_flight' ORDER BY o.locked_at DESC LIMIT 1";
        try (PreparedStatement ps2 = conn.prepareStatement(select)) {
            ps2.setString(1, workerId);
            try (ResultSet rs = ps2.executeQuery()) {
                if (rs.next()) {
                    Message m = new Message(rs.getString("id"), rs.getString("from_client"), rs.getString("to_client"),
                            rs.getObject("seq") == null ? null : rs.getLong("seq"), rs.getString("body"), rs.getLong("created_at"));
                    log.debug("claimOutboxForRecipient: workerId={} claimed={} to={}", workerId, m.getId(), m.getTo());
                    return java.util.Optional.of(m);
                }
            }
        }
        return java.util.Optional.empty();
    }

    public synchronized boolean markOutboxDelivered(String messageId, String deliveredBy) throws SQLException {
        boolean origAuto = conn.getAutoCommit();
        try {
            conn.setAutoCommit(false);
            long now = System.currentTimeMillis();
            String updOut = "UPDATE outbox SET state='delivered', delivered_at=? WHERE id=?";
            try (PreparedStatement ps = conn.prepareStatement(updOut)) {
                ps.setLong(1, now);
                ps.setString(2, messageId);
                ps.executeUpdate();
            }
            String updMsg = "UPDATE messages SET state='delivered', updated_at=? WHERE id=?";
            try (PreparedStatement ps2 = conn.prepareStatement(updMsg)) {
                ps2.setLong(1, now);
                ps2.setString(2, messageId);
                ps2.executeUpdate();
            }
            String ins = "INSERT OR IGNORE INTO delivered_log(id, to_client, delivered_at, delivered_by) SELECT id, to_client, ?, ? FROM messages WHERE id=?";
            try (PreparedStatement ps3 = conn.prepareStatement(ins)) {
                ps3.setLong(1, now);
                ps3.setString(2, deliveredBy);
                ps3.setString(3, messageId);
                ps3.executeUpdate();
            }
            conn.commit();
            return true;
        } catch (SQLException ex) {
            try { conn.rollback(); } catch (Exception ignore) {}
            throw ex;
        } finally {
            conn.setAutoCommit(origAuto);
        }
    }

    public synchronized int requeueStaleOutbox(long olderThanMillis) throws SQLException {
        long cutoff = System.currentTimeMillis() - olderThanMillis;
        String sql = "UPDATE outbox SET state='pending', locked_by=NULL, locked_at=NULL, created_at=? WHERE state='in_flight' AND locked_at<?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, System.currentTimeMillis());
            ps.setLong(2, cutoff);
            return ps.executeUpdate();
        }
    }

    /**
     * Requeue any in_flight outbox rows for a specific recipient immediately.
     */
    public synchronized int requeueRecipientOutbox(String recipient) throws SQLException {
        String sql = "UPDATE outbox SET state='pending', locked_by=NULL, locked_at=NULL, created_at=? WHERE state='in_flight' AND to_client=?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, System.currentTimeMillis());
            ps.setString(2, recipient);
            int u = ps.executeUpdate();
            if (u > 0) log.debug("requeueRecipientOutbox: recipient={} moved={}", recipient, u);
            return u;
        }
    }

    public synchronized int requeueStaleInFlight(long olderThanMillis) throws SQLException {
        // keep old behavior for messages table compatibility
        long cutoff = System.currentTimeMillis() - olderThanMillis;
        String sql = "UPDATE messages SET state='queued', locked_by=NULL, locked_at=NULL, updated_at=? WHERE state='in_flight' AND locked_at<?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, System.currentTimeMillis());
            ps.setLong(2, cutoff);
            return ps.executeUpdate();
        }
    }

    public synchronized int evictDeliveredOutboxOlderThan(long olderThanMillis) throws SQLException {
        long cutoff = System.currentTimeMillis() - olderThanMillis;
        String sql = "DELETE FROM outbox WHERE state='delivered' AND delivered_at<?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, cutoff);
            return ps.executeUpdate();
        }
    }

    public synchronized int getOutboxDepth(String recipient) throws SQLException {
        String sql = "SELECT COUNT(1) FROM outbox WHERE to_client=? AND state='pending'";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, recipient);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) return rs.getInt(1);
            }
        }
        return 0;
    }

    // ----- client persistence API -----
    public synchronized boolean addClient(String clientId) throws SQLException {
        String sql = "INSERT OR REPLACE INTO clients(client_id, last_seen, available) VALUES (?, ?, COALESCE((SELECT available FROM clients WHERE client_id=?), 0))";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, clientId);
            ps.setLong(2, System.currentTimeMillis());
            ps.setString(3, clientId);
            int r = ps.executeUpdate();
            log.debug("addClient: clientId={} result={}", clientId, r);
            return r > 0;
        }
    }

    public synchronized boolean setClientAvailable(String clientId, boolean available) throws SQLException {
        String sql = "UPDATE clients SET available=?, last_seen=? WHERE client_id=?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setInt(1, available ? 1 : 0);
            ps.setLong(2, System.currentTimeMillis());
            ps.setString(3, clientId);
            int r = ps.executeUpdate();
            log.debug("setClientAvailable: clientId={} available={} result={}", clientId, available, r);
            return r > 0;
        }
    }

    public synchronized int markAllClientsUnavailable() throws SQLException {
        String sql = "UPDATE clients SET available=0";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            int r = ps.executeUpdate();
            log.debug("markAllClientsUnavailable: updated={}", r);
            return r;
        }
    }

    public synchronized boolean removeClient(String clientId) throws SQLException {
        String sql = "DELETE FROM clients WHERE client_id = ?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, clientId);
            return ps.executeUpdate() > 0;
        }
    }

    public synchronized boolean clientExists(String clientId) throws SQLException {
        String sql = "SELECT 1 FROM clients WHERE client_id = ? LIMIT 1";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, clientId);
            try (ResultSet rs = ps.executeQuery()) {
                boolean exists = rs.next();
                log.debug("clientExists: clientId={} exists={}", clientId, exists);
                return exists;
            }
        }
    }

    public synchronized java.util.List<String> listClients() throws SQLException {
        java.util.List<String> res = new java.util.ArrayList<>();
        String sql = "SELECT client_id FROM clients";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) res.add(rs.getString(1));
            }
        }
        return res;
    }

    /**
     * Return a simple textual dump of outbox rows for a recipient (useful for debugging tests).
     */
    public synchronized java.util.List<String> dumpOutboxRows(String recipient) throws SQLException {
        java.util.List<String> out = new java.util.ArrayList<>();
        String sql = "SELECT id, message_id, state, locked_by, locked_at, attempts, created_at, delivered_at FROM outbox WHERE to_client=? ORDER BY created_at";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, recipient);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String line = String.format("id=%s state=%s locked_by=%s locked_at=%s attempts=%d created_at=%s delivered_at=%s",
                            rs.getString("id"), rs.getString("state"), rs.getString("locked_by"), rs.getString("locked_at"), rs.getInt("attempts"), rs.getString("created_at"), rs.getString("delivered_at"));
                    out.add(line);
                }
            }
        }
        return out;
    }

    public synchronized Optional<Message> claimNextMessageForRecipient(String recipient, String workerId) throws SQLException {
        String update = "UPDATE messages SET state='in_flight', locked_by=?, locked_at=?, attempts = attempts + 1, updated_at=? WHERE id = (SELECT id FROM messages WHERE to_client=? AND state='queued' ORDER BY created_at, rowid LIMIT 1)";
        long now = System.currentTimeMillis();
        try (PreparedStatement ps = conn.prepareStatement(update)) {
            ps.setString(1, workerId);
            ps.setLong(2, now);
            ps.setLong(3, now);
            ps.setString(4, recipient);
            int changed = ps.executeUpdate();
            if (changed == 0) return Optional.empty();
        }

        String select = "SELECT id, from_client, to_client, seq, body, created_at FROM messages WHERE locked_by=? AND state='in_flight' ORDER BY locked_at DESC LIMIT 1";
        try (PreparedStatement ps2 = conn.prepareStatement(select)) {
            ps2.setString(1, workerId);
            try (ResultSet rs = ps2.executeQuery()) {
                if (rs.next()) {
                    Message m = new Message(rs.getString("id"), rs.getString("from_client"), rs.getString("to_client"),
                            rs.getObject("seq") == null ? null : rs.getLong("seq"), rs.getString("body"), rs.getLong("created_at"));
                    return Optional.of(m);
                }
            }
        }
        return Optional.empty();
    }

    public synchronized boolean markDelivered(String messageId, String deliveredBy) throws SQLException {
        String upd = "UPDATE messages SET state='delivered', locked_by=NULL, locked_at=NULL, updated_at=? WHERE id=?";
        long now = System.currentTimeMillis();
        try (PreparedStatement ps = conn.prepareStatement(upd)) {
            ps.setLong(1, now);
            ps.setString(2, messageId);
            int u = ps.executeUpdate();
            if (u > 0) {
                String ins = "INSERT OR IGNORE INTO delivered_log(id, to_client, delivered_at, delivered_by) SELECT id, to_client, ?, ? FROM messages WHERE id=?";
                try (PreparedStatement ps2 = conn.prepareStatement(ins)) {
                    ps2.setLong(1, now);
                    ps2.setString(2, deliveredBy);
                    ps2.setString(3, messageId);
                    ps2.executeUpdate();
                }
                return true;
            }
            return false;
        }
    }



    public synchronized int getQueueDepth(String recipient) throws SQLException {
        String sql = "SELECT COUNT(1) FROM messages WHERE to_client=? AND state='queued'";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, recipient);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) return rs.getInt(1);
            }
        }
        return 0;
    }

    public synchronized int countMessagesWithState(String recipient, String state) throws SQLException {
        String sql = "SELECT COUNT(1) FROM messages WHERE to_client=? AND state=?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, recipient);
            ps.setString(2, state);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) return rs.getInt(1);
            }
        }
        return 0;
    }
}












