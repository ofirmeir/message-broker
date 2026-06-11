package org.example.persistence;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.example.protocol.Message;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.Optional;

public class Persistence {
    private final Connection conn;
    private final ObjectMapper mapper = new ObjectMapper();

    public Persistence(String dbFile) throws Exception {
        String url = "jdbc:sqlite:" + dbFile;
        this.conn = DriverManager.getConnection(url);
        this.conn.setAutoCommit(true);
        initDatabase();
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

    public synchronized int requeueStaleInFlight(long olderThanMillis) throws SQLException {
        long cutoff = System.currentTimeMillis() - olderThanMillis;
        String sql = "UPDATE messages SET state='queued', locked_by=NULL, locked_at=NULL, updated_at=? WHERE state='in_flight' AND locked_at<?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, System.currentTimeMillis());
            ps.setLong(2, cutoff);
            return ps.executeUpdate();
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


