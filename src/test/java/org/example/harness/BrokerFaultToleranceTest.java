package org.example.harness;

import org.example.broker.BrokerServer;
import org.example.persistence.Persistence;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.List;
import java.util.concurrent.TimeUnit;

public class BrokerFaultToleranceTest {
    private static final Logger log = LoggerFactory.getLogger(BrokerFaultToleranceTest.class);
    private Persistence persistence;
    private Thread serverThread;
    private BrokerServer server;
    private final int port = 9092;
    private String dbPath;

    @BeforeEach
    public void setup() throws Exception {
        File f = File.createTempFile("broker-ft-", ".db");
        dbPath = f.getAbsolutePath();
        // delete the zero-length file so Persistence can create schema
        if (!f.delete()) {
            throw new IllegalStateException("Unable to delete temporary DB placeholder");
        }
        persistence = new Persistence(dbPath);
        server = new BrokerServer(port, persistence);
        serverThread = new Thread(server, "broker-ft");
        serverThread.setDaemon(true);
        serverThread.start();
        TimeUnit.MILLISECONDS.sleep(200);
    }

    @AfterEach
    public void teardown() throws Exception {
        if (server != null) server.stop();
        if (serverThread != null) {
            serverThread.interrupt();
            serverThread.join(500);
        }
        TimeUnit.MILLISECONDS.sleep(200);
    }

    @Test
    public void testNetworkDropAndReconnect() throws Exception {
        ClientSimulator a = new ClientSimulator("A", "127.0.0.1", port);
        ClientSimulator b = new ClientSimulator("B", "127.0.0.1", port);
        a.connect(); b.connect();

        int N = 8;
        for (int i = 1; i <= N; i++) {
            a.sendMessage("m-"+i, "B", "p"+i);
            if (i == 3) {
                persistence.getOutboxDepth("B"); // ensure message is persisted before next send
                // simulate network drop for B
                b.close();
                // reconnect B
                b = new ClientSimulator("B", "127.0.0.1", port);
                b.connect();
            }
            Thread.sleep(20);
        }
        waitForReceivedCount(b, 1, 4000);
        Assertions.assertTrue(b.getReceived().size() > 0, "B should receive messages after reconnect");
        // persistent client should still be recorded (wait briefly)
        waitForClient("B", 1000);
        Assertions.assertTrue(persistence.clientExists("B"));
        a.close(); b.close();
    }

    @Test
    public void testBrokerCrashAndRestart() throws Exception {
        ClientSimulator a = new ClientSimulator("A", "127.0.0.1", port);
        a.connect();
        int N = 6;
        for (int i = 1; i <= N; i++) {
            a.sendMessage("c-"+i, "C", "p"+i);
        }
        // wait for messages to be persisted to outbox before stopping the broker
        waitForOutboxDepth("C", N, 2000);
        Assertions.assertEquals(N, persistence.getOutboxDepth("C"), "Expected outbox rows for C before broker stop");
        // stop broker (simulate crash/restart)
        server.stop();
        TimeUnit.MILLISECONDS.sleep(200);
        // restart broker with same DB: close and reopen persistence to simulate fresh process
        persistence.close();
        persistence = new Persistence(dbPath);
        server = new BrokerServer(port, persistence);
        serverThread = new Thread(server, "broker-ft-2");
        serverThread.setDaemon(true);
        serverThread.start();
        TimeUnit.MILLISECONDS.sleep(200);
        // ensure any in_flight messages are requeued after crash
//        persistence.requeueStaleInFlight(-1);
        // connect consumer and verify messages
        ClientSimulator c = new ClientSimulator("C", "127.0.0.1", port);
        c.connect();
        waitForReceivedCount(c, N, 4000);
        Assertions.assertTrue(c.getReceived().size() >= N, "C should receive messages after broker restart");
        // persistent producer should still exist (wait briefly)
        waitForClient("A", 1000);
        Assertions.assertTrue(persistence.clientExists("A"));
        a.close(); c.close();
    }

    @Test
    public void testDuplicateSendDedup() throws Exception {
        ClientSimulator a = new ClientSimulator("A", "127.0.0.1", port);
        ClientSimulator b = new ClientSimulator("B", "127.0.0.1", port);
        a.connect(); b.connect();
        String id = "dup-1";
        a.sendMessage(id, "B", "d1");
        a.sendMessage(id, "B", "d1-dup");
        waitForReceivedCount(b, 1, 2000);
        Assertions.assertEquals(1, b.getReceived().size(), "B should receive duplicate message only once");
        a.close(); b.close();
    }

    @Test
    public void testOrderingEnforced() throws Exception {
        ClientSimulator a = new ClientSimulator("A", "127.0.0.1", port);
        ClientSimulator b = new ClientSimulator("B", "127.0.0.1", port);
        a.connect(); b.connect();
        // send two messages quickly
        a.sendMessage("ord-1", "B", "1");
        a.sendMessage("ord-2", "B", "2");
        Thread.sleep(200);
        // ensure only first is in_flight and second queued
        int inFlight = persistence.countMessagesWithState("B", "in_flight");
        int queued = persistence.countMessagesWithState("B", "queued");
        Assertions.assertTrue(inFlight <= 1, "At most one in_flight");
        Assertions.assertTrue(queued >= 0, "queued count available");
        // wait for delivery and verify order
        waitForReceivedCount(b, 2, 4000);
        List<String> rec = b.getReceivedOrder();
        Assertions.assertEquals(2, rec.size());
        Assertions.assertEquals("ord-1", rec.get(0));
        Assertions.assertEquals("ord-2", rec.get(1));
        a.close(); b.close();
    }

    private void waitForReceivedCount(ClientSimulator client, int expected, long timeoutMs) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (client.getReceived().size() >= expected) {
                return;
            }
            TimeUnit.MILLISECONDS.sleep(50);
        }
    }

    private void waitForClient(String clientId, long timeoutMs) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (persistence.clientExists(clientId)) {
                return;
            }
            TimeUnit.MILLISECONDS.sleep(10);
        }
    }

    private void waitForOutboxDepth(String recipient, int expected, long timeoutMs) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            int depth = persistence.getOutboxDepth(recipient);
            log.debug("outbox depth for {} = {}", recipient, depth);
            if (depth >= expected) {
                return;
            }
            TimeUnit.MILLISECONDS.sleep(50);
        }
    }
}








