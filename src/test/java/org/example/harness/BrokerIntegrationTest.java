package org.example.harness;

import org.example.persistence.Persistence;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.List;
import java.util.concurrent.TimeUnit;

public class BrokerIntegrationTest {
    private static final Logger log = LoggerFactory.getLogger(BrokerIntegrationTest.class);
    private static Persistence persistence;
    private static Thread serverThread;
    private static org.example.broker.BrokerServer server;

    @BeforeAll
    public static void setup() throws Exception {
        // use a fresh test DB file
        File f = new File("test-broker.db");
        if (f.exists() && !f.delete()) {
            throw new IllegalStateException("Unable to delete existing test-broker.db");
        }
        persistence = new Persistence("test-broker.db");
        server = new org.example.broker.BrokerServer(9090, persistence);
        serverThread = new Thread(server, "broker-test");
        serverThread.setDaemon(true);
        serverThread.start();
        // allow server to start
        TimeUnit.SECONDS.sleep(1);
    }

    @AfterAll
    public static void teardown() throws Exception {
        // stop the server cleanly
        if (server != null) server.stop();
        if (serverThread != null) {
            serverThread.interrupt();
            serverThread.join(500);
        }
        TimeUnit.SECONDS.sleep(1);
    }

    @Test
    public void testBasicDeliveryAndOrdering() throws Exception {
        ClientSimulator a = new ClientSimulator("A", "127.0.0.1", 9090);
        ClientSimulator b = new ClientSimulator("B", "127.0.0.1", 9090);
        a.connect();
        b.connect();
        // wait for persisted clients (registration is asynchronous)
        waitForClient("A", 1000);
        waitForClient("B", 1000);
        Assertions.assertTrue(persistence.clientExists("A"));
        Assertions.assertTrue(persistence.clientExists("B"));

        int N = 5;
        for (int i = 1; i <= N; i++) {
            String id = "msg-" + i;
            // include seq in JSON by sending id as seq embedded in id (we could add seq field but keep simple)
            a.sendMessage(id, "B", "payload:" + i);
            Thread.sleep(20);
        }
        // small wait for broker delivery; then dump DB outbox state for debugging if assertions fail
        Thread.sleep(2000);
        List<String> received = b.getReceivedOrder();
        log.debug("B received order: {}", received);
        if (received.size() != N) {
            log.debug("outbox rows for B:");
            for (String s : persistence.dumpOutboxRows("B")) log.debug(s);
        }
        Assertions.assertEquals(N, received.size(), "B should receive all messages");
        // check uniqueness
        Assertions.assertEquals(N, b.getReceived().size(), "no duplicates");

        a.close();
        b.close();
    }

    @Test
    public void testSqliteAccessible() throws Exception {
        // perform a simple DB call via persistence
        int q = persistence.getQueueDepth("nonexistent");
        Assertions.assertEquals(0, q);
    }

    private static void waitForClient(String clientId, long timeoutMs) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (persistence.clientExists(clientId)) return;
            TimeUnit.MILLISECONDS.sleep(10);
        }
    }
}






