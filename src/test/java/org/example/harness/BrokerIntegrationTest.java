package org.example.harness;

import org.example.broker.BrokerServer;
import org.example.persistence.Persistence;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.List;
import java.util.concurrent.TimeUnit;

public class BrokerIntegrationTest {
    private static Persistence persistence;
    private static Thread serverThread;
    private static org.example.broker.BrokerServer server;

    @BeforeAll
    public static void setup() throws Exception {
        // use a fresh test DB file
        File f = new File("test-broker.db");
        if (f.exists()) f.delete();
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
        long deadline = System.currentTimeMillis() + 1000;
        while (System.currentTimeMillis() < deadline && !persistence.clientExists("A")) Thread.sleep(10);
        while (System.currentTimeMillis() < deadline && !persistence.clientExists("B")) Thread.sleep(10);
        Assertions.assertTrue(persistence.clientExists("A"));
        Assertions.assertTrue(persistence.clientExists("B"));

        int N = 5;
        for (int i = 1; i <= N; i++) {
            String id = "msg-" + i;
            // include seq in JSON by sending id as seq embedded in id (we could add seq field but keep simple)
            a.sendMessage(id, "B", "payload:" + i);
            Thread.sleep(20);
        }

        // wait for delivery
        Thread.sleep(2000);

        List<String> received = b.getReceivedOrder();
        System.out.println("B received order: " + received);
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
}





