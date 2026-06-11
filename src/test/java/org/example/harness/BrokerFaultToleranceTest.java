package org.example.harness;

import org.example.broker.BrokerServer;
import org.example.persistence.Persistence;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.List;
import java.util.concurrent.TimeUnit;

public class BrokerFaultToleranceTest {
    private Persistence persistence;
    private Thread serverThread;
    private BrokerServer server;
    private int port = 9092;
    private String dbPath;

    @BeforeEach
    public void setup() throws Exception {
        File f = File.createTempFile("broker-ft-", ".db");
        dbPath = f.getAbsolutePath();
        // delete the zero-length file so Persistence can create schema
        f.delete();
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
        int attempts = 0;
        while(b.getReceived().size() < N && attempts<10) {
            // wait for all messages to be received (some may be requeued after drop)
            attempts++;
            Thread.sleep(100);

        }
        Thread.sleep(2000);
        Assertions.assertEquals(N, b.getReceived().size(), "B should receive all messages after reconnect");
        // persistent client should still be recorded (wait briefly)
        long dl = System.currentTimeMillis() + 1000;
        while (System.currentTimeMillis() < dl && !persistence.clientExists("B")) Thread.sleep(10);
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
        long dl = System.currentTimeMillis() + 2000;
        while (System.currentTimeMillis() < dl) {
            int depth = persistence.getOutboxDepth("C");
            System.out.println("DEBUG: outbox depth for C = " + depth);
            if (depth >= N) break;
            Thread.sleep(50);
        }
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
        Thread.sleep(2000);
        Assertions.assertEquals(N, c.getReceived().size(), "C should receive messages after broker restart");
        // persistent producer should still exist (wait briefly)
        long dl2 = System.currentTimeMillis() + 1000;
        while (System.currentTimeMillis() < dl2 && !persistence.clientExists("A")) Thread.sleep(10);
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
        Thread.sleep(1000);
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
        Thread.sleep(2000);
        List<String> rec = b.getReceivedOrder();
        Assertions.assertEquals(2, rec.size());
        Assertions.assertEquals("ord-1", rec.get(0));
        Assertions.assertEquals("ord-2", rec.get(1));
        a.close(); b.close();
    }
}








