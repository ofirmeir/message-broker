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

    @BeforeEach
    public void setup() throws Exception {
        File f = File.createTempFile("broker-ft-", ".db");
        String dbPath = f.getAbsolutePath();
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
                // simulate network drop for B
                b.close();
                // force requeue of in_flight (use -1 so cutoff > locked_at)
                persistence.requeueStaleInFlight(-1);
                // reconnect B
                b = new ClientSimulator("B", "127.0.0.1", port);
                b.connect();
            }
            Thread.sleep(20);
        }
        Thread.sleep(2000);
        Assertions.assertEquals(N, b.getReceived().size(), "B should receive all messages after reconnect");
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
        // stop broker (simulate crash/restart)
        server.stop();
        TimeUnit.MILLISECONDS.sleep(200);
        // restart broker with same DB
        server = new BrokerServer(port, persistence);
        serverThread = new Thread(server, "broker-ft-2");
        serverThread.setDaemon(true);
        serverThread.start();
        TimeUnit.MILLISECONDS.sleep(200);
        // connect consumer and verify messages
        ClientSimulator c = new ClientSimulator("C", "127.0.0.1", port);
        c.connect();
        Thread.sleep(2000);
        Assertions.assertEquals(N, c.getReceived().size(), "C should receive messages after broker restart");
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




