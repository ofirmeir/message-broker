package org.example;

import org.example.broker.BrokerServer;
import org.example.persistence.Persistence;

public class Main {
    public static void main(String[] args) throws Exception {
        String dbFile = "broker.db";
        int port = 9090;
        Persistence persistence = new Persistence(dbFile);
        BrokerServer server = new BrokerServer(port, persistence);
        Thread t = new Thread(server, "broker-main");
        t.start();
        t.join();
    }
}