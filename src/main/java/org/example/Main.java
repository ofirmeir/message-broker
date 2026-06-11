package org.example;

import org.example.broker.BrokerServer;
import org.example.persistence.Persistence;

public class Main {
    public static void main(String[] args) throws Exception {
        String dbFile = "broker.db";
        int port = 9090;
        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--db":
                    if (i + 1 < args.length) dbFile = args[++i];
                    break;
                case "--port":
                    if (i + 1 < args.length) port = Integer.parseInt(args[++i]);
                    break;
                default:
                    // ignore unknown args to keep startup tolerant
            }
        }
        Persistence persistence = new Persistence(dbFile);
        BrokerServer server = new BrokerServer(port, persistence);
        Thread t = new Thread(server, "broker-main");
        t.start();
        t.join();
    }
}