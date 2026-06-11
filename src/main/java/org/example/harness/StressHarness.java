package org.example.harness;

import java.util.ArrayList;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Simple stress harness that starts multiple client simulators and sends messages.
 * Use as: java -cp target/message-broker-1.0-SNAPSHOT.jar org.example.harness.StressHarness
 */
public class StressHarness {
    private static final Logger log = LoggerFactory.getLogger(StressHarness.class);

    public static void main(String[] args) throws Exception {
        String host = "127.0.0.1";
        int port = 9090;
        int clients = 4;
        int messagesPerClient = 10;

        List<ClientSimulator> sims = new ArrayList<>();
        for (int i = 0; i < clients; i++) {
            String id = "client-" + i;
            ClientSimulator s = new ClientSimulator(id, host, port);
            s.connect();
            sims.add(s);
        }

        // send messages round-robin to next client
        for (int i = 0; i < messagesPerClient; i++) {
            for (int c = 0; c < sims.size(); c++) {
                ClientSimulator s = sims.get(c);
                String to = sims.get((c + 1) % sims.size()).getId();
                String mid = s.getId() + "-" + i;
                s.sendMessage(mid, to, "hello " + mid);
            }
            Thread.sleep(50);
        }

        // wait for deliveries
        Thread.sleep(2000);

        // print receive counts
        for (ClientSimulator s : sims) {
            log.debug("{} received={}", s.getId(), s.getReceived().size());
            s.close();
        }
    }
}


