package org.example.harness;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * External-process stress harness for the message broker.
 *
 * Default mode launches the broker as a separate JVM process. Use --no-launch-broker
 * to connect to an already-running broker process.
 */
public class StressHarness {
    private static final Logger log = LoggerFactory.getLogger(StressHarness.class);

    public static void main(String[] args) throws Exception {
        Config config = Config.parse(args);
        if (config.help) {
            System.out.println(Config.usage());
            return;
        }
        new StressHarness().run(config);
    }

    private void run(Config config) throws Exception {
        BrokerProcess broker = new BrokerProcess(config);
        if (config.launchBroker) {
            broker.start();
        }

        try {
            runScenario(config, broker, Scenario.CLEAN);
            runScenario(config, broker, Scenario.STRESSED);
        } finally {
            if (config.launchBroker) {
                broker.stop();
            }
        }
    }

    private void runScenario(Config config, BrokerProcess broker, Scenario scenario) throws Exception {
        log.info("Starting scenario {}", scenario.name);
        if (!config.launchBroker) {
            waitForBroker(config.host, config.port, 15_000);
        }

        List<Actor> actors = new ArrayList<>();
        for (int i = 0; i < config.actorCount; i++) {
            Actor actor = new Actor("actor-" + i, config.host, config.port);
            actor.connect();
            actors.add(actor);
        }

        try {
            Map<String, List<String>> expectedByReceiver = new HashMap<>();
            for (Actor actor : actors) {
                expectedByReceiver.put(actor.id, Collections.synchronizedList(new ArrayList<>()));
            }

            Map<String, Long> sendTimesNanos = Collections.synchronizedMap(new HashMap<>());
            AtomicBoolean running = new AtomicBoolean(true);
            AtomicInteger duplicateViolations = new AtomicInteger();
            AtomicInteger fifoViolations = new AtomicInteger();
            long startedAtNanos = System.nanoTime();
            Random rnd = new Random(config.seed ^ scenario.name.hashCode());

            Thread verifier = new Thread(() -> {
                try {
                    while (running.get()) {
                        for (Actor actor : actors) {
                            List<String> expected = expectedByReceiver.get(actor.id);
                            List<String> actual = actor.snapshotReceivedOrder();
                            verifyPrefix(expected, actual, duplicateViolations, fifoViolations);
                        }
                        Thread.sleep(config.verifyEveryMillis);
                    }
                } catch (Exception ex) {
                    log.error("verifier failed", ex);
                }
            }, "stress-verifier");

            Thread producer = new Thread(() -> {
                int i = 0;
                MessageTask heldForReorder = null;
                try {
                    while (running.get() && Duration.ofNanos(System.nanoTime() - startedAtNanos).toSeconds() < config.durationSeconds) {
                        Actor from = actors.get(i % actors.size());
                        Actor to = actors.get((i + 1) % actors.size());
                        long seq = i + 1L;
                        MessageTask current = new MessageTask(scenario.name + "-" + from.id + "-" + seq, from.id, to.id, seq);
                        expectedByReceiver.get(to.id).add(current.messageId);

                        if (heldForReorder != null) {
                            sendOne(from, to, heldForReorder, scenario, rnd, sendTimesNanos);
                            heldForReorder = null;
                        }

                        TransportAction action = scenario.transport.next(rnd);
                        if (action.drop) {
                            i++;
                            continue;
                        }
                        if (action.delayMillis > 0) {
                            Thread.sleep(action.delayMillis);
                        }

                        if (action.reorder && heldForReorder == null) {
                            heldForReorder = current;
                        } else {
                            sendOne(from, to, current, scenario, rnd, sendTimesNanos);
                            if (action.duplicate) {
                                from.sendMessage(current.messageId, current.to, current.body());
                            }
                        }

                        if (config.actorCrashEvery > 0 && (i + 1) % config.actorCrashEvery == 0) {
                            actors.get((i + 1) % actors.size()).crashAndRestart();
                        }
                        if (config.launchBroker && config.brokerRestartEvery > 0 && scenario.restartBroker && (i + 1) % config.brokerRestartEvery == 0) {
                            broker.restart();
                            waitForBroker(config.host, config.port, 15_000);
                            for (Actor actor : actors) {
                                actor.reconnect();
                            }
                        }
                        i++;
                    }

                    if (heldForReorder != null) {
                        Actor from = findActor(actors, heldForReorder.from);
                        Actor to = findActor(actors, heldForReorder.to);
                        sendOne(from, to, heldForReorder, scenario, rnd, sendTimesNanos);
                    }
                } catch (Exception ex) {
                    log.error("producer loop failed", ex);
                } finally {
                    running.set(false);
                }
            }, "stress-producer");

            producer.start();
            verifier.start();
            producer.join(TimeUnit.SECONDS.toMillis(config.durationSeconds + 15L));
            running.set(false);
            verifier.join(3000);
            Thread.sleep(config.settleMillis);

            for (Actor actor : actors) {
                verifyExact(expectedByReceiver.get(actor.id), actor.snapshotReceivedOrder(), duplicateViolations, fifoViolations);
            }

            List<Long> latenciesMicros = collectLatencies(actors, sendTimesNanos);
            RunResult result = new RunResult(
                    scenario.name,
                    countExpected(expectedByReceiver),
                    countReceived(actors),
                    duplicateViolations.get(),
                    fifoViolations.get(),
                    latenciesMicros,
                    Duration.ofNanos(System.nanoTime() - startedAtNanos));
            report(result);
        } finally {
            for (Actor actor : actors) {
                actor.close();
            }
        }
    }

    private void sendOne(Actor from, Actor to, MessageTask task, Scenario scenario, Random rnd, Map<String, Long> sendTimesNanos) throws Exception {
        from.sendMessage(task.messageId, task.to, task.body());
        sendTimesNanos.putIfAbsent(task.messageId, System.nanoTime());
        if (scenario.transport.duplicateRate > 0.0 && rnd.nextDouble() < scenario.transport.duplicateRate) {
            from.sendMessage(task.messageId, task.to, task.body());
        }
    }

    private List<Long> collectLatencies(List<Actor> actors, Map<String, Long> sendTimesNanos) {
        List<Long> latencies = new ArrayList<>();
        for (Actor actor : actors) {
            for (Map.Entry<String, Long> entry : actor.snapshotReceivedAtNanos().entrySet()) {
                Long sentAt = sendTimesNanos.get(entry.getKey());
                if (sentAt != null && entry.getValue() >= sentAt) {
                    latencies.add(TimeUnit.NANOSECONDS.toMicros(entry.getValue() - sentAt));
                }
            }
        }
        return latencies;
    }

    private long countExpected(Map<String, List<String>> expectedByReceiver) {
        long total = 0;
        for (List<String> list : expectedByReceiver.values()) {
            total += list.size();
        }
        return total;
    }

    private long countReceived(List<Actor> actors) {
        long total = 0;
        for (Actor actor : actors) {
            total += actor.snapshotReceivedOrder().size();
        }
        return total;
    }

    private void verifyPrefix(List<String> expected, List<String> actual, AtomicInteger duplicateViolations, AtomicInteger fifoViolations) {
        if (actual.size() > 0 && actual.size() != new HashSet<>(actual).size()) {
            duplicateViolations.incrementAndGet();
        }
        int min = Math.min(expected.size(), actual.size());
        for (int i = 0; i < min; i++) {
            if (!expected.get(i).equals(actual.get(i))) {
                fifoViolations.incrementAndGet();
                return;
            }
        }
    }

    private void verifyExact(List<String> expected, List<String> actual, AtomicInteger duplicateViolations, AtomicInteger fifoViolations) {
        verifyPrefix(expected, actual, duplicateViolations, fifoViolations);
        if (expected.size() != actual.size()) {
            fifoViolations.incrementAndGet();
        }
        if (actual.size() != new HashSet<>(actual).size()) {
            duplicateViolations.incrementAndGet();
        }
    }

    private void report(RunResult result) {
        System.out.println("=== " + result.scenario + " ===");
        System.out.println("sent=" + result.sent);
        System.out.println("received=" + result.received);
        System.out.println("duplicateViolations=" + result.duplicateViolations);
        System.out.println("fifoViolations=" + result.fifoViolations);
        System.out.println("throughput.msgPerSec=" + String.format(Locale.ROOT, "%.2f", result.throughput()));
        System.out.println("latencyMicros.p50=" + percentile(result.latencyMicros, 50));
        System.out.println("latencyMicros.p95=" + percentile(result.latencyMicros, 95));
        System.out.println("latencyMicros.p99=" + percentile(result.latencyMicros, 99));
    }

    private long percentile(List<Long> samples, int pct) {
        if (samples.isEmpty()) {
            return 0;
        }
        List<Long> copy;
        synchronized (samples) {
            copy = new ArrayList<>(samples);
        }
        Collections.sort(copy);
        int idx = Math.min(copy.size() - 1, (int) Math.ceil((pct / 100.0) * copy.size()) - 1);
        return copy.get(Math.max(idx, 0));
    }

    private static void waitForBroker(String host, int port, long timeoutMillis) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMillis;
        while (System.currentTimeMillis() < deadline) {
            try (Socket socket = new Socket()) {
                socket.connect(new InetSocketAddress(host, port), 500);
                return;
            } catch (IOException ignored) {
                Thread.sleep(200);
            }
        }
        throw new IllegalStateException("Broker did not become ready on " + host + ":" + port);
    }

    private Actor findActor(List<Actor> actors, String id) {
        for (Actor actor : actors) {
            if (actor.id.equals(id)) {
                return actor;
            }
        }
        throw new IllegalArgumentException("Unknown actor: " + id);
    }

    private static final class Config {
        final boolean help;
        final boolean launchBroker;
        final String host;
        final int port;
        final String dbFile;
        final int actorCount;
        final int durationSeconds;
        final long seed;
        final int brokerRestartEvery;
        final int actorCrashEvery;
        final long verifyEveryMillis;
        final long settleMillis;
        final String brokerClasspath;

        private Config(boolean help, boolean launchBroker, String host, int port, String dbFile, int actorCount, int durationSeconds, long seed, int brokerRestartEvery, int actorCrashEvery, long verifyEveryMillis, long settleMillis, String brokerClasspath) {
            this.help = help;
            this.launchBroker = launchBroker;
            this.host = host;
            this.port = port;
            this.dbFile = dbFile;
            this.actorCount = actorCount;
            this.durationSeconds = durationSeconds;
            this.seed = seed;
            this.brokerRestartEvery = brokerRestartEvery;
            this.actorCrashEvery = actorCrashEvery;
            this.verifyEveryMillis = verifyEveryMillis;
            this.settleMillis = settleMillis;
            this.brokerClasspath = brokerClasspath;
        }

        static Config parse(String[] args) {
            boolean help = false;
            boolean launchBroker = true;
            String host = "127.0.0.1";
            int port = 9090;
            String dbFile = "broker.db";
            int actorCount = 8;
            int durationSeconds = 20;
            long seed = 1L;
            int brokerRestartEvery = 200;
            int actorCrashEvery = 150;
            long verifyEveryMillis = 250;
            long settleMillis = 2000;
            String brokerClasspath = System.getProperty("java.class.path");

            for (int i = 0; i < args.length; i++) {
                switch (args[i]) {
                    case "--help" -> help = true;
                    case "--no-launch-broker" -> launchBroker = false;
                    case "--host" -> host = args[++i];
                    case "--port" -> port = Integer.parseInt(args[++i]);
                    case "--db" -> dbFile = args[++i];
                    case "--actors" -> actorCount = Integer.parseInt(args[++i]);
                    case "--duration-seconds" -> durationSeconds = Integer.parseInt(args[++i]);
                    case "--seed" -> seed = Long.parseLong(args[++i]);
                    case "--broker-restart-every" -> brokerRestartEvery = Integer.parseInt(args[++i]);
                    case "--actor-crash-every" -> actorCrashEvery = Integer.parseInt(args[++i]);
                    case "--verify-every-millis" -> verifyEveryMillis = Long.parseLong(args[++i]);
                    case "--settle-millis" -> settleMillis = Long.parseLong(args[++i]);
                    case "--broker-classpath" -> brokerClasspath = args[++i];
                    default -> { }
                }
            }

            return new Config(help, launchBroker, host, port, dbFile, actorCount, durationSeconds, seed, brokerRestartEvery, actorCrashEvery, verifyEveryMillis, settleMillis, brokerClasspath);
        }

        static String usage() {
            return String.join(System.lineSeparator(),
                    "Usage: java -cp target/message-broker-1.0-SNAPSHOT.jar org.example.harness.StressHarness [options]",
                    "  --help",
                    "  --no-launch-broker            connect to an already-running broker process",
                    "  --host <host>                 broker host (default 127.0.0.1)",
                    "  --port <port>                 broker port (default 9090)",
                    "  --db <path>                   broker DB path (default broker.db)",
                    "  --actors <n>                  number of actors (default 8)",
                    "  --duration-seconds <n>        per-scenario duration (default 20)",
                    "  --seed <n>                    deterministic seed (default 1)",
                    "  --broker-restart-every <n>    restart broker every N sends in stressed mode (default 200)",
                    "  --actor-crash-every <n>       crash/restart an actor every N sends (default 150)",
                    "  --verify-every-millis <n>     continuous verification interval (default 250)",
                    "  --settle-millis <n>           wait after run before final assertions (default 2000)");
        }
    }

    private enum Scenario {
        CLEAN("clean", false, new TransportPlan(0.0, 0.0, 0.0, 0.0, 0)),
        STRESSED("stressed", true, new TransportPlan(0.03, 0.02, 0.15, 0.08, 50));

        final String name;
        final boolean restartBroker;
        final TransportPlan transport;

        Scenario(String name, boolean restartBroker, TransportPlan transport) {
            this.name = name;
            this.restartBroker = restartBroker;
            this.transport = transport;
        }

        String body(String from, String to, long seq) {
            return name + ":" + from + "->" + to + "#" + seq;
        }
    }

    private static final class TransportPlan {
        final double dropRate;
        final double duplicateRate;
        final double delayRate;
        final double reorderRate;
        final int maxDelayMillis;

        TransportPlan(double dropRate, double duplicateRate, double delayRate, double reorderRate, int maxDelayMillis) {
            this.dropRate = dropRate;
            this.duplicateRate = duplicateRate;
            this.delayRate = delayRate;
            this.reorderRate = reorderRate;
            this.maxDelayMillis = maxDelayMillis;
        }

        TransportAction next(Random rnd) {
            return new TransportAction(
                    rnd.nextDouble() < dropRate,
                    rnd.nextDouble() < duplicateRate,
                    rnd.nextDouble() < delayRate ? 1 + rnd.nextInt(Math.max(1, maxDelayMillis)) : 0,
                    rnd.nextDouble() < reorderRate);
        }
    }

    private record TransportAction(boolean drop, boolean duplicate, long delayMillis, boolean reorder) { }

    private static final class MessageTask {
        final String messageId;
        final String from;
        final String to;
        final long seq;

        MessageTask(String messageId, String from, String to, long seq) {
            this.messageId = messageId;
            this.from = from;
            this.to = to;
            this.seq = seq;
        }

        String body() {
            return from + "->" + to + "#" + seq;
        }
    }

    private static final class Actor {
        final String id;
        final String host;
        final int port;
        private volatile ClientSimulator simulator;
        private final List<String> receivedOrder = Collections.synchronizedList(new ArrayList<>());
        private final Set<String> receivedSet = Collections.synchronizedSet(new HashSet<>());
        private final Map<String, Long> receivedAtNanos = Collections.synchronizedMap(new HashMap<>());
        private int mergedCursor;

        Actor(String id, String host, int port) {
            this.id = id;
            this.host = host;
            this.port = port;
        }

        void connect() throws Exception {
            simulator = new ClientSimulator(id, host, port);
            simulator.connect();
            mergedCursor = 0;
        }

        void reconnect() throws Exception {
            flushCurrent();
            close();
            connect();
        }

        void crashAndRestart() throws Exception {
            reconnect();
        }

        void sendMessage(String messageId, String to, String body) throws Exception {
            ClientSimulator current = simulator;
            if (current == null) {
                throw new IllegalStateException("Actor not connected: " + id);
            }
            current.sendMessage(messageId, to, body);
        }

        List<String> snapshotReceivedOrder() {
            flushCurrent();
            synchronized (receivedOrder) {
                return new ArrayList<>(receivedOrder);
            }
        }

        Map<String, Long> snapshotReceivedAtNanos() {
            flushCurrent();
            synchronized (receivedAtNanos) {
                return new HashMap<>(receivedAtNanos);
            }
        }

        private void flushCurrent() {
            ClientSimulator current = simulator;
            if (current == null) {
                return;
            }
            List<String> order = current.getReceivedOrder();
            Map<String, Long> times = current.getReceivedAtNanos();
            synchronized (receivedOrder) {
                for (int i = mergedCursor; i < order.size(); i++) {
                    String messageId = order.get(i);
                    receivedOrder.add(messageId);
                    receivedSet.add(messageId);
                    Long receivedAt = times.get(messageId);
                    if (receivedAt != null) {
                        receivedAtNanos.putIfAbsent(messageId, receivedAt);
                    }
                }
                mergedCursor = order.size();
            }
        }

        void close() throws Exception {
            ClientSimulator current = simulator;
            if (current != null) {
                current.close();
            }
        }
    }

    private static final class BrokerProcess {
        private final Config config;
        private Process process;

        BrokerProcess(Config config) {
            this.config = config;
        }

        void start() throws Exception {
            if (process != null && process.isAlive()) {
                return;
            }
            ProcessBuilder builder = new ProcessBuilder(
                    "java",
                    "-cp",
                    config.brokerClasspath,
                    "org.example.Main",
                    "--db", config.dbFile,
                    "--port", Integer.toString(config.port));
            builder.inheritIO();
            process = builder.start();
            waitForBroker(config.host, config.port, 15_000);
        }

        void restart() throws Exception {
            stop();
            start();
        }

        void stop() {
            if (process != null) {
                process.destroy();
                try {
                    process.waitFor(3, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                if (process.isAlive()) {
                    process.destroyForcibly();
                }
            }
        }
    }

    private static final class RunResult {
        final String scenario;
        final long sent;
        final long received;
        final long duplicateViolations;
        final long fifoViolations;
        final List<Long> latencyMicros;
        final Duration duration;

        RunResult(String scenario, long sent, long received, long duplicateViolations, long fifoViolations, List<Long> latencyMicros, Duration duration) {
            this.scenario = scenario;
            this.sent = sent;
            this.received = received;
            this.duplicateViolations = duplicateViolations;
            this.fifoViolations = fifoViolations;
            this.latencyMicros = latencyMicros;
            this.duration = duration;
        }

        double throughput() {
            if (duration.isZero()) {
                return 0.0;
            }
            return received / (double) duration.toMillis() * 1000.0;
        }
    }
}
