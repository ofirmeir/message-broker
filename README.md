# Simple NIO Message Broker (SQLite-backed)

This project is a minimal, educational message broker that provides strictly-ordered, durable delivery per sender→receiver pair using a single-process Java broker implemented with java.nio and SQLite (WAL). It is intentionally small and dependency-free (no Spring, no Kafka) so you can study the mechanics and extend it.

What is included
- A non-blocking NIO TCP server (`BrokerServer`) that accepts framed JSON messages.
- A lightweight persistence layer (`Persistence`) backed by SQLite (using `sqlite-jdbc`) with a `messages` table and a `delivered_log`.
- Delivery manager (`DeliveryManager`) that enforces strict FIFO per recipient by allowing only one in-flight message per recipient at a time.
- Recovery sweeper (`RecoverySweeper`) to requeue stale in-flight messages after failures.
- Minimal `ClientSimulator` and JUnit integration tests demonstrating functionality and fault scenarios.

Requirements
- Java 17+ runtime (JDK 17 recommended). The code is compiled with source/target 17.
- Maven 3.x to build and run tests.

Logging

- The project uses `slf4j-simple` for logging.
- Default log level is `DEBUG`, configured in `src/main/resources/simplelogger.properties`.
- To change the log level at runtime, set one of these system properties before launching the app:

```powershell
java -Dorg.slf4j.simpleLogger.defaultLogLevel=info -cp target\message-broker-1.0-SNAPSHOT.jar org.example.Main
```

- Supported values include `trace`, `debug`, `info`, `warn`, and `error`.
- You can also edit `src/main/resources/simplelogger.properties` if you want a different default for all runs.

Build

Open a terminal and run:

```powershell
cd D:\downloads\exercise\limitlesscnc\message-broker
mvn -DskipTests package
```

Example outputs you should see after a successful build:

```powershell
BUILD_OK
```

Run the broker (local manual run)

```powershell
# Ensure your `java` points to JDK 17
java -cp target\message-broker-1.0-SNAPSHOT.jar org.example.Main
```

Run the broker on a custom port and DB file:

```powershell
java -cp target\message-broker-1.0-SNAPSHOT.jar org.example.Main --db broker.db --port 9090
```

Run the stress harness against a broker already running in another terminal:

```powershell
java -cp target\message-broker-1.0-SNAPSHOT.jar org.example.harness.StressHarness --no-launch-broker --host 127.0.0.1 --port 9090
```

Run the harness in fully self-contained mode, where it launches the broker as a separate JVM process:

```powershell
java -cp target\message-broker-1.0-SNAPSHOT.jar org.example.harness.StressHarness
```

Run a shorter deterministic stress test with more actors and a fixed seed:

```powershell
java -cp target\message-broker-1.0-SNAPSHOT.jar org.example.harness.StressHarness --actors 12 --duration-seconds 10 --seed 42
```

Run the harness with a different broker jar/classpath or custom restart cadence:

```powershell
java -cp target\message-broker-1.0-SNAPSHOT.jar org.example.harness.StressHarness --broker-classpath target\message-broker-1.0-SNAPSHOT.jar --broker-restart-every 100 --actor-crash-every 75
```

Run tests (JUnit)

The project includes integration tests that exercise delivery, ordering and several failure scenarios. Make sure you have a Java 17 runtime available and set `JAVA_HOME` in the shell if needed. Example (PowerShell):

```powershell
$env:JAVA_HOME='C:\Users\<you>\\.jdks\\ms-17.0.19'
$env:Path = $env:JAVA_HOME + '\\bin;' + $env:Path
mvn test
```

Notes
- Tests are intentionally conservative and create temporary SQLite files per test. If you run tests repeatedly you may see files in the working directory; these are temporary DBs created by the tests.
- The broker listens on port 9090 by default when run via `Main`. Tests use other ports to avoid collisions.


