Design for Simple NIO Message Broker
=====================================

This document records the key design decisions, invariants, failure modes and trade-offs for the prototype broker implemented in this repository.

Goals and Guarantees
- Exactly-once processing (as a practical guarantee): every message accepted by the runtime is processed by its target actor exactly once — no loss, no duplication — across actor crashes, transport failures and broker restarts. (See caveats below.)
- FIFO ordering per sender→receiver: if sender A sends M1 before M2 to receiver B, then B processes M1 before M2, even under failures.

Summary of approach
- Transport: TCP with length-framed JSON messages over java.nio non-blocking sockets (Selector). The server accepts producer messages, persists them synchronously, and returns a quick acceptance acknowledgement to producers. Delivery to consumers is decoupled: workers claim messages from SQLite and enqueue them to per-connection outbound buffers so slow consumers don't block accepting new messages.
- Persistence: SQLite (WAL). Messages are stored in a `messages` table with states ('queued', 'in_flight', 'delivered'), attempt counters and lock metadata (locked_by, locked_at). A `delivered_log` records delivered message ids to aid dedup.
 - Persistence: SQLite (WAL). Messages are stored in a `messages` table with states ('queued', 'in_flight', 'delivered'), attempt counters and lock metadata (locked_by, locked_at). A `delivered_log` records delivered message ids to aid dedup.
 - Outbox: an `outbox` table holds delivery lifecycle for messages (pending, in_flight, delivered). The broker inserts an outbox row atomically when a SEND is accepted so delivery can be performed independently from acceptance.
- Delivery: single in-flight delivery per recipient (strict per-recipient ordering). Delivery workers atomically claim the next queued message for a recipient (UPDATE ... WHERE id=(SELECT ... LIMIT 1)), mark it as 'in_flight', and enqueue the serialized frame to the recipient's outbound buffer. They do not block on socket writes.
- ACK boundary: the runtime considers a message "accepted" when the broker has durably persisted the message to the DB and returned an acceptance frame to the producer. The message is considered "delivered" only after the recipient's client sends an explicit ACK and the broker marks the message 'delivered' persistently.

Outbox pattern & delivery flow
------------------------------
- Purpose: the `outbox` table decouples the acceptance of messages from their delivery lifecycle. By creating an outbox row at the same time the `messages` row is inserted (one DB transaction), the broker guarantees that accepted messages are immediately visible to delivery workers while keeping delivery state separate from message payload storage.
- Schema (summary): `outbox(id TEXT PRIMARY KEY, message_id TEXT NOT NULL, to_client TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'pending', locked_by TEXT, locked_at INTEGER, attempts INTEGER DEFAULT 0, created_at INTEGER NOT NULL, delivered_at INTEGER)`.
- States: `pending` (awaiting claim), `in_flight` (claimed and sent to a client, awaiting ACK), `delivered` (ACK received and persisted).
- Atomic acceptance+outbox insert: implementation uses `insertMessageWithOutbox(message)` which performs `INSERT OR IGNORE` into `messages` and then inserts a corresponding `outbox` row inside a single transaction. This ensures acceptance (producer ack) only after the outbox row exists.
- Claiming for delivery: workers use an atomic UPDATE-with-subselect to claim the oldest `pending` outbox row for a recipient and set it to `in_flight` with `locked_by` and `locked_at`. A subsequent SELECT returns the joined `messages` row for delivery. This SQL pattern prevents multiple workers from claiming the same row.
- Delivery lifecycle: after claiming, the broker enqueues the message frame to the recipient's outbound buffer (non-blocking). When the recipient sends an `ack`, the broker calls `markOutboxDelivered(messageId, recipient)` which sets outbox.state='delivered', updates `messages.state='delivered'` and writes to `delivered_log` in a single transaction.
- Requeue and eviction: `RecoverySweeper` periodically:
  - requeues stale `in_flight` outbox rows back to `pending` (if `locked_at` is older than a threshold) so crashed consumers or brokers don't lose messages;
  - evicts `delivered` outbox rows older than a retention threshold to reclaim space (or archive them if required).
- Availability-triggered delivery: when a client registers (availability set to true), the broker triggers an immediate delivery attempt for that recipient: it claims (if any) the next pending outbox row and sends it. After each ACK the broker schedules the next claim for that recipient. This provides prompt recovery delivery on reconnect and preserves strict FIFO by keeping only a single in-flight per recipient.

Why the outbox helps
---------------------
- Decouples acceptance and delivery so slow clients cannot block accepting new messages.
- Makes durable acceptance idempotent and observable (outbox depth can be queried for monitoring/tests).
- Enables straightforward eviction/archival of delivered items while keeping the `messages` table as the canonical payload store.

How exactly-once is achieved (practical)
--------------------------------------
Exactly-once in distributed systems usually requires end-to-end support (idempotent handlers and durable de-duplication). This design produces practical exactly-once by combining durable broker-side state with idempotency support:

1. What is persisted
- On SEND: the broker inserts a row into `messages` with id (UUID), from_client, to_client, seq, body, state='queued', created_at.
- On claim: the broker atomically updates the selected message to `state='in_flight'`, sets `locked_by` and `locked_at`, increments `attempts`.
- On ACK: the broker updates the row to `state='delivered'`, clears lock fields, sets `updated_at`, and inserts an entry into `delivered_log` (idempotent insert).

2. When and why
- Persist immediately when a SEND request arrives. This makes acceptance durable and allows the producer to receive a synchronous acceptance acknowledgement knowing the broker has the message on disk.
- Claim atomically before sending to avoid multiple workers delivering the same message concurrently.
- Persist the delivered state only after an explicit client ACK, so the broker will reattempt delivery when ACKs are not received.

3. Deduplication and idempotency
- Message IDs are primary keys (INSERT OR IGNORE) so re-sent duplicates from producers are ignored at insertion time by the broker.
- The broker keeps a `delivered_log` to help short-term dedup checks. Clients should also deduplicate messages by message_id to make application processing idempotent.

Why this gives exactly-once (practical)
- Producer receives acceptance only after the message is on disk. If the producer retries after a transport failure, the broker ignores duplicate insertion (same id) and will not double-enqueue.
- The broker only marks a message delivered after explicit ACK from the consumer and persists it. If the consumer crashes mid-processing and doesn't ACK, the message remains either in 'in_flight' (until recovery) or is requeued by the RecoverySweeper and delivered again. The consumer must deduplicate processing by checking message_id (or the broker could provide a delivered_log query API).
- Combining durable insertion, duplicate suppression and idempotent consumer processing yields effective exactly-once semantics.

Notes: strong exactly-once in the strict formal sense requires coordinated two-phase commit across broker and actor state; here we achieve practical exactly-once suitable for many applications.

FIFO per sender→receiver
------------------------
We enforce FIFO ordering per (sender→receiver) by:
- Using per-recipient logical queues in the DB: messages to a recipient are selected in created_at (and rowid) order.
- Allowing only one in-flight message per recipient (DeliveryManager tracks a single in-flight id per recipient). Delivery workers will not claim the next message for the same recipient until the previous message was acknowledged (and then marked delivered) or requeued on timeout.

This ordering survives reordering and retries because:
- If a later message is received earlier by the broker (network reordering), the insertion order (created_at/rowid) preserves the sender's order (assuming the sender sets seq or created_at appropriately). If strict ordering is based on sender timestamps, the sender should set a monotonic seq per recipient and the consumer/broker should use that seq to order.
- If a consumer crashes mid-processing, the message stays in `in_flight` until the RecoverySweeper moves it back to `queued` (after `staleMillis`), then it will be the next candidate for delivery again — the next messages are not claimed while the earlier message is `in_flight`.

Acknowledgement boundary
------------------------
- Acceptance: When producer sends a SEND, the broker inserts the message into the DB and immediately replies with a `send_ack` meaning "I have durably accepted this message". Producers can safely delete or forget local state after receiving this ack.
- Delivery/processing completion: The runtime considers a message processed for delivery semantics (and removes it from the queue) only after the consumer sends an `ack` frame and the broker marks it `delivered` durably.

Actors crashing mid-message
---------------------------
- Producer crash during send: if the producer crashed before broker ack, the producer may retry sending. Duplicate insertion is prevented by using the message id as PK. If the producer cannot include stable id, the broker will treat repeated sends as separate messages (use producer-assigned UUIDs).
- Consumer crash after receive but before ACK: the message remains `in_flight`. The RecoverySweeper periodically checks for `locked_at` older than a configured threshold and moves stale `in_flight` messages back to `queued` so they can be retried.

Runtime restart
---------------
- On broker restart, RecoverySweeper runs an initial pass that requeues any `in_flight` messages whose `locked_at` precedes the configured freshness threshold (this helps recover messages claimed by workers that died). Because all messages were persisted on SEND, no accepted messages are lost by restarting the runtime.
- Because we record `delivered` state durably only after ACKs, the restart process can safely re-deliver messages that were previously in-flight but not acknowledged.

Alternative designs considered and rejected
-----------------------------------------
1) In-memory queue + WAL tailing
   - Idea: Keep an in-memory queue for hot messages and append operations to a write-ahead log on disk; on restart, replay WAL.
   - Reason rejected: Simpler durability and querying is achieved using SQLite; WAL + single-file DB is easier to reason about for the prototype and enables atomic claims via SQL (UPDATE ... WHERE id = (SELECT ...)). An in-memory queue requires careful WAL sync and more complex recovery logic.

2) Broker-less peer-to-peer with client-side replication
   - Idea: Avoid a dedicated broker: clients send messages directly to each other and store in local durable logs; peers gossip to detect missing messages and reconstruct ordering.
   - Reason rejected: This quickly becomes a full distributed consensus/replication problem (Paxos/Raft) to guarantee exactly-once and FIFO under partial failure. A single broker design centralizes coordination and simplifies guarantees.

3) Multi-broker with distributed locking (etcd/Zookeeper)
   - Idea: Allow many broker instances and coordinate via a consensus service to achieve high availability and partitioning.
   - Reason rejected for this prototype: introduces additional infrastructure and complexity. For a production system we would migrate to a multi-node design (Postgres or other stores) and an external coordinator.

Trade-offs accepted
-------------------
- Latency: We persist on the critical path of SEND to achieve durable acceptance, which adds I/O latency to every SEND. This design favors correctness over lowest latency.
- Throughput: SQLite in WAL mode supports moderate concurrent reads and writes; for high throughput across many producers/consumers, a server RDBMS (Postgres) or a purpose-built log store would be required.
- Memory: We buffer outbound frames in-memory per-connection to avoid blocking writers. This trades memory for availability: if consumers are slow or disconnected, the broker's memory usage grows unless we enforce backpressure. The prototype includes a simple in-memory outbound queue per connection — for production we would add max queue limits and backpressure.
- Complexity: We keep the design single-process with simple SQL-based atomic claims. This reduces complexity at the expense of single-broker availability; horizontal scaling is not addressed in this prototype.

Known limitations and future work
- Backpressure: currently no hard limit on per-connection outbound buffers. Add configurable limits and producer BUSY responses to avoid unbounded memory growth.
- Dead-letter queue: add DLQ policy and retry limits when `attempts` exceeds a threshold.
- Multi-broker: the design assumes a single broker instance. Moving to multiple broker processes requires centralized coordination for claiming messages or moving to a DB that supports stronger concurrency controls.
- Strong exactly-once (transactional): for strict exactly-once including actor-side durable state, integrate two-phase commit or transactional outbox patterns at the actor side.

Appendix: What the broker persists and why
- messages(id PK, from_client, to_client, seq, body, state, locked_by, locked_at, attempts, created_at, updated_at): the single source-of-truth for message states and ordering.
- delivered_log(id PK, to_client, delivered_at, delivered_by): idempotent record of deliveries to aid debugging and dedup.

These are the minimal persisted items required to support: durable acceptance, atomic claim, requeueing of stale in-flight messages, and idempotent delivered confirmation.


If you want, I will now:
- stabilize and extend the fault-injection JUnit tests (network drops, crash/restart, duplicates, re-order), fixing timing/coordination issues and adding assertions; or
- implement backpressure and DLQ features.

Which should I implement next?"}]}

