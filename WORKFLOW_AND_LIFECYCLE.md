# Request workflow and lifecycle

This document traces requests through NanoKafka in the order the code runs them. It follows a produce from the client to the leader's disk stage by stage, then lists how the other requests differ. Sequence diagrams cover a replicated produce, forwarding, topic creation, a consumer through a leader change, leader failover, a broker joining, and a controller election. Later sections give the controller's sync state for each broker, the broker's start and stop sequence, the command-line arguments and constants, and how to verify the behavior. [EXPLANATION_AND_THEORY.md](EXPLANATION_AND_THEORY.md) explains the ideas behind each step.

---

## Table of contents
1. [Produce request lifecycle](#1-produce-request-lifecycle)
2. [Sequence diagrams](#2-sequence-diagrams)
   - [Workflow A: produce at replication factor 2](#workflow-a-produce-at-replication-factor-2)
   - [Workflow B: produce sent to a broker that does not lead the partition](#workflow-b-produce-sent-to-a-broker-that-does-not-lead-the-partition)
   - [Workflow C: create a topic through a broker that is not the controller](#workflow-c-create-a-topic-through-a-broker-that-is-not-the-controller)
   - [Workflow D: a consumer reads through a leader change](#workflow-d-a-consumer-reads-through-a-leader-change)
   - [Workflow E: leader failover after a broker stops](#workflow-e-leader-failover-after-a-broker-stops)
   - [Workflow F: a broker joins and misses a notice](#workflow-f-a-broker-joins-and-misses-a-notice)
   - [Workflow G: controller election after the controller stops](#workflow-g-controller-election-after-the-controller-stops)
3. [Controller sync state for each broker](#3-controller-sync-state-for-each-broker)
4. [Broker start and stop](#4-broker-start-and-stop)
5. [Command-line arguments and constants](#5-command-line-arguments-and-constants)
6. [Verification and benchmarks](#6-verification-and-benchmarks)

---

## 1. Produce request lifecycle

```
Application: SimpleKafkaClient.send(topic, partition, bytes)
  |
  v
[1] Find the partition's leader in the client's metadata snapshot
  |   topic or leader address missing --------------> refresh once, then IOException
  |   partition missing ----------------------------> IOException
  v
[2] Protocol.call: new TCP connection to the leader, one PRODUCE frame
  |   connection refused ----------------------------> refresh metadata, run [1] and [2] once more
  v
[3] Broker connection thread: readFrame, dispatch on the type byte
  |   frame size outside 1 to 16 MiB ----------------> ERROR_RESPONSE, connection closed
  v
[4] Message size check
  |   above maxMessageBytes(topic) ------------------> ERROR_RESPONSE "Message of N bytes exceeds ..."
  v
[5] Topic and partition lookup in this broker's own topics map
  |   topic not loaded here -------------------------> ERROR_RESPONSE "Topic does not exist"
  |   no such partition -----------------------------> ERROR_RESPONSE "Partition does not exist"
  v
[6] Leader check
  |   not the leader, type PRODUCE ------------------> forward as FORWARDED_PRODUCE, relay the reply
  |   not the leader, type FORWARDED_PRODUCE --------> ERROR_RESPONSE "Not the leader for partition N"
  v
[7] Partition.append: write, flush the log, write the index entry, flush the index
  |   I/O failure -----------------------------------> truncate, PRODUCE_RESPONSE offset -1, status 1
  v
[8] Queue one REPLICATE task for each follower whose address this broker knows
  v
[9] PRODUCE_RESPONSE with the offset, status 0
  v
The client returns the offset. Followers append later, on their own threads.
```

### Responses the brokers return

An error reply is an `ERROR_RESPONSE` frame: the byte `0x1F`, then the message as a string. The client turns every error reply into an `IOException` that includes the message, except in `createTopic`, which logs the error and returns false.

| Request | Reply | When |
| :--- | :--- | :--- |
| any | error "Frame size N is outside 1..16777216" | The 4-byte size is 0, negative, or above 16 MiB. The broker closes the connection after the reply. |
| any | error "Unknown message type" | The type byte names no request. The connection stays open. |
| `PRODUCE`, `FORWARDED_PRODUCE` | `PRODUCE_RESPONSE`, offset, status 0 | The leader appended the record. Followers may not have it yet. |
| `PRODUCE`, `FORWARDED_PRODUCE` | `PRODUCE_RESPONSE`, offset -1, status 1 | The append failed, and the log and index are as they were. The client reports "Produce failed". |
| `PRODUCE`, `FORWARDED_PRODUCE` | error "Message of N bytes exceeds the largest of M bytes this topic accepts" | The message would not fit in a `REPLICATE` frame. |
| `PRODUCE`, `FORWARDED_PRODUCE`, `FETCH` | error "Topic does not exist" | This broker has not loaded the topic. |
| `PRODUCE`, `FORWARDED_PRODUCE`, `FETCH` | error "Partition does not exist" | The topic has no partition with that id. |
| `FORWARDED_PRODUCE`, `FETCH` | error "Not the leader for partition N" | This broker does not lead the partition. |
| `PRODUCE` | error "Leader broker not available" | This broker does not lead the partition and does not know the leader's address, or the partition has no leader. |
| `PRODUCE` | error "Failed to forward to leader" | The forwarded call to the leader failed. |
| `FETCH` | `FETCH_RESPONSE` with 0 or more records | Records from the offset on, within `maxBytes` and one frame. None when the offset is at or past the end of the partition. |
| `METADATA` | `METADATA_RESPONSE` | Always. |
| `CREATE_TOPIC` | `CREATE_TOPIC_RESPONSE` status 0 | The topic is in ZooKeeper, and the brokers loaded it or the 5 s wait ended. |
| `CREATE_TOPIC` | `CREATE_TOPIC_RESPONSE` status 1 | The checks passed, but the write failed: the `multi` failed, or another writer created the topic after the controller's check. |
| `CREATE_TOPIC` | error "Invalid topic name" | The name is empty, longer than 249 characters, `.` or `..`, or holds a character other than ASCII letters, digits, `.`, `_`, and `-`. |
| `CREATE_TOPIC` | error "Topic already exists" | The receiving broker has loaded a topic with exactly that name, or the controller finds a topic, among its own or in ZooKeeper, whose name matches ignoring case. |
| `CREATE_TOPIC` | error "Invalid topic configuration" | The partition count or replication factor is 0 or less, or the replication factor is larger than the number of registered brokers. |
| `CREATE_TOPIC` | error "Too many partitions: the topic's ZooKeeper nodes exceed the 1048575-byte limit of one ZooKeeper request" | The bound in section 6 of [EXPLANATION_AND_THEORY.md](EXPLANATION_AND_THEORY.md#topic-creation) is over the limit. |
| `CREATE_TOPIC` | error "Controller not available" | A broker that is not the controller could not read `/controller`, or `/controller` names that broker itself, left by its own dead session. |
| `CREATE_TOPIC` | error "Controller broker not available" | This broker does not know the controller's address. |
| `CREATE_TOPIC` | error "Failed to forward to controller" | The forwarded call to the controller failed. |
| `CREATE_TOPIC` | error "Failed to create topic" | The controller's event thread refused the task because the broker is stopping, or a ZooKeeper read in the checks failed. |
| `REPLICATE` | one byte, `0x22` or `0x00` | `0x22` when the follower appended the record. `0x00` when it has not loaded the topic or partition, or the append failed. |
| `TOPIC_NOTIFICATION` | one byte, `0x00` or `0x01` | `0x00` when the broker loaded the topic from ZooKeeper. `0x01` when the topic is not in ZooKeeper or loading failed. |

A body too short for its type throws inside the handler. The broker logs the error and closes the connection without a reply, and the caller gets "No data received from broker".

---

### Stage details

#### Stage 1: find the leader
- The client holds one metadata snapshot, the last `METADATA_RESPONSE` from its bootstrap broker. `initialize()` reads the first one.
- `sendOnce` looks up the topic, then the partition, then the leader's address in the snapshot. If the topic or the leader's address is missing, it refreshes the snapshot once and looks again. If it is still missing, `send` throws `IOException` "Topic not found", "Partition not found", or "Leader broker not found".
- A partition with no leader lists leader `-1`, which names no broker, so a produce to it fails here.

#### Stage 2: connect and send
- `Protocol.call` opens a new TCP connection, writes one frame, reads one frame, and closes the connection. It has no timeout, so a leader that accepts the connection and never answers blocks the caller.
- If the connection is refused, `send` refreshes the snapshot and runs stages 1 and 2 once more. It retries only on `ConnectException`, because then nothing reached the broker and a retry cannot append the record twice.
- Any other failure, such as a connection that drops after the request was sent, goes to the caller. The leader may have appended the record.

#### Stage 3: read the frame
- The broker serves each connection on its own thread. `handleClient` loops: read a frame, handle it, read the next, until the client closes.
- `readFrame` reads the 4-byte size and then the whole body, however many reads that takes. A size outside 1 to 16 MiB gets an error reply and closes the connection.
- The first byte of the body picks the handler. `PRODUCE` and `FORWARDED_PRODUCE` both go to `handleProduceRequest`. Only `PRODUCE` may be forwarded.

#### Stage 4: size check
- The largest message a topic accepts is $16{,}777{,}216 - 19 - |t|$ bytes, where $|t|$ is the topic name's length in UTF-8. Every follower must receive the message in one `REPLICATE` frame.
- A larger message is refused before the broker looks up the topic, so nothing is written.

#### Stage 5: topic and partition lookup
- The broker looks in its own `topics` map, which holds the topics it loaded at startup, created as controller, or loaded after a topic notice.
- A broker that has not heard about a new topic yet answers "Topic does not exist". The client waits for the topic to appear in metadata after a create (section 2, Workflow C), and the controller keeps sending notices to a broker that missed one (section 3).

#### Stage 6: leader check and forwarding
- If this broker leads the partition, the produce goes on to stage 7.
- If it does not, a `PRODUCE` is forwarded to the leader this broker knows, as a `FORWARDED_PRODUCE` with the same body, over a new connection with no timeout. The broker relays the leader's reply to the client unchanged.
- A `FORWARDED_PRODUCE` at a broker that does not lead the partition gets "Not the leader for partition N" and is never forwarded again. Two brokers that each name the other as leader cannot pass a produce back and forth.

#### Stage 7: append
- `Partition.append` holds the partition's write lock. It rolls to a new segment if the active one has reached 1 MiB, writes the record, flushes the log, writes the index entry, flushes the index, and only then advances the next offset.
- A failure at any step truncates the log, and the index if it was written, back to where they were. The append returns -1, the broker answers status 1, and the record is not sent to followers.

#### Stage 8: queue replication
- For each follower other than itself whose address the broker knows, `replicateToFollowers` submits one task to the broker's thread pool.
- Each task opens a new connection to the follower and sends `REPLICATE` with the topic, the partition, the leader's offset, and the message. The follower appends at its own next offset and ignores the leader's offset.
- The task logs whether the follower answered `REPLICATE_ACK`. Nothing retries a failed copy, and nothing tells the producer.

#### Stage 9: reply
- The leader writes `PRODUCE_RESPONSE` with the offset and status 0 as soon as it has queued the replication tasks. It does not wait for them.
- The client decodes the reply and returns the offset.

---

### Other requests

**Fetch.** Stages 1 to 3 and 5 run as for a produce, with `FETCH` in place of `PRODUCE`. A broker that does not lead the partition answers "Not the leader for partition N" and never forwards a fetch. The leader reads from the offset with a budget of `min(maxBytes, 16 MiB)` and returns the longest run of records that fits in one frame. When `maxBytes` is at least 1, the first record is always included, even if it alone is larger than `maxBytes`. The client retries a failed fetch once after a refresh, whatever the failure, because reading twice changes nothing.

**Metadata.** Any broker answers from its own state: every broker in its broker map, itself included, and every topic it has loaded, with each partition's leader and followers. It copies the broker list and the topic list before it writes either, so each count matches the entries that follow it. A broker that missed a notice can return stale leaders.

**Create topic.** The receiving broker checks the name, its own topics for the exact name, and that both counts are above 0. A broker that is not the controller reads `/controller` and forwards the request. The controller queues the create on its event thread, rereads `/brokers`, runs the remaining checks, writes the topic in one ZooKeeper `multi`, and tells the other brokers. [Workflow C](#workflow-c-create-a-topic-through-a-broker-that-is-not-the-controller) shows the whole path.

**Topic notification.** The receiving broker runs `loadTopic`, which holds the broker's monitor. It reads the topic's partitions from ZooKeeper, updates the leader and followers of partitions it already has, opens any it lacks, and publishes a new partition list for the topic. It answers `0x00`, or `0x01` if the topic is missing from ZooKeeper or loading failed.

---

## 2. Sequence diagrams

The diagrams use broker ids 1 to 3 and a topic `demo`. "New connection" means `Protocol.call` or, for notices, `Protocol.connect`. Partition data is written as words, so `leader 2, follower 1` stands for the ZooKeeper data `2;1,`.

### Workflow A: produce at replication factor 2

```mermaid
sequenceDiagram
    autonumber
    actor App as Application
    participant C as SimpleKafkaClient
    participant L as Broker 1, leader of demo-0
    participant P as Partition demo-0 on broker 1
    participant F as Broker 2, follower of demo-0

    App->>C: send("demo", 0, bytes)
    C->>C: the snapshot names broker 1 as leader of demo-0
    C->>L: new connection, PRODUCE demo 0 bytes
    L->>L: size check, topic and partition lookup, leader check
    L->>P: append(bytes)
    P->>P: write the record, force the log, write the index entry, force the index
    P-->>L: offset 7
    L-)F: task on the thread pool: new connection, REPLICATE demo 0 offset 7 bytes
    L-->>C: PRODUCE_RESPONSE offset 7, status 0
    C-->>App: 7
    Note over L,F: the reply does not wait for the follower
    F->>F: append at its own next offset, with both flushes
    F-->>L: REPLICATE_ACK
    L->>L: log that replication to follower 2 succeeded
```

If the follower is down, the task's connection fails and the leader logs the failure. The follower never receives that record, and from then on its offsets differ from the leader's.

---

### Workflow B: produce sent to a broker that does not lead the partition

The client's snapshot names broker 2 as the leader of `demo-1`, but the leader has since moved to broker 1.

```mermaid
sequenceDiagram
    autonumber
    participant C as SimpleKafkaClient
    participant B2 as Broker 2
    participant B1 as Broker 1

    C->>B2: new connection, PRODUCE demo 1 bytes
    B2->>B2: demo-1 is loaded, and its leader is broker 1, not broker 2
    alt broker 2 knows broker 1's address
        B2->>B1: new connection, FORWARDED_PRODUCE demo 1 bytes
        alt broker 1 leads demo-1
            B1->>B1: append and replicate as in Workflow A
            B1-->>B2: PRODUCE_RESPONSE offset n, status 0
        else broker 1 does not lead demo-1 either
            B1-->>B2: ERROR_RESPONSE Not the leader for partition 1
        end
        B2-->>C: broker 1's reply, unchanged
    else broker 1 is unknown to broker 2, or the leader is -1
        B2-->>C: ERROR_RESPONSE Leader broker not available
    end
```

If the call from broker 2 to broker 1 fails, broker 2 answers "Failed to forward to leader". The client does not retry either error. After "Leader broker not available" nothing was stored. After "Failed to forward to leader" the leader may have appended the record before the call failed, so a retry can store it twice.

---

### Workflow C: create a topic through a broker that is not the controller

The client's bootstrap broker is broker 2, and the create also goes to broker 2. Two brokers are registered.

```mermaid
sequenceDiagram
    autonumber
    participant C as SimpleKafkaClient
    participant B2 as Broker 2
    participant B1 as Broker 1, controller
    participant Q as clusterEvents on broker 1
    participant ZK as ZooKeeper

    C->>B2: new connection, CREATE_TOPIC demo, 3 partitions, replication 2
    B2->>B2: valid name, demo not loaded here, counts above 0, not the controller
    B2->>ZK: getData /controller
    ZK-->>B2: 1
    B2->>B1: new connection, CREATE_TOPIC demo 3 2
    B1->>B1: the same checks, then queue the create
    B1->>Q: createTopicAsController, and wait for its outcome
    Q->>ZK: getChildren /brokers, and getData with the stat of each other broker's node
    Q->>Q: replication 2 is not above 2 brokers, size bound, no name equal ignoring case
    Q->>ZK: multi: create /topics/demo, its /partitions node, and partitions 0, 1, 2
    ZK-->>Q: all created
    Q->>Q: open partitions 0, 1, 2 under data/1/demo
    Q-)B2: notice thread: new connection, TOPIC_NOTIFICATION demo
    B2->>ZK: read /topics/demo/partitions and each partition's data
    B2->>B2: open partitions 0, 1, 2 under data/2/demo
    B2-->>Q: 0x00, loaded
    Note over Q: waits at most 5 s in all for every notice
    Q-->>B1: CREATED
    B1-->>B2: CREATE_TOPIC_RESPONSE status 0
    B2-->>C: CREATE_TOPIC_RESPONSE status 0
    loop every 50 ms, up to 5 s, until the bootstrap broker lists demo
        C->>B2: new connection, METADATA
        B2-->>C: brokers and topics, demo included
    end
```

With broker 1 listed first in the controller's broker map, the assignment is `demo-0` leader 1, follower 2. `demo-1` leader 2, follower 1. `demo-2` leader 1, follower 2.

If broker 2 has not answered the notice within 5 s, the controller still replies status 0, because the topic is in ZooKeeper. The end of the 5 s wait schedules nothing. If the notice fails, with `0x01`, no reply within 10 s, or a failed connection, the controller schedules a full sync for broker 2 (section 3).

---

### Workflow D: a consumer reads through a leader change

The consumer reads `demo-0` from offset 5. Broker 2 led the partition, and the leader has moved to broker 1.

```mermaid
sequenceDiagram
    autonumber
    actor H as Message handler
    participant Con as SimpleKafkaConsumer thread
    participant C as SimpleKafkaClient
    participant Old as Broker 2, former leader
    participant Boot as Bootstrap broker
    participant New as Broker 1, new leader

    loop while the consumer runs
        Con->>C: fetch(demo, 0, offset 5, 1 MiB)
        C->>Old: new connection, FETCH demo 0 offset 5 maxBytes 1 MiB
        alt broker 2 still leads demo-0
            Old-->>C: FETCH_RESPONSE with offsets 5, 6, 7
        else broker 2 is down, or answers Not the leader
            Old--xC: IOException
            C->>Boot: new connection, METADATA
            Boot-->>C: demo-0 leader is broker 1
            C->>New: new connection, FETCH demo 0 offset 5 maxBytes 1 MiB
            New-->>C: FETCH_RESPONSE with offsets 5, 6, 7
        end
        C-->>Con: three records
        Con->>H: handle(record, 5), then 6, then 7
        Note over Con: the offset advances by one after each handle call returns
    end
```

When a fetch returns no records, the consumer sleeps 100 ms. When both tries of a fetch fail, it logs the failure, sleeps 500 ms, and tries again from the same offset. If the handler throws, the consumer thread stops, and its offset still names the record the handler failed on.

---

### Workflow E: leader failover after a broker stops

Three brokers are registered. Broker 1 is the controller. `demo-0` has leader 2 and follower 1. Broker 3 holds no replica of `demo-0` but serves metadata for it.

```mermaid
sequenceDiagram
    autonumber
    participant B2 as Broker 2, leader of demo-0
    participant ZK as ZooKeeper
    participant B1 as Broker 1, controller
    participant B3 as Broker 3
    participant C as SimpleKafkaClient

    B2->>ZK: stop() closes the ZooKeeper session
    ZK->>ZK: delete the ephemeral /brokers/2
    ZK-)B1: watch event, children of /brokers changed
    B1->>B1: queue onBrokersChanged on clusterEvents
    B1->>ZK: getChildren /brokers, which sets the watch again
    ZK-->>B1: 1, 3
    B1->>B1: remove broker 2 from the broker map
    B1->>ZK: read every topic again
    B1->>B1: demo-0 was leader 2, follower 1. Broker 1 is the first live replica
    B1->>ZK: setData /topics/demo/partitions/0 to leader 1, follower 2
    B1-)B3: notice thread: TOPIC_NOTIFICATION demo
    B3->>ZK: read demo's partitions
    B3->>B3: demo-0 leader becomes 1
    B3-->>B1: 0x00, loaded
    C->>B2: PRODUCE demo 0, from a snapshot that still names broker 2
    B2--xC: connection refused
    C->>B3: METADATA, to its bootstrap broker
    B3-->>C: demo-0 leader is broker 1
    C->>B1: PRODUCE demo 0
    B1-->>C: PRODUCE_RESPONSE offset n, status 0
```

A broker that crashes, rather than stopping, keeps its ZooKeeper session until the session expires, up to 30 s later. Until then its node stays in `/brokers`, nothing moves, and produces to its partitions fail. If broker 1 had stopped too, `demo-0` would have no live replica, its leader would become `-1`, and requests for it would fail until a replica returned.

The new leader takes over with whatever its log holds. Records broker 2 acknowledged that had not reached broker 1 are lost, and broker 1 hands out their offsets again.

---

### Workflow F: a broker joins and misses a notice

Broker 1 is the controller. Broker 3 starts for the first time, or restarts.

```mermaid
sequenceDiagram
    autonumber
    participant B3 as Broker 3
    participant ZK as ZooKeeper
    participant B1 as Broker 1, controller

    B3->>ZK: connect, read every topic, create /brokers/3 with host and port
    ZK-)B1: watch event, children of /brokers changed
    B1->>ZK: getChildren /brokers, then getData with the stat of each other broker's node
    B1->>B1: a czxid it has not seen, so broker 3 registered. Store its address
    B1->>B1: rebalance. Broker 3 is not synced, so start a full sync
    B1->>B3: notice thread, one connection: TOPIC_NOTIFICATION for each topic, one at a time
    alt every notice answered 0x00 within 10 s
        B3-->>B1: 0x00 for each topic
        B1->>B1: broker 3 synced for this registration, failure count reset
    else a notice answered 0x01, no reply in 10 s, or the connection failed
        B3--xB1: failure
        B1->>B1: not synced. First failure in a row, so one full sync is scheduled in 1 s
        Note over B1: further failures while it waits schedule nothing more
        B1->>B3: after 1 s, a full sync on a new connection
        Note over B1,B3: each failure in a row doubles the wait, up to 30 s
    end
```

A restarted broker gets a new `czxid` even if the controller never saw its old node disappear, so the controller rereads its address and sends it every topic, whether it came back on the same port or a new one.

---

### Workflow G: controller election after the controller stops

Three brokers are registered. Broker 1 is the controller, and brokers 2 and 3 each hold an exists watch on `/controller`.

```mermaid
sequenceDiagram
    autonumber
    participant B1 as Broker 1, controller
    participant ZK as ZooKeeper
    participant B2 as Broker 2
    participant B3 as Broker 3

    B1->>ZK: stop() closes the ZooKeeper session
    ZK->>ZK: delete the ephemeral /controller and /brokers/1
    ZK-)B2: watch events, /controller deleted and /brokers changed
    ZK-)B3: watch events, /controller deleted and /brokers changed
    par broker 2 runs electController on its event thread
        B2->>ZK: exists /controller
        ZK-->>B2: no
        B2->>ZK: create /controller as ephemeral, data 2
        ZK-->>B2: created
        B2->>B2: controller. Term plus 1, sync records cleared
    and broker 3 runs electController on its event thread
        B3->>ZK: exists /controller
        alt broker 2's node is already there
            ZK-->>B3: yes
        else both checked before either created
            ZK-->>B3: no
            B3->>ZK: create /controller as ephemeral, data 3
            ZK-->>B3: NodeExistsException
            B3->>B3: log the failed election, run it again in 2 s
        end
        B3->>ZK: getData /controller, which is 2, and set an exists watch
    end
    B2->>ZK: getChildren /brokers, then read every topic
    B2->>B2: move each partition led by broker 1 to its first live replica
    B2->>ZK: write the moved partitions
    B2->>B3: full sync: TOPIC_NOTIFICATION for every topic, over one connection
    B3-->>B2: 0x00 for each topic
```

Each broker gets two watch events. Whichever task runs first on its event thread starts the election, and the second finds the election settled. A create that was queued on broker 1 before it stopped never runs. A create queued behind the broker change that ends a broker's controller role is forwarded to the new controller when it runs.

---

## 3. Controller sync state for each broker

The controller keeps four records for each other broker, all on its event thread: the registration id it last saw (`brokerRegistrations`), the registration it last synced (`syncedBrokers`), the registration a full sync is running for (`fullSyncsRunning`), and the registration a scheduled retry is for (`retriesPending`), plus the count of failures in a row (`failedSyncs`). Each record names a registration, so results for an older registration of the same broker are ignored.

A broker's state for its current registration is one of these:
- **Unsynced.** Registered, but no full sync has reached this registration in this controller term.
- **Full sync running.** Every topic is on its way over one connection.
- **Synced.** A full sync reached this registration and the broker loaded every topic.
- **Retry pending.** A notice failed, and one full sync is scheduled for when the wait ends.

| Current state | Event | Next state | Action |
| :--- | :--- | :--- | :--- |
| Not registered | Its node appears, or reappears with a new `czxid` | Unsynced | Store the address and the registration id. |
| Unsynced | Rebalance, after a broker change or a new election | Full sync running | Send a notice for every topic, one at a time, over one connection. |
| Full sync running | Every notice answered `0x00` | Synced | Clear the failure count. |
| Unsynced, Full sync running, or Synced | Any notice to this registration fails: `0x01`, no reply in 10 s, or a failed connection | Retry pending | Add 1 to the failure count $f$. Schedule one full sync after $\min(30, 2^{\min(f-1, 5)})$ s. |
| Synced or Full sync running | Rebalance that moved leaders | unchanged | Also send notices for the topics whose leaders moved. |
| Any registered state | A new topic is created | unchanged | Send a notice for the new topic. The create waits up to 5 s for it. A failure of that notice moves the broker to Retry pending, or schedules nothing new if a retry is already pending. |
| Retry pending | Rebalance, or another notice fails | Retry pending | Send nothing more for the rebalance and schedule nothing more. The pending full sync covers every topic. |
| Retry pending | The wait ends | Full sync running | Start the full sync, unless the broker has left or registered again. |
| Any | The broker's node disappears | Not registered | Drop its address. Later results for it are ignored. |
| Any | The broker registers again | Unsynced, for the new registration | Results and retries for the old registration are ignored. |
| Any | This broker loses its controller role | none | Results that arrive afterward are ignored. |
| Any | This broker becomes controller again | Unsynced | A new term. The synced, running, retry, and failure-count records are cleared, and results from the old term are ignored. The registration ids are kept. |


---

## 4. Broker start and stop

### Start
`SimpleKafkaBroker.start()` runs these steps once:

1. Bind the server socket to the host and port from the command line.
2. Connect to ZooKeeper on `localhost` at the given port, with a 30 s session timeout, and wait until the session is connected. Without a reachable ZooKeeper, the ZooKeeper client keeps trying and the broker waits here.
3. Create `/brokers`, `/topics`, and `/controller` as empty persistent nodes if they are missing.
4. Load every topic in ZooKeeper. Each partition this broker holds is opened, and its log is recovered (section 3 of [EXPLANATION_AND_THEORY.md](EXPLANATION_AND_THEORY.md#recovery-on-restart)).
5. Create the ephemeral `/brokers/<id>` with `host:port`. If the node of this broker's previous session still exists, the create fails. While that node is listed, the broker counts itself as registered. When the old session ends, ZooKeeper deletes the node, the broker-list watch fires, and the broker creates its node then (`StaleBrokerSessionTest`).
6. Queue a read of the broker list, which also sets the watch on it.
7. Run an election on the event thread and wait for it, so a create sent right after `start()` returns finds the controller settled.
8. Start accepting connections.

Topics load before the broker registers, so the controller never sees the broker before it has read ZooKeeper's topics.

### Stop
`stop()` runs once, from `main`'s shutdown hook on Ctrl+C or from the tests:

1. Close the server socket and every open client connection.
2. Stop the event thread, and wait up to 5 s for its current task.
3. Close every partition's active segment.
4. Stop the thread pool, and wait up to 5 s.
5. Close the ZooKeeper session. ZooKeeper deletes `/brokers/<id>`, and `/controller` if this broker held it, at once, and the other brokers' watches fire.

A broker killed without running `stop()` skips step 5, so its nodes stay until its session expires, up to 30 s later. The tests stop brokers with `stop()`, so their failovers start at once.

---

## 5. Command-line arguments and constants

NanoKafka reads no configuration files or environment variables. Everything else is fixed in the code.

### Command-line arguments

| Program | Arguments | Notes |
| :--- | :--- | :--- |
| `java -jar target/build-your-own-kafka-1.0-SNAPSHOT.jar` | `<brokerId> <host> <port> [zkPort]` | Runs `SimpleKafkaBroker`. `zkPort` defaults to 2181. ZooKeeper's host is always `localhost`. Data goes to `data/<brokerId>` under the working directory. |
| `com.simplekafka.client.SimpleKafkaProducer` | `<broker> <port> <topic>` | Creates the topic if missing, sends 10 messages one second apart, and exits. |
| `com.simplekafka.client.SimpleKafkaConsumer` | `<broker> <port> <topic> <partition>` | Reads the partition from offset 0 until you press Enter. |
| `scripts/zookeeper.sh` | `[port] [data directory]` | Defaults to 2181 and `${TMPDIR:-/tmp}/nanokafka-zookeeper`. Starts a standalone ZooKeeper with the test classpath. |

### Constants

| Constant | Value | File | What it does |
| :--- | :--- | :--- | :--- |
| `SESSION_TIMEOUT` | 30,000 ms | `ZookeeperClient.java` | The ZooKeeper session timeout each broker asks for. It sets how long a crashed broker stays registered. |
| `DEFAULT_SEGMENT_SIZE` | 1 MiB | `Partition.java` | Size at which the next append starts a new segment. |
| `MAX_FRAME_BYTES` | 16 MiB | `Protocol.java` | The largest frame body. It also caps a fetch's `maxBytes`. |
| `NOTICE_TIMEOUT_MILLIS` | 10,000 ms | `SimpleKafkaBroker.java` | Time a broker has to accept a notice connection, and to answer each notice. |
| `BROKER_LIST_RETRY_MILLIS` | 1,000 ms | `SimpleKafkaBroker.java` | Wait before reading `/brokers` again after ZooKeeper failed a read. |
| `SYNC_RETRY_MIN_MILLIS`, `SYNC_RETRY_MAX_MILLIS` | 1,000 ms, 30,000 ms | `SimpleKafkaBroker.java` | First and longest wait before a full sync is sent again. |
| Create notice wait | 5 s in all | `SimpleKafkaBroker.createTopic` | How long a create waits for the other brokers to load the new topic. |
| Election retries | 1 s, 2 s | `SimpleKafkaBroker.electController` | Wait before the next election when `/controller` exists with no data, and after an election threw. |
| `ZOOKEEPER_MAX_REQUEST_BYTES` | 0xfffff bytes | `SimpleKafkaBroker.java` | ZooKeeper's default `jute.maxbuffer`. A topic's `multi` must fit under it. |
| Topic name length | 249 characters | `SimpleKafkaBroker.isValidTopicName` | The longest topic name. |
| Stop waits | 5 s, 5 s | `SimpleKafkaBroker.stop` | How long `stop()` waits for the event thread and then the thread pool. |
| `TOPIC_VISIBLE_TIMEOUT_NANOS` | 5 s | `SimpleKafkaClient.java` | How long `createTopic` waits for the new topic to appear in metadata, polling every 50 ms. |
| `DEFAULT_PARTITIONS`, `DEFAULT_REPLICATION` | 3, 2 | `SimpleKafkaProducer.java` | The topic the producer creates. The replication factor drops to the number of brokers in the metadata if that is smaller. |
| `MAX_BYTES`, `POLL_INTERVAL_MS`, `RETRY_BACKOFF_MS` | 1 MiB, 100 ms, 500 ms | `SimpleKafkaConsumer.java` | Fetch size, sleep after an empty fetch, and sleep after a failed fetch. |

---

## 6. Verification and benchmarks

### Run the test suite

```sh
mvn package
```

This builds the jar and runs every test, in about 2 to 3 minutes on an Apple M3 Pro. CI runs `mvn -B verify` on Ubuntu with Temurin JDK 11 for every push to `main` and every pull request (`.github/workflows/ci.yml`). To run one class:

```sh
mvn test -Dtest=LeaderFailoverTest
```

Most tests use `TestCluster` (`src/test/java/com/simplekafka/TestCluster.java`), which starts an embedded ZooKeeper server and real brokers on free localhost ports inside the test JVM. Surefire runs the tests from `target/test-cwd`, so broker data lands there and not in the repository. The tests print many `SEVERE` lines and stack traces on purpose, because they stop brokers and ZooKeeper sessions.

Some tests replace a broker with a fake one. `SilentBroker` accepts connections and never answers, and `RecordingBroker` registers in ZooKeeper, records the notices it gets, and can drop or ignore its first connections.

| Area | Test classes |
| :--- | :--- |
| Log storage, appends, recovery | `PartitionTest`, `PartitionAppendFailureTest`, `RejectedAppendTest` |
| Framing and size limits | `WireFramingTest`, `FetchFrameLimitTest` |
| Connections and shutdown | `ConnectionHandlingTest`, `BrokerShutdownTest`, `StoppedBrokerThreadsTest` |
| Produce, fetch, replication, forwarding | `ProduceFetchTest`, `ReplicationTest`, `ProduceForwardingTest` |
| Topic creation and metadata | `CreateTopicTest`, `CreateTopicReadyTest`, `CreateTopicVisibilityTest`, `CreateTopicWhileControllerBusyTest`, `MetadataDuringTopicCreationTest`, `TopicNameTest` |
| Broker changes during a create | `BrokerMembershipDuringCreateTest`, `BrokerStopDuringCreateTest`, `ControllerStopDuringCreateTest` |
| Topic notices, controller sync, and broker registration | `PartialTopicLoadTest`, `TopicNoticeRetryTest`, `BrokerListReadFailureTest`, `BrokerAddressChangeTest`, `StaleBrokerSessionTest` |
| Elections and failover | `ControllerRestartTest`, `StaleControllerSessionTest`, `LeaderFailoverTest` |
| Clients | `ClientMetadataRefreshTest`, `ProducerTest`, `ConsumerTest` |

The README's What works section names the test behind each claim. Its Known limits section marks the claims that come from the code and not from a test.

### Run the benchmarks

```sh
scripts/bench.sh
```

The script builds the code, runs four scenarios (partition append throughput, single-message read latency, end-to-end latency through a two-broker cluster, and concurrent produce throughput), and writes a report to `bench/results/`. Each report records the machine, the JDK, and the git commit. [bench/README.md](bench/README.md) explains each scenario and how to read a report, and the README's Benchmarks section summarizes the recorded results. Do not run the benchmarks and the test suite at the same time, because both open many short-lived connections.
