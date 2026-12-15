# Concepts behind NanoKafka

This document explains the ideas NanoKafka is built on and how the code in this repository applies each one. It covers the partitioned log, durability and crash recovery, the wire protocol, coordination through ZooKeeper, the controller, replication, and the clients. Statements about NanoKafka describe the code on `main` and name the files that implement them. Where Apache Kafka works differently, the section says how, so the gap between this study project and the real system stays visible. [WORKFLOW_AND_LIFECYCLE.md](WORKFLOW_AND_LIFECYCLE.md) follows each request through the brokers step by step.

---

## Table of contents
1. [Why a partitioned, replicated log](#1-why-a-partitioned-replicated-log)
2. [The partitioned log](#2-the-partitioned-log)
3. [Durability and crash recovery](#3-durability-and-crash-recovery)
4. [The wire protocol](#4-the-wire-protocol)
5. [Coordination through ZooKeeper](#5-coordination-through-zookeeper)
6. [The controller](#6-the-controller)
7. [Replication](#7-replication)
8. [Clients and delivery semantics](#8-clients-and-delivery-semantics)
9. [What NanoKafka does not do](#9-what-nanokafka-does-not-do)
10. [References](#10-references)

---

## 1. Why a partitioned, replicated log

A log, in the sense Jay Kreps uses in *The Log*, is an append-only sequence of records ordered by time. Each record gets the next number in the sequence, called its offset. Writers only append. Readers keep their own position and read forward from it, so the log does not track who has read what, and many readers can read the same records at their own pace. Kafka builds a messaging system on this idea: producers append to a log, and consumers read it by offset.

One log on one machine runs into three problems, and each part of NanoKafka answers one of them:

- **One disk limits throughput.** A topic is split into partitions, and each partition is its own log, which can live on a different broker. Order holds within a partition, not across partitions (section 2).
- **A machine can fail.** Each partition has a leader and followers. The leader copies each record to the followers, and a follower can take over when the leader stops (section 7).
- **Brokers must agree on who leads what.** ZooKeeper stores the broker list, the topics, and each partition's leader (section 5). Each broker registers itself there, and one broker, the controller, makes every change to topics and partition leaders (section 6).

```
    ┌───────────────────────────────────────────────────────────────────┐
    │                             ZooKeeper                             │
    │                 /brokers    /controller    /topics                │
    └───────────────────────────────────────────────────────────────────┘
                    ▲                                    ▲
                    │  register, watch,                  │
                    │  read, write                       │
    ┌──────────────────────────────┐     ┌──────────────────────────────┐
    │ Broker 1, the controller     │     │ Broker 2                     │
    │ data/1/<topic>/<partition>/  │ ◄─► │ data/2/<topic>/<partition>/  │
    └──────────────────────────────┘     └──────────────────────────────┘
                    ▲                                    ▲
                    │  produce, fetch,                   │
                    │  metadata, create topic            │
    ┌───────────────────────────────────────────────────────────────────┐
    │ SimpleKafkaClient, used by SimpleKafkaProducer                    │
    │ and SimpleKafkaConsumer                                           │
    └───────────────────────────────────────────────────────────────────┘
```

Between brokers, the arrow carries replication, the controller's topic notices, and forwarded produces and creates.

Each piece lives in one file under `src/main/java/com/simplekafka/`:

| Piece | File | Role |
| :--- | :--- | :--- |
| Partition log | `broker/Partition.java` | Segments of `.log` and `.index` files, appends, reads, and recovery |
| Wire protocol | `broker/Protocol.java` | Message types, framing, encoders and decoders, and the deadline timer for controller notices |
| Broker and controller | `broker/SimpleKafkaBroker.java` | Request handling, replication, the controller's election, rebalances, topic creation, and broker sync |
| ZooKeeper access | `broker/ZookeeperClient.java` | The ZooKeeper calls the broker makes |
| Client | `client/SimpleKafkaClient.java` | Metadata cache, routing to leaders, and one retry after a failure |
| Producer and consumer | `client/SimpleKafkaProducer.java`, `client/SimpleKafkaConsumer.java` | Command-line examples built on the client |

---

## 2. The partitioned log

### Offsets and ordering
Each partition numbers its records from 0, and each partition counts on its own. Offset 5 of partition 0 and offset 5 of partition 1 are unrelated records. A consumer that reads one partition sees its records in offset order. Nothing orders records across partitions.

`SimpleKafkaProducer.send(String)` picks a random partition for each message, so two messages from one producer can land in different partitions and be read in either order. Kafka's producer can instead hash a record key to pick the partition, which keeps every record with the same key in one partition and in order. NanoKafka records have no key.

### Files on disk
A broker keeps each partition it holds in its own directory under the working directory:

```
data/<broker id>/<topic>/<partition>/
    00000000000000000000.log      records with offsets 0 to 4,321
    00000000000000000000.index    one 16-byte entry per record in that .log
    00000000000000004322.log      the next segment, whose first offset is 4,322
    00000000000000004322.index
```

A segment is one `.log` file and its `.index` file. The file name is the segment's base offset, the offset of its first record, padded to 20 digits. Only the last segment, the active one, takes appends. Before each append, `Partition.append` checks the active segment's size. If it is already 1 MiB or more (`DEFAULT_SEGMENT_SIZE`), the append starts a new segment whose base offset is the offset about to be written. A segment can therefore pass 1 MiB by up to one record.

Each record in a `.log` file is a 4-byte big-endian length followed by that many bytes of payload:

```
.log    ┌──────────┬───────────────┬──────────┬───────────────┬───
        │ length 4 │ payload       │ length 4 │ payload       │ ...
        └──────────┴───────────────┴──────────┴───────────────┴───
        position 0                 position 4 + first length

.index  ┌──────────────────┬──────────────────┐
        │ offset (8 bytes) │ position (8)     │  one entry per record, in offset order
        └──────────────────┴──────────────────┘
```

A record carries no checksum, timestamp, key, or headers. Kafka's record batches carry all four, including a CRC-32C checksum over the batch.

### Finding a record
Reading offset $o$ takes two steps (`findSegmentForOffset` and `findPositionForOffset`):

1. A binary search over the segments' base offsets finds the segment $s$ with $\text{base}_s \le o < \text{base}_{s+1}$. With $S$ segments, that is $O(\log S)$ comparisons in memory.
2. The index is dense: it has one entry for every record. Entry $k$ of segment $s$ describes offset $\text{base}_s + k$, so the entry for $o$ sits at a fixed byte position in the `.index` file:

$$\text{index position} = 16 \times (o - \text{base}_s)$$

One seek and one 16-byte read give the record's byte position in the `.log` file. The reader computes the entry's place from the offset and does not check the offset stored in the entry.

Kafka's offset index is sparse instead. It writes one 8-byte entry, a 4-byte relative offset and a 4-byte position, about every `index.interval.bytes` (4096 bytes by default) of log. A lookup binary-searches the index for the nearest entry at or before the offset and scans the log forward from there. A sparse index stays small enough to keep in memory. NanoKafka's dense index costs 16 bytes per record but needs no scan.

Each read opens the `.index` file and the `.log` file and closes them again. On an Apple M3 Pro, `scripts/bench.sh` measured a single-message read at about 23 µs at any position in partitions of 2 to 20 segments, with the files in the page cache, and the report names opening the files as the main cost. Kafka keeps its segment files open.

### Reading a range
`Partition.readMessages(offset, maxBytes)` reads forward from the record's position, across segment boundaries, until the partition ends or the next record would pass `maxBytes`. Each record costs its length plus 4 bytes against the budget. When `maxBytes` is at least 1, the first record is always returned, even when it alone is larger than `maxBytes`, so a reader whose limit is smaller than one record still makes progress. A read at or past the partition's next offset returns nothing.

The broker caps `maxBytes` at the frame limit of 16 MiB, and `Protocol.encodeFetchResponse` keeps only the longest run of records, from the first, that fits in one response frame (section 4).

---

## 3. Durability and crash recovery

### What an append does
`Partition.append` holds the partition's write lock for the whole append. Reads take the read lock, so they wait for an append to finish and never see half of one. The append runs these steps in order:

```
1. Write [length][payload] at the end of the active .log file.
2. force(true) on the .log file.
3. Write [offset][position] at the end of the .index file.
4. force(true) on the .index file.
5. Advance the next offset and return the record's offset.
```

`FileChannel.force(true)` asks the operating system to write the file's content and metadata to the storage device before it returns. Only after step 5 does the broker reply to the producer, so a record the broker acknowledged was on the leader's disk first.

### The cost of two flushes
Each append waits for two device flushes, one after the other. That puts an upper bound on appends per second for one partition:

$$\text{appends per second} \le \frac{1}{t_{\text{log force}} + t_{\text{index force}}}$$

On the Apple M3 Pro in the committed benchmark report, one partition appended about 184 messages per second with 1 KB messages. In the same repetitions, a log force followed by an index force, with no NanoKafka code around them, took 0.93 times as long as a 100-byte append, so the two flushes are nearly all of an append's time. The README rounds the rate to near 190 messages per second. Appends to different partitions run in parallel, but each still waits for its own two flushes: 16 threads on 4 partitions reached about 240 messages per second, limited by the disk's flush rate.

Kafka makes a different trade. By default it does not flush each message: `log.flush.interval.messages` defaults to `Long.MAX_VALUE` and `log.flush.interval.ms` is unset, so the operating system decides when to write dirty pages, apart from flushes when a segment rolls and at shutdown. It counts on replication for durability: a record acknowledged with `acks=all` is in the memory of every in-sync replica, and losing it needs every one of them to fail before writing it.

### When an append fails
If a write, either flush, or the index write throws, `append` truncates the `.log` file back to where the record started, and the index write truncates the `.index` file back to its old size. It then returns -1. The next offset does not advance, so the next append reuses the same offset and position. The broker answers the producer with status 1, and a record that failed on the leader is never sent to followers (`PartitionAppendFailureTest`, `RejectedAppendTest`).

### Recovery on restart
When a broker loads a partition, `Partition.initialize` rebuilds what a crash could have left half done:

1. It lists the directory and skips every file whose name is not 20 digits followed by `.log` or `.index`, such as the `._` files macOS can leave beside them.
2. It sorts the segments by base offset.
3. For each older segment whose `.index` file is missing, it rebuilds the index from the `.log` file.
4. It always rebuilds the active segment's index from its `.log` file. It walks the records from position 0, and it stops at the first length prefix that is negative or that claims more bytes than the file holds. It truncates the file there and forces the truncation to disk. That drops a record a crash cut short.
5. It sets the next offset to the active segment's base offset plus the number of complete records it found, and opens the active segment for appends.

```
before:  [len|payload][len|payload][len|pay      ← crash during the third write
after:   [len|payload][len|payload]              ← truncated, next offset = base + 2
```

Recovery checks lengths only. A record whose bytes changed but whose length still fits passes as valid, because there is no checksum. An older segment whose index file exists is trusted as it is, even if it is wrong. If loading fails, the partition has no open segment, and it rejects every append with an error.

Kafka's recovery after an unclean shutdown validates each record batch in the segments it has not flushed, checksums included, and truncates at the first invalid batch.

---

## 4. The wire protocol

### Framing
TCP delivers a stream of bytes, not messages. One `read` can return part of a request, or the end of one request and the start of the next. The receiver needs to know where each message ends. NanoKafka uses length-prefix framing (`Protocol.writeFrame` and `Protocol.readFrame`):

```
┌──────────────────────┬───────────────────────────────────────┐
│ size: 4 bytes,       │ body: size bytes                      │
│ big-endian int       │ 1-byte message type, then its fields  │
└──────────────────────┴───────────────────────────────────────┘
1 ≤ size ≤ 16,777,216 (MAX_FRAME_BYTES, 16 MiB)
```

`readFrame` reads until it has all 4 bytes of the size and then all of the body, however many reads that takes. It returns null when the peer closes the connection before sending a byte, throws `EOFException` when the peer closes in the middle of a frame, and throws `ProtocolException` for a size outside 1 to 16 MiB. A broker that reads a bad size sends an error response and closes the connection (`WireFramingTest`).

### Message layouts
Integers are big-endian. A string is a 2-byte length followed by that many UTF-8 bytes.

| Type | Byte | Body after the type byte | Reply |
| :--- | :--- | :--- | :--- |
| `PRODUCE` | `0x01` | topic, partition (int), message length (int), message bytes | `PRODUCE_RESPONSE` |
| `FETCH` | `0x02` | topic, partition (int), offset (long), maxBytes (int) | `FETCH_RESPONSE` |
| `METADATA` | `0x03` | nothing | `METADATA_RESPONSE` |
| `CREATE_TOPIC` | `0x04` | topic, partition count (int), replication factor (short) | `CREATE_TOPIC_RESPONSE` |
| `REPLICATE` | `0x21` | topic, partition (int), leader's offset (long), message length (int), message bytes | one byte: `0x22` (`REPLICATE_ACK`) on success, `0x00` on failure |
| `TOPIC_NOTIFICATION` | `0x23` | topic | one byte: `0x00` loaded, `0x01` failed |
| `FORWARDED_PRODUCE` | `0x24` | the same as `PRODUCE` | `PRODUCE_RESPONSE` |
| `PRODUCE_RESPONSE` | `0x11` | offset (long), status (byte, 0 for success) | |
| `FETCH_RESPONSE` | `0x12` | count (int), then per record: offset (long), length (int), bytes | |
| `METADATA_RESPONSE` | `0x13` | broker count (int), then per broker: id (int), host, port (int). Topic count (int), then per topic: name, partition count (int), then per partition: id (int), leader (int), follower count (int), follower ids (int each) | |
| `CREATE_TOPIC_RESPONSE` | `0x14` | status (byte, 0 for created, 1 for failed) | |
| `ERROR_RESPONSE` | `0x1F` | error message | |

The broker answers a type it does not know with `ERROR_RESPONSE` "Unknown message type" and keeps the connection open. A body too short for its type throws inside the handler, and the broker closes the connection without a reply.

### Size limits
A message has to fit in every frame that carries it. The largest container is the `REPLICATE` frame, whose fixed fields take 19 bytes plus the topic name. So the largest message a topic accepts is:

$$\text{maxMessageBytes}(t) = 16{,}777{,}216 - 19 - |t|_{\text{UTF-8}}$$

The broker rejects a larger produce with an error before it writes anything (`Protocol.maxMessageBytes`). A fetch can match more bytes than one frame holds, so `encodeFetchResponse` keeps the longest prefix of records that fits, and the reader asks again from the next offset (`FetchFrameLimitTest`).

### Connections
The broker accepts connections on one thread and serves each connection on its own thread from a cached thread pool, with blocking sockets (`acceptConnections` and `handleClient`). One connection can carry many requests, one after another. The broker reads a frame, handles it, writes the reply, and reads the next.

The client and the broker's own forwarding calls use `Protocol.call`, which opens a new TCP connection for each request, sends one frame, reads one frame, and closes. Each closed connection holds its local port in TIME_WAIT. With macOS defaults of 16,384 ephemeral ports and a 30 s TIME_WAIT, one host can open about $16{,}384 / 30 \approx 546$ new connections per second. A produce at replication factor $N$ opens $N$ connections, one from the client and one from the leader to each follower.

`Protocol.call` has no timeout. Only the controller's topic notices have one. They use `Protocol.connect`, which gives up on a connection after 10 s, and `Protocol.exchange`, which schedules a task on a daemon timer thread to close the channel after 10 s. Closing a channel wakes a thread blocked reading it with an `AsynchronousCloseException`, and `exchange` turns that into a `SocketTimeoutException`.

Kafka's protocol differs in ways that matter at scale. Every request header carries an API key, an API version, a correlation id, and a client id. Clients keep connections open and can send several requests before the replies come back, matching each reply to its request by correlation id. NanoKafka's frames have no version and no correlation id, and the client's `correlationId` field is never sent.

---

## 5. Coordination through ZooKeeper

### What ZooKeeper provides
ZooKeeper stores a small tree of nodes, called znodes, each with a path and a little data. A few of its properties carry most of NanoKafka's coordination:

- **Sessions.** A client connects with a session timeout and keeps the session alive with heartbeats. If the server hears nothing for the timeout, the session expires. The server bounds the timeout to between `minSessionTimeout` and `maxSessionTimeout`, which default to 2 and 20 times its tick time.
- **Ephemeral nodes.** A node created as ephemeral is deleted when the session that created it ends, by a clean close or by expiry. Its presence says that its owner is alive.
- **Watches.** A read can set a watch. ZooKeeper sends one event when the node or its list of children next changes, and the watch is then gone. To keep watching, the client reads again and sets a new watch. Changes that happen between the event and the next read produce no event of their own, so the client learns about them only from what that read returns.
- **Transaction ids.** Every change gets a zxid, a number that only grows. A node's stat records `czxid`, the zxid of the change that created it. A node deleted and created again under the same path gets a new `czxid`.
- **Multi.** `multi` applies a list of operations as one transaction: all of them happen, or none do.

### NanoKafka's tree

```
/brokers                          persistent
/brokers/<id>                     ephemeral   "host:port"
/controller                       ephemeral   "<id of the controller>"
/topics                           persistent
/topics/<topic>                   persistent  no data
/topics/<topic>/partitions        persistent  no data
/topics/<topic>/partitions/<n>    persistent  "<leader>;<follower>,<follower>,"
```

A partition node's data names the leader, a semicolon, and each follower followed by a comma. `2;1,` means broker 2 leads and broker 1 follows. A leader of `-1` means the partition has no leader. When a broker connects, `ZookeeperClient.connect` creates `/brokers`, `/topics`, and `/controller` as empty persistent nodes if they are missing. The first election deletes the empty `/controller` and creates the ephemeral one (section 6). Every node uses ZooKeeper's open ACL, so any ZooKeeper client can change it.

### How NanoKafka uses each property

| Property | Use in NanoKafka | Code |
| :--- | :--- | :--- |
| Ephemeral node | `/brokers/<id>` says broker `<id>` is alive and where it listens. `/controller` says which broker is the controller. | `createBrokerNode`, `electController` |
| Session timeout | 30 s (`SESSION_TIMEOUT`). A stopped broker's session closes at once, so its nodes vanish at once. A crashed broker's nodes stay until its session expires, up to 30 s later. | `ZookeeperClient` |
| Children watch | Every read of `/brokers` sets the same `brokersWatcher`, which queues `onBrokersChanged` when the list changes. A failed read is retried after 1 s, and the retry sets the watch again. | `refreshBrokers`, `readBrokersOrRetry` |
| Exists watch | A broker that loses an election watches `/controller` and runs a new election when the node is deleted, created, or changed. | `watchNode`, `onControllerChange` |
| `czxid` | The controller stores each broker's `czxid` as its registration id. A broker that restarted, even on a new port and even if the controller never saw its node disappear, has a new `czxid`, so the controller rereads its address and sends it every topic. | `refreshBrokers`, `brokerRegistrations` |
| `multi` | A new topic's nodes are written in one transaction, so a controller crash leaves the whole topic or none of it. | `createPersistentNodes` |

The `czxid` check covers a gap in one-time watches. A broker that restarts quickly deletes and recreates `/brokers/<id>`. If both changes land between a watch event and the controller's next read, the controller sees the same list of ids as before. Only the new `czxid` shows that the broker restarted (`BrokerAddressChangeTest`).

ZooKeeper delivers watch events on its own event thread. NanoKafka's watchers only queue work onto the controller's event thread (section 6), so a slow controller task never blocks ZooKeeper's thread.

Each request to the ZooKeeper server has a size limit, `jute.maxbuffer`, which is 0xfffff bytes (1 MiB minus 1) by default. A topic's `multi` must fit under it, which limits the number of partitions in one topic (section 6).

When a broker's session expires, `ZookeeperClient` opens a new session, but the broker neither registers again nor sets its watches again. The README lists this as a known limit.

Kafka used ZooKeeper in much the same way: ephemeral broker nodes, an ephemeral controller node, and topic and partition state in znodes. KIP-500 replaced ZooKeeper with KRaft, a Raft quorum of controllers that stores the cluster's metadata in a log of its own, and Kafka 4.0 removed ZooKeeper mode.

---

## 6. The controller

### Election
Every broker tries to create the ephemeral `/controller` node with its own id as data. ZooKeeper lets only one create succeed, and that broker becomes the controller (`electController`):

1. If `/controller` exists with empty data, the broker deletes it. That is the persistent placeholder `ZookeeperClient.connect` created.
2. If `/controller` does not exist, the broker tries to create it as ephemeral. Success makes this broker the controller.
3. A broker that did not win reads the controller's id and sets an exists watch on `/controller`.
4. When the controller's session ends, its `/controller` node is deleted, the watch fires on every other broker, and each one runs the election again.

ZooKeeper's recipes page describes a leader election built on sequential ephemeral nodes, where each candidate watches only the one before it, so a leader's exit wakes one broker rather than all of them. NanoKafka's version wakes every broker, which costs nothing at two or three brokers.

A broker that wins increments its `controllerTerm` and clears its record of which brokers it has synced. Results of notices sent in an earlier term are then ignored. The term is local. Other brokers never see it, so they cannot refuse orders from a controller that has lost its role. Kafka's ZooKeeper-mode controller incremented a shared `/controller_epoch` on each election, and brokers rejected requests that carried an older epoch. Without that fence, a NanoKafka controller whose own session expired can keep acting beside the new one (README, Known limits).

### One event thread
Broker changes, elections, rebalances, topic creation, notice results, and retries all run on `clusterEvents`, a single-threaded scheduled executor. Each task runs to completion before the next starts, so each sees the effects of the one before, and they need no locks among themselves. ZooKeeper watchers and request threads only queue work there.

```
ZooKeeper event thread          request threads             notice threads
  /brokers changed                CREATE_TOPIC on the         a notice batch ended
  /controller changed             controller
        │                               │                         │
        └──────────────┬────────────────┴─────────────────────────┘
                       ▼
        clusterEvents: one task at a time, delayed tasks for retries
          onBrokersChanged → rebalancePartitions
          electController  → refreshAndRebalance
          createTopicAsController
          onNoticesSent, retryFullSync
```

The cost is that a slow task delays everything behind it. A create waits up to 5 s for brokers to load the new topic, and broker changes and failovers queue behind it (README, Known limits).

Two other threads touch partition state. A request thread that receives a topic notice runs `loadTopic`, and the controller's own leader moves change the same `Partition` objects. Both hold the broker's monitor (`synchronized (this)`), so a notice cannot read a leader before a move and write the old value back after it.

### Rebalance and leader failover
When the broker list changes, or when a broker becomes controller, the controller rereads `/brokers`, loads every topic from ZooKeeper, and runs `moveLeadersOffLostBrokers`. For each partition whose leader is `-1` or no longer registered:

1. List the candidates: the old leader, if it is not `-1`, then the followers in their stored order.
2. The new leader is the first candidate that is registered. If none is, the leader is `-1`.
3. Every other candidate becomes a follower. A dead broker stays in the list, so it can lead again when it returns.
4. Write the partition's new data to ZooKeeper, and remember the topic so its brokers hear about it.

| Before | Event | After |
| :--- | :--- | :--- |
| `2;1,` | broker 2 leaves | `1;2,` |
| `1;2,` | broker 1 leaves too | `-1;1,2,` |
| `-1;1,2,` | broker 2 returns | `2;1,` |

The controller picks the new leader by registration alone. It does not check that the new leader holds every record the old one acknowledged (section 7).

### Topic creation
The controller handles `CREATE_TOPIC` on its event thread (`createTopicAsController` and `createTopic`). Any broker can receive the request. A broker that is not the controller forwards it, and a create that was queued on a broker that stopped being controller before it ran goes to the new controller.

1. Reread `/brokers`, so the checks and the assignment use the brokers registered now.
2. Refuse the request if the replication factor is larger than the number of registered brokers, if the topic's ZooKeeper request would be too large, or if any existing topic has the same name ignoring case. Names that differ only in case would share a directory on a case-insensitive filesystem.
3. Assign the replicas. With the registered brokers listed as $b_0, \dots, b_{n-1}$ in the order of the controller's broker map, partition $i$ of a topic with replication factor $R$ gets:

$$\text{leader}(i) = b_{\,i \bmod n}, \qquad \text{followers}(i) = \left[\, b_{\,(i+j) \bmod n} : j = 1, \dots, R-1 \,\right]$$

4. Write `/topics/<topic>`, `/topics/<topic>/partitions`, and one node per partition in one `multi`.
5. Open the partitions locally, unless a notice already loaded the topic on a request thread.
6. Send a topic notice to every other registered broker, and wait up to 5 s in total for them to confirm that they loaded the topic. A broker that misses the deadline does not hold up the reply. The topic is already in ZooKeeper, and the controller keeps sending that broker every topic until it has them all.
7. Reply with status 0.

The size check bounds the bytes of the one `multi` request, as ZooKeeper 3.8 encodes it, from the code's own constants. Each created node costs 48 bytes of headers, ACL, and flags, plus its path and data. Writing $w$ for the widest broker id in digits, $P$ for the partition count, and $|t|$ for the name's length:

$$
\begin{aligned}
\text{topic node} &= 48 + |\text{/topics/}| + |t| \\
\text{partitions node} &= \text{topic node} + |\text{/partitions}| \\
\text{partition node} &= \text{partitions node} + 1 + \text{digits}(P - 1) + R\,(w + 1) \\
\text{request} &= 17 + \text{topic node} + \text{partitions node} + P \times \text{partition node} \;\le\; \text{0xfffff}
\end{aligned}
$$

For a four-letter name at replication factor 2 with one-digit broker ids, the limit comes to about 12,900 partitions. That figure is computed from this bound, not tested.

### Keeping every broker's view current
Each broker serves requests from its own copy of the topics: the `Partition` objects in its `topics` map, with each partition's leader and followers. The controller changes ZooKeeper and then tells brokers to reread it with a `TOPIC_NOTIFICATION`. A broker that receives one runs `loadTopic`, which reads the topic from ZooKeeper, updates the leader and followers of partitions it has, and opens partitions it lacks. A notice carries only the topic's name, so sending one twice does no harm. That is why every retry resends whole topics rather than working out which change a broker missed.

The controller tracks each other broker by its registration id, the `czxid` of its node:

- A broker is **synced** once one full sync, a notice for every topic, has reached its current registration and it loaded them all. A broker the controller has not synced since it took over, or since the broker registered again, gets a full sync at the next rebalance.
- A broker that is synced, or that has a full sync on its way, also gets a notice for each topic whose leaders moved, because the full sync may have sent that topic before the move.
- A full sync sends one broker its topics one at a time over one connection.
- Any failed notice marks the broker as not synced and schedules a full sync. Only one waits per broker. The wait after the $f$-th failure in a row is:

$$\text{delay}(f) = \min\left(30\,\text{s},\; 1\,\text{s} \times 2^{\min(f-1,\,5)}\right)$$

That gives waits of 1, 2, 4, 8, 16, and then 30 s for each later failure. A full sync that succeeds resets the count.

`TopicNoticeRetryTest` covers a dropped notice, a broker that never answers, the one-connection rule, and the single pending retry. The 30 s ceiling comes from the code. [WORKFLOW_AND_LIFECYCLE.md](WORKFLOW_AND_LIFECYCLE.md#3-controller-sync-state-for-each-broker) has the full table of these states.

---

## 7. Replication

### What NanoKafka does
NanoKafka uses leader-based replication. Each partition has one leader, and only the leader accepts produces and serves fetches. A broker that receives a produce for a partition it does not lead forwards it once to the leader it knows. A broker that receives a fetch for such a partition answers with an error, and the client rereads metadata and tries the new leader.

The leader pushes each record to its followers:

1. The leader appends the record to its own log, with both flushes (section 3).
2. For each follower it knows the address of, it queues a task that opens a connection and sends a `REPLICATE` frame.
3. It replies to the producer at once. It does not wait for any follower.
4. A follower appends the record at its own next offset and answers `REPLICATE_ACK`. The leader only logs the answer.

The reply does not wait for followers, so an acknowledgment means one copy on the leader's disk. That matches Kafka's `acks=1`.

### What can go wrong
Several things follow from that design, and the README lists each as a known limit:

- **Lost acknowledged records.** A record lives only on the leader until the follower writes it. If the leader dies in that window, a follower becomes leader without the record. The controller picks the new leader by registration alone, and nothing compares logs.
- **Reused offsets.** The new leader hands out offsets from its own log end, so an offset a producer saw acknowledged can later name a different record.
- **Diverging followers.** A follower ignores the offset in the `REPLICATE` frame and appends at its own next offset. A follower that was down, or that failed to store one record, never gets that record, and every later record sits at a different offset than on the leader. Under concurrent producers, the per-record tasks can also arrive out of order.
- **Unbounded connections.** Each record opens one new connection per follower.

### How Kafka avoids these
Kafka reverses the direction and adds bookkeeping:

| Concern | NanoKafka | Kafka |
| :--- | :--- | :--- |
| Who moves the data | The leader pushes each record to each follower | Followers send fetch requests to the leader, at the leader's offsets, as a consumer does |
| Which replicas count | Every registered replica | The in-sync replicas (ISR): those that have caught up with the leader recently enough (`replica.lag.time.max.ms`) |
| When a produce is acknowledged | After the leader's own flush | With `acks=all`, after every in-sync replica has the record. `min.insync.replicas` sets how many that must be |
| What consumers can read | Everything on the leader | Only up to the high watermark, the highest offset every in-sync replica has |
| Who can become leader | The first registered replica | A member of the ISR, unless unclean leader election is turned on |
| Repairing a follower after failover | Nothing repairs it | The leader epoch (KIP-101) tells a follower which of its records to truncate before it fetches again |

The README's Future work section describes this design as the change that would remove the first three limits above.

---

## 8. Clients and delivery semantics

### Metadata and routing
`SimpleKafkaClient` reads metadata only from its bootstrap broker, the host and port it was created with. A `METADATA_RESPONSE` lists the brokers that broker knows and, for each partition it has loaded, the leader and followers. The client keeps the response as one immutable snapshot and swaps in a whole new one on each refresh, so a thread that reads metadata during a refresh sees the old snapshot or the new one, never a mix (`ClientMetadataRefreshTest`).

To send or fetch, the client looks up the partition's leader in the snapshot and calls that broker. If the topic or the leader's address is missing, it refreshes once and looks again. A partition with no leader has leader `-1`, which names no broker, so requests for it fail.

### Retries
The client retries once at most, after a refresh, and the two request types retry on different failures:

| Request | Retried after | Why |
| :--- | :--- | :--- |
| `send` (produce) | `ConnectException` only | A refused connection means nothing reached the broker, so a retry cannot append the record twice. Any other failure, such as a reply lost after the append, goes to the caller. |
| `fetch` | Any `IOException`, including an error reply such as "Not the leader" | Reading twice changes nothing, so it is always safe to retry. |

A broker that does not lead a partition forwards a produce to the leader it knows with a `FORWARDED_PRODUCE`. The receiving broker never forwards that type again. If it does not lead the partition either, as when one of the two missed a leader change, it answers "Not the leader for partition N". Without that rule, two brokers that each name the other as leader would pass one produce back and forth forever (`ProduceForwardingTest`).

A create goes to one of the brokers in the client's snapshot, and a broker that is not the controller forwards it to the controller. After a success, the client rereads metadata every 50 ms until its bootstrap broker lists the topic, for up to 5 s, because the controller may reply before a slow broker has loaded the topic (`CreateTopicVisibilityTest`).

### Producer and consumer
`SimpleKafkaProducer.initialize()` creates the topic if it is missing, with 3 partitions and a replication factor of 2, or 1 when the metadata lists only one broker. The producer picks each message's partition at random. That comes from the code, and `ProducerTest` checks that the messages spread across partitions.

`SimpleKafkaConsumer` reads one partition on a background thread. It fetches up to 1 MiB from its current offset. It calls the handler for each message and advances the offset by one after each call returns. When a fetch returns nothing, it sleeps 100 ms. When a fetch fails, for example while a broker restarts, it logs the failure and tries again after 500 ms. If the handler throws, the consumer stops, and its offset still names the message the handler failed on (`ConsumerTest`). The offset lives only in memory, so a new consumer starts from the offset it is given, 0 by default. `poll()` is the one-shot form. It advances the offset as soon as it returns the messages.

### Delivery semantics
Messaging systems describe what they guarantee in three classes:

- **At most once:** a message is delivered once or not at all. Nothing is resent.
- **At least once:** a message is delivered one or more times. Senders retry until they see success, so duplicates are possible.
- **Exactly once:** each message takes effect once. Kafka offers this with its idempotent producer and transactions.

NanoKafka's pieces fall in these classes:

- **Producer.** If the leader appends a record and the reply is then lost, the client throws and the caller cannot tell whether the record was stored. A caller that does not resend gets at most once, and one that resends gets at least once with possible duplicates. NanoKafka has no producer id or sequence numbers with which a broker could drop the duplicate.
- **Failover.** A record the leader acknowledged can be lost when the leader fails, and its offset can later name a different record (section 7). So an acknowledgment does not promise that any consumer will read the record, whichever choice the caller makes.
- **Consumer.** Within one run, a consumer sees each record of its partition once, in offset order, as long as the leader does not change. Its offset is never saved, so what happens across restarts depends on the offset the application passes in.

---

## 9. What NanoKafka does not do

- **Survive a leader crash without loss.** Replication is asynchronous, with no in-sync replica set, high watermark, or leader epoch (section 7).
- **Fence an old controller.** The controller term is local, and a broker whose ZooKeeper session expired neither registers again nor sets its watches again (sections 5 and 6).
- **Keep records by key, or delete them.** Records have no key, so there is no keyed partitioning and no log compaction. Logs are never deleted, by time or by size.
- **Batch, compress, or check records.** Each produce carries one record. Records have no checksum, so recovery checks lengths only (section 3).
- **Share flushes.** Every append waits for two flushes of its own, which caps one partition near 190 messages per second on the benchmark machine (section 3).
- **Reuse connections.** The client and the brokers' forwarding and replication open a new TCP connection for each request (section 4).
- **Time out.** Client calls, forwarded requests, and replication have no timeout. Only the controller's topic notices do (section 4).
- **Coordinate consumers.** There are no consumer groups, no committed offsets, and no rebalancing of partitions among consumers.
- **Guard access.** There is no authentication, TLS, or authorization. Every ZooKeeper node has the open ACL, and any client that reaches a broker can create topics.
- **Read configuration.** There are no configuration files or environment variables. The ZooKeeper host is fixed to `localhost`, and the limits are constants in the code ([WORKFLOW_AND_LIFECYCLE.md](WORKFLOW_AND_LIFECYCLE.md#5-command-line-arguments-and-constants)).
- **Report metrics.** The brokers log with `java.util.logging` and export no metrics.

---

## 10. References

### Papers and essays
- [Jay Kreps, *The Log: What every software engineer should know about real-time data's unifying abstraction*](https://engineering.linkedin.com/distributed-systems/log-what-every-software-engineer-should-know-about-real-time-datas-unifying). The essay behind section 1's view of the log.
- [Jay Kreps, Neha Narkhede, and Jun Rao, *Kafka: a Distributed Messaging System for Log Processing* (NetDB 2011)](https://people.csail.mit.edu/matei/courses/2015/6.S897/readings/kafka.pdf). The first paper on Kafka's design. The link is a copy hosted for an MIT course.
- [Patrick Hunt, Mahadev Konar, Flavio Junqueira, and Benjamin Reed, *ZooKeeper: Wait-free coordination for Internet-scale systems* (USENIX ATC 2010)](https://www.usenix.org/conference/usenix-atc-10/zookeeper-wait-free-coordination-internet-scale-systems). The paper that describes ZooKeeper's model.

### Apache Kafka
- [Kafka documentation, Design](https://kafka.apache.org/documentation/#design). Persistence, the log, replication, the in-sync replicas, and delivery semantics.
- [Kafka protocol guide](https://kafka.apache.org/protocol). The request header, API keys and versions, and correlation ids.
- [KIP-101: Alter Replication Protocol to use Leader Epoch rather than High Watermark for Truncation](https://cwiki.apache.org/confluence/display/KAFKA/KIP-101+-+Alter+Replication+Protocol+to+use+Leader+Epoch+rather+than+High+Watermark+for+Truncation). How Kafka repairs a follower's log after a failover.
- [KIP-500: Replace ZooKeeper with a Self-Managed Metadata Quorum](https://cwiki.apache.org/confluence/display/KAFKA/KIP-500%3A+Replace+ZooKeeper+with+a+Self-Managed+Metadata+Quorum). The move from ZooKeeper to KRaft.

### Apache ZooKeeper
- [ZooKeeper Programmer's Guide, release 3.8.4](https://zookeeper.apache.org/doc/r3.8.4/zookeeperProgrammers.html). NanoKafka uses ZooKeeper 3.8.1. Znodes, ephemeral nodes, sessions and their timeout bounds, watches, zxids, and `multi`.
- [ZooKeeper Recipes and Solutions, release 3.8.4](https://zookeeper.apache.org/doc/r3.8.4/recipes.html). The leader election recipe with sequential ephemeral nodes.

### Java
- [`FileChannel.force`](https://docs.oracle.com/en/java/javase/11/docs/api/java.base/java/nio/channels/FileChannel.html#force(boolean)). What a flush promises, with and without metadata.
- [`AsynchronousCloseException`](https://docs.oracle.com/en/java/javase/11/docs/api/java.base/java/nio/channels/AsynchronousCloseException.html). The exception a thread blocked on a channel gets when another thread closes it.

### This project's origin
- [Build Your Own Kafka](https://github.com/buildthingsuseful/build-your-own-kafka). The tutorial by Raghavendra Nandagopal that NanoKafka's code is adapted from.
