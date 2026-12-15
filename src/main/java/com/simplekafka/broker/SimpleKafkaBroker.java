package com.simplekafka.broker;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ProtocolException;
import java.nio.ByteBuffer;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;
import java.util.logging.Logger;

import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.data.Stat;

public class SimpleKafkaBroker {
    private static final Logger LOGGER = Logger.getLogger(SimpleKafkaBroker.class.getName());
    private static final String DATA_DIR = "data";
    /** How long a broker has to connect and to answer each topic notice before the controller gives up. */
    private static final long NOTICE_TIMEOUT_MILLIS = 10_000;
    /** How long to wait before reading the broker list again after ZooKeeper failed a read. */
    private static final long BROKER_LIST_RETRY_MILLIS = 1_000;
    /** The first and the longest wait before sending every topic again to a broker that missed a notice. */
    private static final long SYNC_RETRY_MIN_MILLIS = 1_000;
    private static final long SYNC_RETRY_MAX_MILLIS = 30_000;

    private final int brokerId;
    private final String brokerHost;
    private final int brokerPort;
    private final Map<String, List<Partition>> topics;
    private final ExecutorService executor;
    private final ServerSocketChannel serverChannel;
    private final AtomicBoolean isRunning;
    private final AtomicBoolean isController;
    private final Map<Integer, BrokerInfo> clusterMetadata;
    private final ZookeeperClient zkClient;
    private final Set<SocketChannel> clientChannels = ConcurrentHashMap.newKeySet();
    // Broker changes, elections, rebalances and topic creation run here one at a time, so each sees the effects
    // of the last, and none runs on ZooKeeper's event thread.
    private final ScheduledExecutorService clusterEvents = Executors.newSingleThreadScheduledExecutor();
    // The rest of this block is used only on clusterEvents.
    // The creation id (czxid) of each other broker's ZooKeeper node. It changes each time the broker registers
    // again, which tells a broker that restarted apart from one that stayed.
    private final Map<Integer, Long> brokerRegistrations = new HashMap<>();
    // For each broker this controller has sent every topic since it took over, the registration they went to.
    private final Map<Integer, Long> syncedBrokers = new HashMap<>();
    // For each broker with every topic on its way, the registration they go to.
    private final Map<Integer, Long> fullSyncsRunning = new HashMap<>();
    // Full syncs that failed in a row, per broker, which sets the wait before the next.
    private final Map<Integer, Integer> failedSyncs = new HashMap<>();
    // For each broker with a full sync scheduled after a failure, the registration it will go to. At most one
    // waits per broker, however many notices it missed.
    private final Map<Integer, Long> retriesPending = new HashMap<>();
    // Incremented each time this broker becomes controller, so a result from an earlier term is ignored.
    private long controllerTerm;

    private final AtomicInteger createsWaiting = new AtomicInteger();
    // Set again by every read of /brokers, so a read that fails and is retried also restores the watch.
    private final Watcher brokersWatcher = event -> {
        if (event.getType() == Watcher.Event.EventType.NodeChildrenChanged) {
            queueClusterEvent(this::onBrokersChanged, 0);
        }
    };

    public SimpleKafkaBroker(int brokerId, String host, int port, int zkPort) throws IOException {
        this.brokerId = brokerId;
        this.brokerHost = host;
        this.brokerPort = port;
        this.topics = new ConcurrentHashMap<>();
        this.executor = Executors.newCachedThreadPool();
        this.serverChannel = ServerSocketChannel.open();
        this.isRunning = new AtomicBoolean(false);
        this.isController = new AtomicBoolean(false);
        this.clusterMetadata = new ConcurrentHashMap<>();

        // Initialize data directory
        File dataDir = new File(DATA_DIR + File.separator + brokerId);
        if (!dataDir.exists()) {
            dataDir.mkdirs();
        }

        // Initialize ZooKeeper client
        this.zkClient = new ZookeeperClient("localhost", zkPort);
    }

    /**
     * Tell a broker to load each topic, or reload its partition assignments, from ZooKeeper. The notices go one
     * at a time over one connection, on an executor thread. Completes with true if the broker loaded every topic.
     */
    private Future<Boolean> notifyBroker(int brokerId, Collection<String> topicNames) {
        BrokerInfo broker = clusterMetadata.get(brokerId);
        if (broker == null) {
            return CompletableFuture.completedFuture(false);
        }
        List<String> toSend = new ArrayList<>(topicNames);
        try {
            return executor.submit(() -> sendTopicNotices(brokerId, broker, toSend));
        } catch (RejectedExecutionException e) {
            return CompletableFuture.completedFuture(false);
        }
    }

    private boolean sendTopicNotices(int brokerId, BrokerInfo broker, List<String> topicNames) {
        boolean loadedAll = true;
        try (SocketChannel channel = Protocol.connect(broker.getHost(), broker.getPort(), NOTICE_TIMEOUT_MILLIS)) {
            for (String topic : topicNames) {
                ByteBuffer ack = Protocol.exchange(channel, Protocol.encodeTopicNotification(topic), NOTICE_TIMEOUT_MILLIS);
                if (ack.get() != 0) {
                    LOGGER.warning("Broker " + brokerId + " failed to load topic " + topic);
                    loadedAll = false;
                }
            }
            return loadedAll;
        } catch (IOException e) {
            LOGGER.log(Level.WARNING, "Failed to notify broker " + brokerId + " about " + topicNames.size() + " topics", e);
            return false;
        }
    }

    /**
     * Handle topic notification from controller
     */
    private void handleTopicNotification(SocketChannel clientChannel, ByteBuffer buffer) throws IOException {
        String topic = Protocol.readString(buffer);

        LOGGER.info("Received topic notification for: " + topic);

        // Load topic metadata from ZooKeeper
        try {
            loadTopic(topic);

            // Send acknowledgment
            ByteBuffer response = ByteBuffer.allocate(1);
            response.put((byte) 0); // Acknowledgment
            response.flip();
            Protocol.writeFrame(clientChannel, response);
        } catch (Exception e) {
            LOGGER.log(Level.SEVERE, "Failed to load topic: " + topic, e);

            // Send error response
            ByteBuffer response = ByteBuffer.allocate(1);
            response.put((byte) 1); // Error
            response.flip();
            Protocol.writeFrame(clientChannel, response);
        }
    }

    /**
     * Load topic metadata from ZooKeeper, or refresh a loaded topic: update the leader and followers of its
     * partitions and add any partition ZooKeeper has that this broker does not.
     */
    private synchronized void loadTopic(String topic) throws Exception {
        String topicPath = "/topics/" + topic;
        if (!zkClient.exists(topicPath)) {
            throw new Exception("Topic does not exist in ZooKeeper: " + topic);
        }

        String topicDir = DATA_DIR + File.separator + brokerId + File.separator + topic;
        new File(topicDir).mkdirs();

        List<Partition> loaded = topics.get(topic);
        List<String> partitionIds = zkClient.getChildren(topicPath + "/partitions");
        List<Partition> partitions = new ArrayList<>();

        for (String partitionId : partitionIds) {
            int id = Integer.parseInt(partitionId);
            String partitionPath = topicPath + "/partitions/" + partitionId;
            String partitionData = zkClient.getData(partitionPath);

            String[] parts = partitionData.split(";");
            int leader = Integer.parseInt(parts[0]);

            List<Integer> followers = new ArrayList<>();
            if (parts.length > 1 && !parts[1].isEmpty()) {
                String[] followerIds = parts[1].split(",");
                for (String followerId : followerIds) {
                    if (!followerId.isEmpty()) {
                        followers.add(Integer.parseInt(followerId));
                    }
                }
            }

            Partition existing = loaded == null ? null
                    : loaded.stream().filter(p -> p.getId() == id).findFirst().orElse(null);
            if (existing != null) {
                existing.setLeader(leader);
                existing.setFollowers(followers);
                partitions.add(existing);
                continue;
            }

            String partitionDir = topicDir + File.separator + id;
            new File(partitionDir).mkdirs();

            Partition partition = new Partition(id, leader, followers, partitionDir);
            partitions.add(partition);

            LOGGER.info("Loaded partition " + id + " for topic " + topic +
                    ", leader: " + leader + ", followers: " + followers);
        }

        // A new list, not an in-place add, because request threads iterate the published one.
        topics.put(topic, partitions);
        LOGGER.info("Successfully loaded topic: " + topic + " with " + partitions.size() + " partitions");
    }

    /**
     * Load all topics from ZooKeeper
     */
    public void loadTopics() {
        try {
            List<String> topicNames = zkClient.getChildren("/topics");

            for (String topic : topicNames) {
                try {
                    loadTopic(topic);
                } catch (Exception e) {
                    LOGGER.log(Level.SEVERE, "Failed to load topic: " + topic, e);
                }
            }

            LOGGER.info("Loaded " + topics.size() + " topics");
        } catch (Exception e) {
            LOGGER.log(Level.SEVERE, "Failed to load topics", e);
        }
    }

    /**
     * Main entry point for running a broker
     */
    public static void main(String[] args) {
        if (args.length < 3) {
            System.out.println("Usage: SimpleKafkaBroker <brokerId> <host> <port> [zkPort]");
            System.exit(1);
        }

        try {
            int brokerId = Integer.parseInt(args[0]);
            String host = args[1];
            int port = Integer.parseInt(args[2]);
            int zkPort = args.length > 3 ? Integer.parseInt(args[3]) : 2181;

            SimpleKafkaBroker broker = new SimpleKafkaBroker(brokerId, host, port, zkPort);
            broker.start();

            // Add shutdown hook
            Runtime.getRuntime().addShutdownHook(new Thread(broker::stop));

            System.out.println("SimpleKafka broker started. Press Ctrl+C to stop.");
        } catch (Exception e) {
            LOGGER.log(Level.SEVERE, "Failed to start broker", e);
        }
    }

    /**
     * Start the broker server
     */
    public void start() throws IOException {
        if (isRunning.compareAndSet(false, true)) {
            // Bind to socket
            serverChannel.socket().bind(new InetSocketAddress(brokerHost, brokerPort));

            LOGGER.info("SimpleKafka broker started on " + brokerHost + ":" + brokerPort);

            // Register with ZooKeeper
            registerWithZookeeper();

            // A create sent as soon as start returns needs the election settled.
            try {
                clusterEvents.submit(this::electController).get();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (ExecutionException e) {
                LOGGER.log(Level.SEVERE, "Controller election failed", e);
            }

            // Accept client connections
            executor.submit(this::acceptConnections);
        }
    }

    /** Creates this broker has queued behind other cluster work and not yet started. Tests wait on it. */
    public int createsWaiting() {
        return createsWaiting.get();
    }

    /**
     * Stop the broker server
     */
    public void stop() {
        if (isRunning.compareAndSet(true, false)) {
            try {
                LOGGER.info("Stopping SimpleKafka broker...");

                // Close server socket
                serverChannel.close();
                for (SocketChannel clientChannel : clientChannels) {
                    closeClient(clientChannel);
                }

                // Before the partitions close, because a rebalance loads topics.
                clusterEvents.shutdownNow();
                clusterEvents.awaitTermination(5, TimeUnit.SECONDS);

                // Close all topic partitions
                for (List<Partition> partitions : topics.values()) {
                    for (Partition partition : partitions) {
                        partition.close();
                    }
                }

                // Shut down executor
                executor.shutdownNow();
                executor.awaitTermination(5, TimeUnit.SECONDS);

                // Close ZooKeeper connection
                zkClient.close();

                LOGGER.info("SimpleKafka broker stopped");
            } catch (Exception e) {
                LOGGER.log(Level.SEVERE, "Error stopping broker", e);
            }
        }
    }

    /**
     * Register this broker with ZooKeeper
     */
    private void registerWithZookeeper() {
        try {
            zkClient.connect();

            loadTopics();

            createBrokerNode();

            // Add broker info to local metadata
            BrokerInfo selfInfo = new BrokerInfo(brokerId, brokerHost, brokerPort);
            clusterMetadata.put(brokerId, selfInfo);

            // Read the other brokers, which also sets the watch on the list
            queueClusterEvent(this::onBrokersChanged, 0);

            LOGGER.info("Registered with ZooKeeper at " + zkClient.getConnectString());
        } catch (Exception e) {
            LOGGER.log(Level.SEVERE, "Failed to register with ZooKeeper", e);
        }
    }

    /**
     * Create this broker's ephemeral node. Returns false while another session still holds it.
     */
    private boolean createBrokerNode() {
        try {
            return zkClient.createEphemeralNode("/brokers/" + brokerId, brokerHost + ":" + brokerPort);
        } catch (Exception e) {
            LOGGER.log(Level.WARNING, "Failed to create broker node", e);
            return false;
        }
    }

    /**
     * Run an event on clusterEvents after the given delay. A stopped broker drops it.
     */
    private void queueClusterEvent(Runnable event, long delayMillis) {
        try {
            clusterEvents.schedule(() -> {
                try {
                    event.run();
                } catch (RuntimeException e) {
                    LOGGER.log(Level.SEVERE, "Cluster event failed", e);
                }
            }, delayMillis, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            LOGGER.log(Level.FINE, "Dropped a cluster event after stop", e);
        }
    }

    /**
     * Handle changes in the broker list from ZooKeeper
     */
    private void onBrokersChanged() {
        List<String> brokerIds = readBrokersOrRetry(this::onBrokersChanged);
        if (brokerIds == null) {
            return;
        }

        // A node left by this broker's previous, dead session blocks registration until it expires.
        boolean registered = brokerIds.contains(String.valueOf(brokerId)) || createBrokerNode();

        // Re-elect controller if needed
        if (!registered && isController.get()) {
            isController.set(false);
            LOGGER.info("This broker is no longer in the cluster, giving up controller status");
        } else if (isController.get()) {
            // As controller, rebalance partitions due to cluster changes
            rebalancePartitions();
        } else {
            // Re-attempt controller election
            electController();
        }
    }

    /**
     * Read the broker list, or, if ZooKeeper fails the read, queue retry to run shortly and return null. The
     * watch fired once for the change, so dropping the read would hide that change until the next one.
     */
    private List<String> readBrokersOrRetry(Runnable retry) {
        try {
            return refreshBrokers();
        } catch (KeeperException e) {
            LOGGER.log(Level.WARNING, "Failed to read the broker list, trying again in " + BROKER_LIST_RETRY_MILLIS
                    + " ms", e);
            queueClusterEvent(retry, BROKER_LIST_RETRY_MILLIS);
            return null;
        } catch (InterruptedException e) {
            // stop() interrupts clusterEvents.
            Thread.currentThread().interrupt();
            return null;
        }
    }

    /**
     * Read the registered brokers from ZooKeeper into clusterMetadata and brokerRegistrations, set the watch on
     * the list, and return their ids. A broker whose node is new since the last read is read again, because it
     * may have restarted on another address before this broker saw it leave.
     */
    private List<String> refreshBrokers() throws KeeperException, InterruptedException {
        List<String> brokerIds = zkClient.getChildren("/brokers", brokersWatcher);
        LOGGER.info("Current brokers: " + brokerIds);

        for (String id : brokerIds) {
            try {
                int otherId = Integer.parseInt(id);
                if (otherId == brokerId) {
                    continue;
                }
                Stat node = new Stat();
                String brokerData;
                try {
                    brokerData = zkClient.getData("/brokers/" + id, node);
                } catch (KeeperException.NoNodeException e) {
                    // It left after the list was read, which fires the watch again.
                    continue;
                }
                Long known = brokerRegistrations.get(otherId);
                if (known != null && known == node.getCzxid()) {
                    continue;
                }
                String[] hostPort = brokerData.split(":");
                BrokerInfo info = new BrokerInfo(otherId, hostPort[0], Integer.parseInt(hostPort[1]));
                clusterMetadata.put(otherId, info);
                brokerRegistrations.put(otherId, node.getCzxid());
                LOGGER.info((known == null ? "Added broker: " : "Broker registered again: ") + info);
            } catch (KeeperException | InterruptedException e) {
                throw e;
            } catch (RuntimeException e) {
                LOGGER.log(Level.WARNING, "Failed to process broker info", e);
            }
        }

        // Remove brokers that have disappeared
        List<Integer> toRemove = new ArrayList<>();
        for (Integer otherId : clusterMetadata.keySet()) {
            if (otherId != brokerId && !brokerIds.contains(String.valueOf(otherId))) {
                toRemove.add(otherId);
            }
        }

        for (Integer otherId : toRemove) {
            clusterMetadata.remove(otherId);
            brokerRegistrations.remove(otherId);
            LOGGER.info("Removed broker: " + otherId);
        }
        return brokerIds;
    }

    /**
     * Participate in controller election
     */
    private void electController() {
        if (!isRunning.get()) {
            return;
        }
        try {
            String controllerPath = "/controller";

            // First, make sure the node doesn't already exist (or is empty)
            boolean nodeExists = zkClient.exists(controllerPath);
            if (nodeExists) {
                String existingData = zkClient.getData(controllerPath);
                if (existingData == null || existingData.trim().isEmpty()) {
                    // Node exists but has empty data, try to delete it
                    zkClient.deleteNode(controllerPath);
                    nodeExists = false;
                    LOGGER.info("Deleted empty controller node");
                }
            }

            // Now try to create the node
            boolean becameController = false;
            if (!nodeExists) {
                becameController = zkClient.createEphemeralNode(controllerPath, String.valueOf(brokerId));
            }

            if (becameController) {
                isController.set(true);
                controllerTerm++;
                syncedBrokers.clear();
                fullSyncsRunning.clear();
                failedSyncs.clear();
                retriesPending.clear();
                LOGGER.info("This broker is now the active controller");

                // As controller, ensure all topics are properly replicated
                refreshAndRebalance();
            } else {
                // Double-check the data
                String controllerId = zkClient.getData(controllerPath);
                if (controllerId == null || controllerId.trim().isEmpty()) {
                    LOGGER.warning("Controller node exists but has no data. This is unexpected.");
                    queueClusterEvent(this::electController, 1000);
                    return;
                }

                LOGGER.info("Current controller is broker " + controllerId);

                // Watch controller node for changes
                zkClient.watchNode(controllerPath, this::onControllerChange);
            }
        } catch (Exception e) {
            LOGGER.log(Level.SEVERE, "Controller election failed", e);
            queueClusterEvent(this::electController, 2000);
        }
    }

    /**
     * Handle controller change notification
     */
    private void onControllerChange() {
        LOGGER.info("Controller changed, initiating new election");
        queueClusterEvent(this::electController, 0);
    }

    /**
     * Read the broker list, then rebalance. Runs again shortly if the read fails.
     */
    private void refreshAndRebalance() {
        if (isController.get() && readBrokersOrRetry(this::refreshAndRebalance) != null) {
            rebalancePartitions();
        }
    }

    /**
     * Load the topics in ZooKeeper, move partitions led by brokers that left, and tell the other brokers. Callers
     * read the broker list first.
     */
    private void rebalancePartitions() {
        if (!isController.get()) {
            return;
        }

        LOGGER.info("Rebalancing partitions across cluster");
        // The previous controller may have created topics this broker never loaded.
        loadTopics();
        syncBrokers(moveLeadersOffLostBrokers());
    }

    /**
     * Move each partition led by a broker that left to a live replica, and return the topics that had one moved.
     */
    private Set<String> moveLeadersOffLostBrokers() {
        Set<String> reassignedTopics = new HashSet<>();
        for (String topic : new ArrayList<>(topics.keySet())) {
            // A notice runs loadTopic on a request thread, which sets each leader from ZooKeeper under this lock.
            // Holding it here keeps loadTopic from reading a leader before this move and setting it back after.
            synchronized (this) {
                for (Partition partition : topics.get(topic)) {
                    int oldLeader = partition.getLeader();
                    if (oldLeader != -1 && clusterMetadata.containsKey(oldLeader)) {
                        continue;
                    }

                    // Only replicas hold the partition's log, so the leader moves within the replica set. A dead
                    // replica stays listed as a follower so it can lead again when it returns.
                    List<Integer> replicas = new ArrayList<>();
                    if (oldLeader != -1) {
                        replicas.add(oldLeader);
                    }
                    replicas.addAll(partition.getFollowers());
                    int newLeader = replicas.stream().filter(clusterMetadata::containsKey).findFirst().orElse(-1);
                    if (newLeader == oldLeader) {
                        continue;
                    }
                    replicas.remove(Integer.valueOf(newLeader));
                    partition.setLeader(newLeader);
                    partition.setFollowers(replicas);
                    updatePartitionMetadata(topic, partition);
                    reassignedTopics.add(topic);

                    LOGGER.info("Reassigned partition " + partition.getId() +
                            " of topic " + topic +
                            " to leader " + newLeader +
                            " with followers " + replicas);
                }
            }
        }
        return reassignedTopics;
    }

    /**
     * Tell each other broker about the reassigned topics. A broker this controller has not synced since it took
     * over, or since the broker registered again, gets every topic instead, because it may have read ZooKeeper
     * before the latest create or reassignment and no notice since then reached it.
     */
    private void syncBrokers(Set<String> reassignedTopics) {
        syncedBrokers.keySet().retainAll(brokerRegistrations.keySet());
        failedSyncs.keySet().retainAll(brokerRegistrations.keySet());
        for (Map.Entry<Integer, Long> broker : new ArrayList<>(brokerRegistrations.entrySet())) {
            int otherId = broker.getKey();
            long registration = broker.getValue();
            if (retryPending(otherId, registration)) {
                // The scheduled full sync sends every topic, these included, once its wait ends.
                continue;
            }
            if (!isSynced(otherId, registration) && !fullSyncRunning(otherId, registration)) {
                startFullSync(otherId, registration);
            } else if (!reassignedTopics.isEmpty()) {
                // A full sync on its way may have sent these topics before they moved.
                sendNotices(otherId, registration, reassignedTopics, false);
            }
        }
    }

    private boolean isSynced(int otherId, long registration) {
        Long synced = syncedBrokers.get(otherId);
        return synced != null && synced == registration;
    }

    private boolean fullSyncRunning(int otherId, long registration) {
        Long running = fullSyncsRunning.get(otherId);
        return running != null && running == registration;
    }

    private boolean retryPending(int otherId, long registration) {
        Long pending = retriesPending.get(otherId);
        return pending != null && pending == registration;
    }

    private void startFullSync(int otherId, long registration) {
        fullSyncsRunning.put(otherId, registration);
        sendNotices(otherId, registration, topics.keySet(), true);
    }

    /**
     * Send the notices on an executor thread, then handle the result on clusterEvents once the connection ends. A
     * full sync that reaches the broker's current registration marks the broker synced. Any failed notice
     * schedules another full sync. Returns whether the broker loaded every topic.
     */
    private Future<Boolean> sendNotices(int otherId, long registration, Collection<String> topicNames, boolean full) {
        long term = controllerTerm;
        Future<Boolean> sent = notifyBroker(otherId, topicNames);
        try {
            executor.submit(() -> {
                boolean loaded;
                try {
                    loaded = sent.get();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                } catch (ExecutionException e) {
                    loaded = false;
                }
                boolean loadedAll = loaded;
                queueClusterEvent(() -> onNoticesSent(otherId, registration, term, full, loadedAll), 0);
            });
        } catch (RejectedExecutionException e) {
            LOGGER.log(Level.FINE, "Dropped topic notices after stop", e);
        }
        return sent;
    }

    private void onNoticesSent(int otherId, long registration, long term, boolean full, boolean loaded) {
        if (term != controllerTerm || !isController.get()) {
            return;
        }
        boolean current = full && fullSyncsRunning.remove(otherId, registration);
        Long registered = brokerRegistrations.get(otherId);
        if (registered == null || registered != registration) {
            // The broker left, or registered again and gets its own full sync.
            return;
        }
        if (!loaded) {
            noticeMissed(otherId, registration);
        } else if (current) {
            syncedBrokers.put(otherId, registration);
            failedSyncs.remove(otherId);
        }
    }

    /**
     * The broker missed a notice, so it may hold a stale topic. Mark it not synced, and send it every topic again
     * after a wait that doubles with each failed wait in a row, up to SYNC_RETRY_MAX_MILLIS. Notices missed while
     * that wait runs are covered by it.
     */
    private void noticeMissed(int otherId, long registration) {
        syncedBrokers.remove(otherId);
        // A full sync on its way may have passed the missed topic already, so it no longer counts.
        fullSyncsRunning.remove(otherId);
        if (retryPending(otherId, registration)) {
            return;
        }
        retriesPending.put(otherId, registration);
        int failures = failedSyncs.merge(otherId, 1, Integer::sum);
        long delay = Math.min(SYNC_RETRY_MAX_MILLIS, SYNC_RETRY_MIN_MILLIS << Math.min(failures - 1, 5));
        long term = controllerTerm;
        LOGGER.warning("Broker " + otherId + " missed a topic notice; sending it every topic again in " + delay + " ms");
        queueClusterEvent(() -> retryFullSync(otherId, registration, term), delay);
    }

    private void retryFullSync(int otherId, long registration, long term) {
        if (term != controllerTerm) {
            return;
        }
        retriesPending.remove(otherId, registration);
        Long registered = brokerRegistrations.get(otherId);
        if (!isController.get() || registered == null || registered != registration
                || isSynced(otherId, registration) || fullSyncRunning(otherId, registration)) {
            return;
        }
        startFullSync(otherId, registration);
    }

    /**
     * Update partition metadata in ZooKeeper
     */
    private void updatePartitionMetadata(String topic, Partition partition) {
        try {
            String path = "/topics/" + topic + "/partitions/" + partition.getId();
            String data = partition.getLeader() + ";";
            for (int follower : partition.getFollowers()) {
                data += follower + ",";
            }

            if (zkClient.exists(path)) {
                zkClient.setData(path, data);
            } else {
                zkClient.createPersistentNode(path, data);
            }
        } catch (Exception e) {
            LOGGER.log(Level.SEVERE, "Failed to update partition metadata", e);
        }
    }

    /**
     * Accept client connections
     */
    private void acceptConnections() {
        while (isRunning.get()) {
            try {
                SocketChannel clientChannel = serverChannel.accept();
                if (clientChannel != null) {
                    LOGGER.info("Accepted connection from " + clientChannel.getRemoteAddress());
                    clientChannels.add(clientChannel);
                    // stop() clears isRunning before it closes clientChannels, so a channel accepted during
                    // shutdown is closed either here or by stop().
                    if (!isRunning.get()) {
                        closeClient(clientChannel);
                        continue;
                    }
                    try {
                        executor.submit(() -> handleClient(clientChannel));
                    } catch (RejectedExecutionException e) {
                        closeClient(clientChannel);
                    }
                }
            } catch (Exception e) {
                if (isRunning.get()) {
                    LOGGER.log(Level.SEVERE, "Error accepting connection", e);
                }
            }
        }
    }

    /**
     * Handle client connection
     */
    private void closeClient(SocketChannel clientChannel) {
        clientChannels.remove(clientChannel);
        try {
            clientChannel.close();
        } catch (IOException e) {
            LOGGER.log(Level.FINE, "Error closing client channel", e);
        }
    }

    private void handleClient(SocketChannel clientChannel) {
        try (clientChannel) {
            while (true) {
                ByteBuffer request;
                try {
                    request = Protocol.readFrame(clientChannel);
                } catch (ProtocolException e) {
                    Protocol.sendErrorResponse(clientChannel, e.getMessage());
                    return;
                }
                if (request == null) {
                    return;
                }
                processClientMessage(clientChannel, request);
            }
        } catch (Exception e) {
            if (isRunning.get()) {
                LOGGER.log(Level.SEVERE, "Error handling client", e);
            }
        } finally {
            clientChannels.remove(clientChannel);
        }
    }

    /**
     * Process client message based on SimpleKafka wire protocol
     */
    private void processClientMessage(SocketChannel clientChannel, ByteBuffer buffer) throws IOException {
        byte messageType = buffer.get();

        switch (messageType) {
            case Protocol.PRODUCE:
                handleProduceRequest(clientChannel, buffer, true);
                break;
            case Protocol.FORWARDED_PRODUCE:
                handleProduceRequest(clientChannel, buffer, false);
                break;
            case Protocol.FETCH:
                handleFetchRequest(clientChannel, buffer);
                break;
            case Protocol.METADATA:
                handleMetadataRequest(clientChannel, buffer);
                break;
            case Protocol.CREATE_TOPIC:
                handleCreateTopicRequest(clientChannel, buffer);
                break;
            case Protocol.REPLICATE:
                handleReplicateRequest(clientChannel, buffer);
                break;
            case Protocol.TOPIC_NOTIFICATION:
                handleTopicNotification(clientChannel, buffer);
                break;
            default:
                LOGGER.warning("Unknown message type: " + messageType);
                Protocol.sendErrorResponse(clientChannel, "Unknown message type");
        }
    }

    /**
     * Handle produce request from client
     */
    private void handleProduceRequest(SocketChannel clientChannel, ByteBuffer buffer, boolean mayForward)
            throws IOException {
        String topic = Protocol.readString(buffer);

        int partition = buffer.getInt();
        int messageSize = buffer.getInt();
        byte[] message = new byte[messageSize];
        buffer.get(message);

        LOGGER.info("Produce request for topic: " + topic + ", partition: " + partition);

        if (messageSize > Protocol.maxMessageBytes(topic)) {
            Protocol.sendErrorResponse(clientChannel, "Message of " + messageSize
                    + " bytes exceeds the largest of " + Protocol.maxMessageBytes(topic) + " bytes this topic accepts");
            return;
        }

        // Check if topic exists
        if (!topics.containsKey(topic)) {
            Protocol.sendErrorResponse(clientChannel, "Topic does not exist");
            return;
        }

        // Find the partition
        List<Partition> partitions = topics.get(topic);
        Partition targetPartition = null;

        for (Partition p : partitions) {
            if (p.getId() == partition) {
                targetPartition = p;
                break;
            }
        }

        if (targetPartition == null) {
            Protocol.sendErrorResponse(clientChannel, "Partition does not exist");
            return;
        }

        // Check if this broker is the leader for the partition
        if (targetPartition.getLeader() != brokerId) {
            // Two brokers that each name the other as leader would pass one produce back and forth forever.
            if (!mayForward) {
                Protocol.sendErrorResponse(clientChannel, "Not the leader for partition " + partition);
                return;
            }
            forwardProduceToLeader(clientChannel, topic, partition, message, targetPartition.getLeader());
            return;
        }

        // Append message to log
        long offset = targetPartition.append(message);

        if (offset >= 0) {
            replicateToFollowers(topic, targetPartition, message, offset);
        }

        // Send acknowledgment to client
        ByteBuffer response = ByteBuffer.allocate(10);
        response.put(Protocol.PRODUCE_RESPONSE);
        response.putLong(offset);
        response.put((byte) (offset > -1 ? 0 : 1)); // 0 = success, 1 = error
        response.flip();
        Protocol.writeFrame(clientChannel, response);
    }

    /**
     * Forward produce request to leader broker
     */
    private void forwardProduceToLeader(SocketChannel clientChannel, String topic, int partition,
            byte[] message, int leaderId) throws IOException {
        BrokerInfo leader = clusterMetadata.get(leaderId);
        if (leader == null) {
            Protocol.sendErrorResponse(clientChannel, "Leader broker not available");
            return;
        }

        ByteBuffer response;
        try {
            response = Protocol.call(leader.getHost(), leader.getPort(),
                    Protocol.encodeForwardedProduceRequest(topic, partition, message));
        } catch (IOException e) {
            LOGGER.log(Level.SEVERE, "Failed to forward produce request to leader", e);
            Protocol.sendErrorResponse(clientChannel, "Failed to forward to leader");
            return;
        }
        Protocol.writeFrame(clientChannel, response);
    }

    /**
     * Replicate message to follower brokers
     */
    private void replicateToFollowers(String topic, Partition partition, byte[] message, long offset) {
        for (int followerId : partition.getFollowers()) {
            if (followerId == brokerId)
                continue; // Skip self

            BrokerInfo follower = clusterMetadata.get(followerId);
            if (follower == null)
                continue;

            executor.submit(() -> {
                try {
                    byte ack = Protocol.call(follower.getHost(), follower.getPort(),
                            Protocol.encodeReplicateRequest(topic, partition.getId(), offset, message)).get();
                    LOGGER.info("Replication to follower " + followerId + " " +
                            (ack == Protocol.REPLICATE_ACK ? "succeeded" : "failed"));
                } catch (IOException e) {
                    LOGGER.log(Level.SEVERE, "Replication to follower " + followerId + " failed", e);
                }
            });
        }
    }

    /**
     * Handle replication request from leader
     */
    private void handleReplicateRequest(SocketChannel clientChannel, ByteBuffer buffer) throws IOException {
        String topic = Protocol.readString(buffer);

        int partitionId = buffer.getInt();
        long offset = buffer.getLong();
        int messageSize = buffer.getInt();
        byte[] message = new byte[messageSize];
        buffer.get(message);

        LOGGER.info("Replication request for topic: " + topic + ", partition: " + partitionId + ", offset: " + offset);

        // Check if topic exists
        if (!topics.containsKey(topic)) {
            ByteBuffer response = ByteBuffer.allocate(1);
            response.put((byte) 0); // Failed
            response.flip();
            Protocol.writeFrame(clientChannel, response);
            return;
        }

        // Find the partition
        List<Partition> partitions = topics.get(topic);
        Partition targetPartition = null;

        for (Partition p : partitions) {
            if (p.getId() == partitionId) {
                targetPartition = p;
                break;
            }
        }

        if (targetPartition == null) {
            ByteBuffer response = ByteBuffer.allocate(1);
            response.put((byte) 0); // Failed
            response.flip();
            Protocol.writeFrame(clientChannel, response);
            return;
        }

        // Append message to log (as follower)
        long appendedOffset = targetPartition.append(message);

        // Send acknowledgment
        ByteBuffer response = ByteBuffer.allocate(1);
        response.put(appendedOffset >= 0 ? Protocol.REPLICATE_ACK : (byte) 0);
        response.flip();
        Protocol.writeFrame(clientChannel, response);
    }

    /**
     * Handle fetch request from client
     */
    private void handleFetchRequest(SocketChannel clientChannel, ByteBuffer buffer) throws IOException {
        String topic = Protocol.readString(buffer);

        int partition = buffer.getInt();
        long offset = buffer.getLong();
        int maxBytes = buffer.getInt();

        LOGGER.info("Fetch request for topic: " + topic + ", partition: " + partition +
                ", offset: " + offset + ", maxBytes: " + maxBytes);

        // Check if topic exists
        if (!topics.containsKey(topic)) {
            Protocol.sendErrorResponse(clientChannel, "Topic does not exist");
            return;
        }

        // Find the partition
        List<Partition> partitions = topics.get(topic);
        Partition targetPartition = null;

        for (Partition p : partitions) {
            if (p.getId() == partition) {
                targetPartition = p;
                break;
            }
        }

        if (targetPartition == null) {
            Protocol.sendErrorResponse(clientChannel, "Partition does not exist");
            return;
        }

        // A follower can lag the leader, so a reader with stale metadata must refresh rather than read here.
        if (targetPartition.getLeader() != brokerId) {
            Protocol.sendErrorResponse(clientChannel, "Not the leader for partition " + partition);
            return;
        }

        List<byte[]> messages = offset >= targetPartition.getLogEndOffset()
                ? List.of()
                : targetPartition.readMessages(offset, Math.min(maxBytes, Protocol.MAX_FRAME_BYTES));
        Protocol.writeFrame(clientChannel, Protocol.encodeFetchResponse(offset, messages));
    }

    /**
     * Handle metadata request from client
     */
    private void handleMetadataRequest(SocketChannel clientChannel, ByteBuffer buffer) throws IOException {
        // Topics and brokers can be added while this runs, so write each count from the same copy as its entries.
        List<BrokerInfo> brokers = new ArrayList<>(clusterMetadata.values());
        List<Map.Entry<String, List<Partition>>> topicEntries = new ArrayList<>(topics.entrySet());

        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream response = new DataOutputStream(bytes);
        response.writeByte(Protocol.METADATA_RESPONSE);

        response.writeInt(brokers.size());
        for (BrokerInfo broker : brokers) {
            response.writeInt(broker.getId());
            byte[] host = broker.getHost().getBytes(StandardCharsets.UTF_8);
            response.writeShort(host.length);
            response.write(host);
            response.writeInt(broker.getPort());
        }

        response.writeInt(topicEntries.size());
        for (Map.Entry<String, List<Partition>> entry : topicEntries) {
            byte[] topicBytes = entry.getKey().getBytes(StandardCharsets.UTF_8);
            response.writeShort(topicBytes.length);
            response.write(topicBytes);
            response.writeInt(entry.getValue().size());

            for (Partition partition : entry.getValue()) {
                response.writeInt(partition.getId());
                response.writeInt(partition.getLeader());

                List<Integer> followers = partition.getFollowers();
                response.writeInt(followers.size());
                for (int follower : followers) {
                    response.writeInt(follower);
                }
            }
        }

        Protocol.writeFrame(clientChannel, ByteBuffer.wrap(bytes.toByteArray()));
    }

    /**
     * Handle create topic request from client
     */
    private void handleCreateTopicRequest(SocketChannel clientChannel, ByteBuffer buffer) throws IOException {
        String topic = Protocol.readString(buffer);

        if (!isValidTopicName(topic)) {
            Protocol.sendErrorResponse(clientChannel, "Invalid topic name");
            return;
        }

        int numPartitions = buffer.getInt();
        short replicationFactor = buffer.getShort();

        LOGGER.info("Create topic request: " + topic +
                ", partitions: " + numPartitions +
                ", replication: " + replicationFactor);

        // Check if topic already exists
        if (topics.containsKey(topic)) {
            Protocol.sendErrorResponse(clientChannel, "Topic already exists");
            return;
        }

        if (numPartitions <= 0 || replicationFactor <= 0) {
            Protocol.sendErrorResponse(clientChannel, "Invalid topic configuration");
            return;
        }

        if (!isController.get()) {
            forwardCreateTopicToController(clientChannel, topic, numPartitions, replicationFactor);
            return;
        }

        CreateOutcome outcome;
        try {
            Future<CreateOutcome> queued = clusterEvents.submit(() -> {
                createsWaiting.decrementAndGet();
                return createTopicAsController(topic, numPartitions, replicationFactor);
            });
            createsWaiting.incrementAndGet();
            outcome = queued.get();
        } catch (RejectedExecutionException | ExecutionException e) {
            LOGGER.log(Level.SEVERE, "Failed to create topic", e);
            outcome = CreateOutcome.refused("Failed to create topic");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        }

        if (outcome == CreateOutcome.NOT_CONTROLLER) {
            // A broker change queued ahead of the create took this broker's controller role.
            forwardCreateTopicToController(clientChannel, topic, numPartitions, replicationFactor);
        } else if (outcome.error != null) {
            Protocol.sendErrorResponse(clientChannel, outcome.error);
        } else {
            ByteBuffer status = ByteBuffer.allocate(2);
            status.put(Protocol.CREATE_TOPIC_RESPONSE);
            status.put((byte) (outcome == CreateOutcome.CREATED ? 0 : 1));
            status.flip();
            Protocol.writeFrame(clientChannel, status);
        }
    }

    /** What a create run on clusterEvents decided. */
    private static final class CreateOutcome {
        static final CreateOutcome CREATED = new CreateOutcome(null);
        /** The checks passed but writing the topic failed. The client gets status 1. */
        static final CreateOutcome FAILED = new CreateOutcome(null);
        /** This broker stopped being the controller after the request was queued. */
        static final CreateOutcome NOT_CONTROLLER = new CreateOutcome(null);

        /** Set when the request was refused, and sent to the client as an error response. */
        final String error;

        private CreateOutcome(String error) {
            this.error = error;
        }

        static CreateOutcome refused(String error) {
            return new CreateOutcome(error);
        }
    }

    /**
     * Check and create a topic on clusterEvents, and return the reply. The checks, the partition assignment and
     * the brokers told about the topic all use the brokers registered in ZooKeeper when this runs.
     */
    private CreateOutcome createTopicAsController(String topic, int numPartitions, short replicationFactor)
            throws IOException, KeeperException, InterruptedException {
        if (!isController.get()) {
            return CreateOutcome.NOT_CONTROLLER;
        }
        refreshBrokers();
        if (replicationFactor > clusterMetadata.size()) {
            return CreateOutcome.refused("Invalid topic configuration");
        }
        int brokerIdWidth = clusterMetadata.keySet().stream().mapToInt(id -> String.valueOf(id).length()).max().orElse(1);
        if (createTopicRequestBytes(topic, numPartitions, replicationFactor, brokerIdWidth) > ZOOKEEPER_MAX_REQUEST_BYTES) {
            return CreateOutcome.refused("Too many partitions: the topic's ZooKeeper nodes exceed the "
                    + ZOOKEEPER_MAX_REQUEST_BYTES + "-byte limit of one ZooKeeper request");
        }
        if (nameTakenIgnoringCase(topic)) {
            return CreateOutcome.refused("Topic already exists");
        }
        return createTopic(topic, numPartitions, replicationFactor) ? CreateOutcome.CREATED : CreateOutcome.FAILED;
    }

    /**
     * Names that differ only in case share a partition directory on a case-insensitive filesystem,
     * so a name is taken when it matches a known topic or a ZooKeeper topic ignoring case.
     */
    private boolean nameTakenIgnoringCase(String topic) throws IOException {
        List<String> names = new ArrayList<>(topics.keySet());
        try {
            names.addAll(zkClient.getChildren("/topics"));
        } catch (KeeperException | InterruptedException e) {
            throw new IOException("Failed to list topics in ZooKeeper", e);
        }
        return names.stream().anyMatch(topic::equalsIgnoreCase);
    }

    /**
     * Forward create topic request to controller
     */
    private void forwardCreateTopicToController(SocketChannel clientChannel, String topic,
            int numPartitions, short replicationFactor) throws IOException {
        // Find controller
        int controllerId = -1;
        try {
            String controllerData = zkClient.getData("/controller");
            controllerId = Integer.parseInt(controllerData);
        } catch (Exception e) {
            LOGGER.log(Level.SEVERE, "Failed to get controller info", e);
            Protocol.sendErrorResponse(clientChannel, "Controller not available");
            return;
        }

        // This broker is not the controller, so a /controller naming it is left by its own dead session.
        if (controllerId == brokerId) {
            Protocol.sendErrorResponse(clientChannel, "Controller not available");
            return;
        }

        BrokerInfo controller = clusterMetadata.get(controllerId);
        if (controller == null) {
            Protocol.sendErrorResponse(clientChannel, "Controller broker not available");
            return;
        }

        ByteBuffer response;
        try {
            response = Protocol.call(controller.getHost(), controller.getPort(),
                    Protocol.encodeCreateTopicRequest(topic, numPartitions, replicationFactor));
        } catch (IOException e) {
            LOGGER.log(Level.SEVERE, "Failed to forward create topic request to controller", e);
            Protocol.sendErrorResponse(clientChannel, "Failed to forward to controller");
            return;
        }
        Protocol.writeFrame(clientChannel, response);
    }

    /**
     * A topic name becomes a directory and a ZooKeeper path, so it may hold only ASCII letters, digits,
     * dots, underscores and hyphens, at most 249 characters, and may not be "." or "..". Non-ASCII is
     * out because filesystems that fold Unicode case or normalization map distinct names to one directory.
     */
    static boolean isValidTopicName(String topic) {
        if (topic.isEmpty() || topic.length() > 249 || topic.equals(".") || topic.equals("..")) {
            return false;
        }
        return topic.chars().allMatch(c -> (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
                || c == '.' || c == '_' || c == '-');
    }

    /** ZooKeeper's default jute.maxbuffer. The server closes the connection on a longer request. */
    static final int ZOOKEEPER_MAX_REQUEST_BYTES = 0xfffff;

    /**
     * An upper bound on the size of the one ZooKeeper multi request that creates a topic, as ZooKeeper 3.8 encodes
     * it after the length prefix: a request header (8 bytes) and a closing op header (9), plus per created node
     * an op header (9), the path and data each with a 4-byte length, the open ACL (27) and flags (4). The topic
     * and partitions nodes have no data. A partition node's data names each replica as its id and a separator.
     */
    static long createTopicRequestBytes(String topic, int numPartitions, short replicationFactor, int brokerIdWidth) {
        int perNode = 9 + 4 + 4 + 27 + 4;
        int topicNode = perNode + "/topics/".length() + topic.length();
        int partitionsNode = topicNode + "/partitions".length();
        int partitionNode = partitionsNode + "/".length() + String.valueOf(numPartitions - 1).length()
                + replicationFactor * (brokerIdWidth + 1);
        return 8 + 9 + topicNode + partitionsNode + (long) numPartitions * partitionNode;
    }

    /**
     * Create a new topic with the specified configuration. Runs on clusterEvents, as the controller.
     */
    private boolean createTopic(String topic, int numPartitions, short replicationFactor) {
        try {
            // Create topic directory
            String topicDir = DATA_DIR + File.separator + brokerId + File.separator + topic;
            new File(topicDir).mkdirs();

            // Create topic in ZooKeeper
            String topicPath = "/topics/" + topic;
            if (zkClient.exists(topicPath)) {
                LOGGER.warning("Topic already exists in ZooKeeper: " + topic);
                return false;
            }
            Map<String, String> nodes = new LinkedHashMap<>();
            nodes.put(topicPath, "");
            nodes.put(topicPath + "/partitions", "");

            // Pick each partition's leader and followers
            List<Integer> brokerIds = new ArrayList<>(clusterMetadata.keySet());
            List<Integer> leaders = new ArrayList<>();
            List<List<Integer>> followerLists = new ArrayList<>();

            for (int i = 0; i < numPartitions; i++) {
                int leaderIndex = i % brokerIds.size();
                int leaderId = brokerIds.get(leaderIndex);

                List<Integer> followers = new ArrayList<>();
                for (int j = 1; j < replicationFactor; j++) {
                    int followerIndex = (leaderIndex + j) % brokerIds.size();
                    followers.add(brokerIds.get(followerIndex));
                }
                leaders.add(leaderId);
                followerLists.add(followers);

                // Store partition metadata in ZooKeeper
                String partitionData = leaderId + ";";
                for (int follower : followers) {
                    partitionData += follower + ",";
                }
                nodes.put(topicPath + "/partitions/" + i, partitionData);
            }
            zkClient.createPersistentNodes(nodes);
            LOGGER.info("Created topic " + topic + " with " + numPartitions + " partitions");

            // Add topic to broker's metadata. A notice can load the topic on a request thread once it is in
            // ZooKeeper, and loadTopic holds this lock, so only the first of the two opens the partitions.
            synchronized (this) {
                if (!topics.containsKey(topic)) {
                    List<Partition> partitions = new ArrayList<>();
                    for (int i = 0; i < numPartitions; i++) {
                        String partitionDir = topicDir + File.separator + i;
                        new File(partitionDir).mkdirs();
                        partitions.add(new Partition(i, leaders.get(i), followerLists.get(i), partitionDir));
                    }
                    topics.put(topic, partitions);
                }
            }

            // Reply only after the other brokers load the topic, so a produce to any partition right after
            // success finds it. A broker that misses the deadline still gets success, because the topic is
            // already in ZooKeeper, and the controller sends that broker every topic again until it has them.
            // A notice that fails, here or after the deadline, schedules a full sync for its broker.
            Map<Integer, Future<Boolean>> acks = new HashMap<>();
            for (int otherId : brokerIds) {
                Long registration = brokerRegistrations.get(otherId);
                if (otherId != this.brokerId && registration != null) {
                    acks.put(otherId, sendNotices(otherId, registration, List.of(topic), false));
                }
            }
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            for (Map.Entry<Integer, Future<Boolean>> ack : acks.entrySet()) {
                boolean loaded;
                try {
                    loaded = ack.getValue().get(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
                } catch (ExecutionException | TimeoutException e) {
                    loaded = false;
                }
                if (!loaded) {
                    LOGGER.warning("Broker " + ack.getKey() + " did not confirm loading topic " + topic + " within 5 s");
                }
            }
            return true;
        } catch (Exception e) {
            LOGGER.log(Level.SEVERE, "Failed to create topic", e);
            return false;
        }
    }
}
