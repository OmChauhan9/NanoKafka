package com.simplekafka;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.BindException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.ZooKeeper;
import org.apache.zookeeper.server.ServerCnxnFactory;
import org.apache.zookeeper.server.ZooKeeperServer;

import com.simplekafka.broker.Protocol;
import com.simplekafka.broker.SimpleKafkaBroker;
import com.simplekafka.client.SimpleKafkaClient;

/**
 * An embedded ZooKeeper plus N brokers on free localhost ports, for tests.
 * Brokers write to ./data, so tests run from target/test-cwd and this class
 * clears ./data on start.
 */
public final class TestCluster implements AutoCloseable {
    private final Path zkDir;
    private final ZooKeeperServer zkServer;
    private final ServerCnxnFactory zkFactory;
    private final List<SimpleKafkaBroker> brokers = new ArrayList<>();
    private final List<Integer> brokerPorts = new ArrayList<>();

    private TestCluster() throws IOException, InterruptedException {
        deleteRecursively(Path.of("data"));
        zkDir = Files.createTempDirectory("nanokafka-zk");
        zkServer = new ZooKeeperServer(zkDir.toFile(), zkDir.toFile(), 2000);
        zkFactory = ServerCnxnFactory.createFactory(new InetSocketAddress(0), 100);
        zkFactory.startup(zkServer);
    }

    public static TestCluster start(int brokerCount) throws Exception {
        TestCluster cluster = new TestCluster();
        try {
            for (int id = 1; id <= brokerCount; id++) {
                cluster.addBroker(id);
            }
            cluster.awaitAllBrokersSee(brokerCount);
            return cluster;
        } catch (Exception e) {
            cluster.close();
            throw e;
        }
    }

    public void addBroker(int id) throws IOException {
        int port = startOnFreePort(id);
        brokerPorts.add(port);
    }

    /** Starts the broker on a free port, adds it to brokers and returns the port. */
    private int startOnFreePort(int id) throws IOException {
        // freePort() closes its socket before the broker binds, so another process can take the port in between.
        for (int attempt = 1; ; attempt++) {
            int port = freePort();
            SimpleKafkaBroker broker = new SimpleKafkaBroker(id, "localhost", port, zkFactory.getLocalPort());
            try {
                broker.start();
            } catch (BindException e) {
                if (attempt == 5) {
                    throw e;
                }
                continue;
            }
            if (id <= brokers.size()) {
                brokers.set(id - 1, broker);
            } else {
                brokers.add(broker);
            }
            return port;
        }
    }

    public int zkPort() {
        return zkFactory.getLocalPort();
    }

    public void restartBroker(int brokerId) throws IOException {
        SimpleKafkaBroker broker = new SimpleKafkaBroker(brokerId, "localhost", port(brokerId), zkFactory.getLocalPort());
        broker.start();
        brokers.set(brokerId - 1, broker);
    }


    /** Starts a stopped broker again under the same id, on a port it has not used before. */
    public void restartBrokerOnNewPort(int brokerId) throws IOException {
        int oldPort = port(brokerId);
        int port = startOnFreePort(brokerId);
        if (port == oldPort) {
            throw new IllegalStateException("broker " + brokerId + " got its old port " + port + " back");
        }
        brokerPorts.set(brokerId - 1, port);
    }

    public SimpleKafkaBroker broker(int brokerId) {
        return brokers.get(brokerId - 1);
    }

    public int port(int brokerId) {
        return brokerPorts.get(brokerId - 1);
    }

    /** A raw ZooKeeper session, separate from every broker's, with the server's minimum session timeout. */
    public ZooKeeper openZooKeeper() throws IOException, InterruptedException {
        CountDownLatch connected = new CountDownLatch(1);
        ZooKeeper zk = new ZooKeeper("localhost:" + zkFactory.getLocalPort(), 4000, event -> {
            if (event.getState() == Watcher.Event.KeeperState.SyncConnected) {
                connected.countDown();
            }
        });
        if (!connected.await(10, TimeUnit.SECONDS)) {
            zk.close();
            throw new IOException("could not connect to the embedded ZooKeeper");
        }
        return zk;
    }

    public SimpleKafkaClient client(int brokerId) throws IOException {
        SimpleKafkaClient client = new SimpleKafkaClient("localhost", port(brokerId));
        client.initialize();
        return client;
    }

    /** Sends one raw request to one broker, bypassing the client's leader routing. */
    public ByteBuffer request(int brokerId, ByteBuffer request) throws IOException {
        return Protocol.call("localhost", port(brokerId), request);
    }

    /** Sends a create-topic request to one broker on another thread. */
    public CompletableFuture<ByteBuffer> createAsync(int brokerId, String topic, int partitions,
            short replicationFactor) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                return request(brokerId, Protocol.encodeCreateTopicRequest(topic, partitions, replicationFactor));
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });
    }

    /** Waits up to 30 s for a create's reply and checks that it reports success. */
    public static void assertCreated(CompletableFuture<ByteBuffer> created) throws Exception {
        ByteBuffer response = created.get(30, TimeUnit.SECONDS);
        assertEquals(Protocol.CREATE_TOPIC_RESPONSE, response.get(), "response type");
        assertEquals(0, response.get(), "create status");
    }

    /** Waits until the ZooKeeper node exists. */
    public static void awaitNode(ZooKeeper zk, String path) {
        await(path + " in ZooKeeper", () -> {
            try {
                return zk.exists(path, false) != null;
            } catch (Exception e) {
                return false;
            }
        });
    }

    /** Waits until the ZooKeeper node is gone. */
    public static void awaitNoNode(ZooKeeper zk, String path) {
        await(path + " gone from ZooKeeper", () -> {
            try {
                return zk.exists(path, false) == null;
            } catch (Exception e) {
                return false;
            }
        });
    }

    /** A partition node's data as the controller writes it: the leader, then each follower. */
    public static byte[] partitionData(int leader, int... followers) {
        StringBuilder data = new StringBuilder().append(leader).append(';');
        for (int follower : followers) {
            data.append(follower).append(',');
        }
        return data.toString().getBytes(StandardCharsets.UTF_8);
    }

    /** The leader named by a partition node's data. */
    public static int leaderIn(byte[] partitionData) {
        return Integer.parseInt(new String(partitionData, StandardCharsets.UTF_8).split(";")[0]);
    }

    /** The replicas named by a partition node's data, leader first. */
    public static List<Integer> replicasIn(byte[] partitionData) {
        String[] parts = new String(partitionData, StandardCharsets.UTF_8).split(";");
        List<Integer> replicas = new ArrayList<>();
        replicas.add(Integer.parseInt(parts[0]));
        if (parts.length > 1) {
            for (String follower : parts[1].split(",")) {
                if (!follower.isEmpty()) {
                    replicas.add(Integer.parseInt(follower));
                }
            }
        }
        return replicas;
    }

    /**
     * The messages in one broker's log for a partition, read from its segment files, since a broker answers a
     * fetch only for partitions it leads. Stops at a record the broker is still writing.
     */
    public static List<byte[]> messagesOnDisk(int brokerId, String topic, int partition) throws IOException {
        List<Path> segments;
        try (Stream<Path> files = Files.list(Path.of("data", String.valueOf(brokerId), topic, String.valueOf(partition)))) {
            segments = files.filter(p -> p.toString().endsWith(".log")).sorted().collect(Collectors.toList());
        }
        List<byte[]> messages = new ArrayList<>();
        for (Path segment : segments) {
            ByteBuffer log = ByteBuffer.wrap(Files.readAllBytes(segment));
            while (log.remaining() >= 4) {
                int size = log.getInt();
                if (size < 0 || size > log.remaining()) {
                    return messages;
                }
                byte[] message = new byte[size];
                log.get(message);
                messages.add(message);
            }
        }
        return messages;
    }

    /**
     * Each way the given brokers' metadata for a topic differs from ZooKeeper's partition nodes, plus the
     * partitions ZooKeeper gives to a broker with no node under /brokers. Empty when everything agrees.
     */
    public List<String> disagreementsWithZooKeeper(ZooKeeper zk, String topic, int... brokerIds) throws Exception {
        Map<Integer, Integer> zkLeaders = new HashMap<>();
        for (String id : zk.getChildren("/topics/" + topic + "/partitions", false)) {
            zkLeaders.put(Integer.parseInt(id), leaderIn(zk.getData("/topics/" + topic + "/partitions/" + id, false, null)));
        }
        List<String> registered = zk.getChildren("/brokers", false);
        List<String> found = new ArrayList<>();
        long orphaned = zkLeaders.values().stream().filter(leader -> !registered.contains(String.valueOf(leader))).count();
        if (orphaned > 0) {
            found.add("ZooKeeper: " + orphaned + " partitions led by an unregistered broker");
        }
        for (int brokerId : brokerIds) {
            SimpleKafkaClient.TopicMetadata metadata;
            try {
                metadata = client(brokerId).getTopicMetadata(topic);
            } catch (IOException e) {
                found.add("broker " + brokerId + ": unreachable");
                continue;
            }
            Map<Integer, Integer> leaders = new HashMap<>();
            if (metadata != null) {
                metadata.getPartitions().forEach(p -> leaders.put(p.getId(), p.getLeader()));
            }
            long missing = zkLeaders.keySet().stream().filter(id -> !leaders.containsKey(id)).count();
            long differ = zkLeaders.entrySet().stream()
                    .filter(e -> leaders.containsKey(e.getKey()) && !leaders.get(e.getKey()).equals(e.getValue()))
                    .count();
            if (missing > 0) {
                found.add("broker " + brokerId + ": " + missing + " of " + zkLeaders.size() + " partitions missing");
            }
            if (differ > 0) {
                found.add("broker " + brokerId + ": " + differ + " leaders differ from ZooKeeper");
            }
        }
        return found;
    }

    /** Polls disagreementsWithZooKeeper until it is empty or 20 s pass, and returns its last result. */
    public List<String> awaitAgreementWithZooKeeper(ZooKeeper zk, String topic, int... brokerIds) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        List<String> found = disagreementsWithZooKeeper(zk, topic, brokerIds);
        while (!found.isEmpty() && System.nanoTime() < deadline) {
            Thread.sleep(100);
            found = disagreementsWithZooKeeper(zk, topic, brokerIds);
        }
        return found;
    }

    /** Waits until the broker's metadata lists exactly count brokers. */
    public void awaitBrokersListed(int brokerId, int count) {
        await("broker " + brokerId + " to list " + count + " brokers", () -> {
            try {
                return client(brokerId).getBrokers().size() == count;
            } catch (IOException e) {
                return false;
            }
        });
    }

    public void awaitTopicEverywhere(String topic) {
        await("topic " + topic + " on every broker", () -> {
            for (int id = 1; id <= brokers.size(); id++) {
                try {
                    if (client(id).getTopicMetadata(topic) == null) {
                        return false;
                    }
                } catch (IOException e) {
                    return false;
                }
            }
            return true;
        });
    }

    private void awaitAllBrokersSee(int count) {
        await(count + " brokers in every broker's metadata", () -> {
            for (int id = 1; id <= brokers.size(); id++) {
                try {
                    if (client(id).getBrokers().size() != count) {
                        return false;
                    }
                } catch (IOException e) {
                    return false;
                }
            }
            return true;
        });
    }

    public static void await(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("interrupted waiting for " + what, e);
            }
        }
        throw new AssertionError("timed out waiting for " + what);
    }

    public void stopBroker(int brokerId) {
        brokers.get(brokerId - 1).stop();
    }

    @Override
    public void close() {
        for (SimpleKafkaBroker broker : brokers) {
            broker.stop();
        }
        zkFactory.shutdown();
        zkServer.shutdown();
        deleteRecursively(zkDir);
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    static void deleteRecursively(Path root) {
        if (!Files.exists(root)) {
            return;
        }
        try (Stream<Path> paths = Files.walk(root)) {
            paths.sorted(Comparator.reverseOrder()).map(Path::toFile).forEach(File::delete);
        } catch (IOException e) {
            throw new IllegalStateException("could not delete " + root, e);
        }
    }
}
