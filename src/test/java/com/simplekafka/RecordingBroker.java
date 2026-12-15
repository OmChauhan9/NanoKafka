package com.simplekafka;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.ZooKeeper;

import com.simplekafka.broker.Protocol;

/**
 * A broker registered in ZooKeeper that answers each topic notice with success and records the topic. It can
 * close its first connections without answering, or read on them and never answer, to stand in for a broker
 * that fails or hangs. It also records the most connections the controller held open to it at once.
 */
final class RecordingBroker implements AutoCloseable {
    private final ServerSocketChannel server = ServerSocketChannel.open();
    private final Set<SocketChannel> channels = ConcurrentHashMap.newKeySet();
    private final Set<String> acknowledged = ConcurrentHashMap.newKeySet();
    private final AtomicInteger accepted = new AtomicInteger();
    private final AtomicInteger open = new AtomicInteger();
    private final AtomicInteger mostOpen = new AtomicInteger();
    private volatile int connectionsToDrop;
    private volatile int connectionsToIgnore;
    private volatile long answerDelayMillis;

    RecordingBroker() throws IOException {
        server.bind(new InetSocketAddress("localhost", 0), 1000);
        Thread acceptor = new Thread(() -> {
            while (server.isOpen()) {
                try {
                    SocketChannel channel = server.accept();
                    channels.add(channel);
                    int number = accepted.incrementAndGet();
                    Thread handler = new Thread(() -> serve(channel, number));
                    handler.setDaemon(true);
                    handler.start();
                } catch (IOException e) {
                    return;
                }
            }
        });
        acceptor.setDaemon(true);
        acceptor.start();
    }

    /** Close the first n connections after their first request, without answering it. */
    RecordingBroker dropFirstConnections(int n) {
        connectionsToDrop = n;
        return this;
    }

    /** Read the requests on the first n connections and never answer them. */
    RecordingBroker ignoreFirstConnections(int n) {
        connectionsToIgnore = n;
        return this;
    }

    /** Wait this long before each answer. */
    RecordingBroker answerAfter(long millis) {
        answerDelayMillis = millis;
        return this;
    }

    /** Registers this broker under the id, in the given session, the way a real broker does. */
    RecordingBroker register(ZooKeeper session, int brokerId) throws Exception {
        session.create("/brokers/" + brokerId, ("localhost:" + port()).getBytes(StandardCharsets.UTF_8),
                ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.EPHEMERAL);
        return this;
    }

    int port() throws IOException {
        return ((InetSocketAddress) server.getLocalAddress()).getPort();
    }

    Set<String> topicsAcknowledged() {
        return Set.copyOf(acknowledged);
    }

    int connectionsAccepted() {
        return accepted.get();
    }

    int mostConnectionsOpenAtOnce() {
        return mostOpen.get();
    }

    private void serve(SocketChannel channel, int number) {
        mostOpen.accumulateAndGet(open.incrementAndGet(), Math::max);
        try (channel) {
            while (true) {
                ByteBuffer request = Protocol.readFrame(channel);
                if (request == null || number <= connectionsToDrop) {
                    return;
                }
                if (number <= connectionsToDrop + connectionsToIgnore) {
                    continue;
                }
                Thread.sleep(answerDelayMillis);
                if (request.get() == Protocol.TOPIC_NOTIFICATION) {
                    acknowledged.add(Protocol.readString(request));
                    Protocol.writeFrame(channel, ByteBuffer.wrap(new byte[] {0}));
                } else {
                    Protocol.writeFrame(channel, Protocol.encodeErrorResponse("RecordingBroker answers only topic notices"));
                }
            }
        } catch (IOException | InterruptedException e) {
            // The controller or close() ended the connection.
        } finally {
            open.decrementAndGet();
            channels.remove(channel);
        }
    }

    @Override
    public void close() throws IOException {
        server.close();
        for (SocketChannel channel : channels) {
            channel.close();
        }
    }
}
