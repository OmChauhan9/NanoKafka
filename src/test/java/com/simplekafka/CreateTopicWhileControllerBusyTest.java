package com.simplekafka;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;

import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.ZooKeeper;
import org.apache.zookeeper.data.ACL;
import org.junit.jupiter.api.Test;

import com.simplekafka.broker.Protocol;

/**
 * Each test first starts a create that waits 5 s on a silent broker, so the controller is busy when the
 * broker list changes and the next create arrives. The next create must still be judged by the brokers that are
 * live when it runs.
 */
class CreateTopicWhileControllerBusyTest {

    @Test
    void replicationFactorAboveTheLiveBrokersIsRefusedAfterABrokerLeaves() throws Exception {
        try (TestCluster cluster = TestCluster.start(1);
                ZooKeeper zk = cluster.openZooKeeper();
                ZooKeeper leavingSession = cluster.openZooKeeper();
                SilentBroker silent = new SilentBroker().register(zk, 8);
                SilentBroker leaving = new SilentBroker().register(leavingSession, 9)) {
            cluster.awaitBrokersListed(1, 3);
            CompletableFuture<ByteBuffer> slow = cluster.createAsync(1, "slow", 1, (short) 1);
            TestCluster.awaitNode(zk, "/topics/slow");
            leavingSession.close();
            TestCluster.awaitNoNode(zk, "/brokers/9");

            ByteBuffer response = cluster.request(1, Protocol.encodeCreateTopicRequest("rf3", 3, (short) 3));
            assertEquals(Protocol.ERROR_RESPONSE, response.get(), "response type");
            assertEquals("Invalid topic configuration", Protocol.readString(response), "error message");
            assertNull(zk.exists("/topics/rf3", false), "/topics/rf3 in ZooKeeper");
            TestCluster.assertCreated(slow);
        }
    }

    @Test
    void sizeLimitHoldsForABrokerIdThatJoinedWhileTheCreateWaited() throws Exception {
        try (TestCluster cluster = TestCluster.start(1);
                ZooKeeper zk = cluster.openZooKeeper();
                SilentBroker silent = new SilentBroker().register(zk, 9)) {
            cluster.awaitBrokersListed(1, 2);
            CompletableFuture<ByteBuffer> slow = cluster.createAsync(1, "slow", 1, (short) 1);
            TestCluster.awaitNode(zk, "/topics/slow");
            try (SilentBroker wide = new SilentBroker().register(zk, 1_000_000_000L)) {
                // 13400 partitions fit in one ZooKeeper request when every broker id has one digit, and not when
                // a third of the leaders have ten.
                ByteBuffer response = cluster.request(1, Protocol.encodeCreateTopicRequest("big", 13400, (short) 1));
                assertEquals(Protocol.ERROR_RESPONSE, response.get(), "response type");
                assertTrue(Protocol.readString(response).startsWith("Too many partitions"), "error message");
                assertNull(zk.exists("/topics/big", false), "/topics/big in ZooKeeper");
            }
            TestCluster.assertCreated(slow);
        }
    }

    @Test
    void createRepliesAfterABrokerThatJoinedWhileItWaitedHasTheTopic() throws Exception {
        try (TestCluster cluster = TestCluster.start(2);
                ZooKeeper zk = cluster.openZooKeeper();
                SilentBroker silent = new SilentBroker().register(zk, 9)) {
            cluster.awaitBrokersListed(1, 3);
            CompletableFuture<ByteBuffer> slow = cluster.createAsync(1, "slow", 1, (short) 1);
            TestCluster.awaitNode(zk, "/topics/slow");
            CompletableFuture<ByteBuffer> queued = cluster.createAsync(1, "queued", 4, (short) 1);
            TestCluster.await("the queued create to wait on broker 1", () -> cluster.broker(1).createsWaiting() == 1);
            cluster.addBroker(3);
            assertFalse(slow.isDone(), "the slow create finished before broker 3 joined");

            TestCluster.assertCreated(queued);
            ByteBuffer produced = cluster.request(3, Protocol.encodeProduceRequest("queued", 0,
                    "m".getBytes(StandardCharsets.UTF_8)));
            assertNull(Protocol.decodeProduceResponse(produced).getError(), "produce to queued/0 through broker 3");
            TestCluster.assertCreated(slow);
        }
    }

    // While broker 1 waits on the slow create, it loses its broker node and cannot register again, and broker 2
    // becomes controller. The broker change that ends broker 1's controller role runs before the queued create,
    // so broker 1 must pass the create to broker 2 rather than fail it.
    @Test
    void createQueuedBehindLosingControlGoesToTheNewController() throws Exception {
        try (TestCluster cluster = TestCluster.start(2);
                ZooKeeper zk = cluster.openZooKeeper();
                SilentBroker silent = new SilentBroker().register(zk, 9)) {
            cluster.awaitBrokersListed(1, 3);
            assertEquals("1", new String(zk.getData("/controller", false, null), StandardCharsets.UTF_8), "controller");
            CompletableFuture<ByteBuffer> slow = cluster.createAsync(1, "slow", 1, (short) 1);
            TestCluster.awaitNode(zk, "/topics/slow");

            zk.setACL("/brokers", Collections.singletonList(new ACL(ZooDefs.Perms.ALL & ~ZooDefs.Perms.CREATE,
                    ZooDefs.Ids.ANYONE_ID_UNSAFE)), -1);
            zk.delete("/brokers/1", -1);
            zk.delete("/controller", -1);
            TestCluster.await("broker 2 to become controller", () -> {
                try {
                    return "2".equals(new String(zk.getData("/controller", false, null), StandardCharsets.UTF_8));
                } catch (Exception e) {
                    return false;
                }
            });
            CompletableFuture<ByteBuffer> queued = cluster.createAsync(1, "queued", 1, (short) 1);
            TestCluster.await("the queued create to wait on broker 1", () -> cluster.broker(1).createsWaiting() == 1);
            assertFalse(slow.isDone(), "the slow create finished before the queued create arrived");

            TestCluster.assertCreated(slow);
            TestCluster.assertCreated(queued);
            assertFalse(TestCluster.replicasIn(zk.getData("/topics/queued/partitions/0", false, null)).contains(1),
                    "broker 2, which no longer lists broker 1, placed queued/0");
        }
    }
}
