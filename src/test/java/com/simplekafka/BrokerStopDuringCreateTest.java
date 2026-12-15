package com.simplekafka;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;

import org.apache.zookeeper.ZooKeeper;
import org.junit.jupiter.api.Test;

import com.simplekafka.client.SimpleKafkaClient;

class BrokerStopDuringCreateTest {

    // Broker 1 is the controller, so the create goes to it directly. It picks leaders from the brokers alive
    // when the create starts, so broker 3 leads about a third of the partitions written after it stopped.
    @Test
    void noPartitionIsLeftLedByABrokerThatStoppedDuringCreate() throws Exception {
        try (TestCluster cluster = TestCluster.start(3);
                ZooKeeper zk = cluster.openZooKeeper()) {
            CompletableFuture<ByteBuffer> created = cluster.createAsync(1, "wide", 400, (short) 2);
            TestCluster.awaitNode(zk, "/topics/wide/partitions/20");
            cluster.stopBroker(3);
            TestCluster.assertCreated(created);

            TestCluster.await("every partition of wide led by a live broker in the controller's metadata", () -> {
                try {
                    return cluster.client(1).getTopicMetadata("wide").getPartitions().stream()
                            .allMatch(p -> p.getLeader() == 1 || p.getLeader() == 2);
                } catch (IOException e) {
                    return false;
                }
            });
            TestCluster.await("a produce to every partition of wide to succeed", () -> {
                try {
                    SimpleKafkaClient client = cluster.client(1);
                    for (int partition = 0; partition < 400; partition++) {
                        client.send("wide", partition, "m".getBytes(StandardCharsets.UTF_8));
                    }
                    return true;
                } catch (IOException e) {
                    return false;
                }
            });
        }
    }
}
