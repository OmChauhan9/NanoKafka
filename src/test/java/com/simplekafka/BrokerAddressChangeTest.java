package com.simplekafka;

import static org.junit.jupiter.api.Assertions.assertFalse;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.concurrent.CompletableFuture;

import org.apache.zookeeper.ZooKeeper;
import org.junit.jupiter.api.Test;

import com.simplekafka.broker.BrokerInfo;

class BrokerAddressChangeTest {

    // Broker 2 stops and starts again on another port while the controller waits 5 s on a silent broker, so by the
    // time the controller reads the broker list, broker 2 is registered again and never looked gone.
    @Test
    void controllerLearnsTheNewPortOfABrokerThatRestartedWhileItWasBusy() throws Exception {
        try (TestCluster cluster = TestCluster.start(2);
                ZooKeeper zk = cluster.openZooKeeper();
                SilentBroker silent = new SilentBroker().register(zk, 9)) {
            cluster.awaitBrokersListed(1, 3);
            CompletableFuture<ByteBuffer> slow = cluster.createAsync(1, "slow", 1, (short) 1);
            TestCluster.awaitNode(zk, "/topics/slow");
            cluster.stopBroker(2);
            cluster.restartBrokerOnNewPort(2);
            assertFalse(slow.isDone(), "the slow create finished before broker 2 restarted");
            TestCluster.assertCreated(slow);

            TestCluster.await("broker 1 to list broker 2 at port " + cluster.port(2), () -> {
                try {
                    BrokerInfo broker2 = cluster.client(1).getBrokers().get(2);
                    return broker2 != null && broker2.getPort() == cluster.port(2);
                } catch (IOException e) {
                    return false;
                }
            });
        }
    }
}
