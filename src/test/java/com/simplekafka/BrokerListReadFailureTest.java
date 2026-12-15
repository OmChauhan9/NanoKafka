package com.simplekafka;

import java.io.IOException;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.ZooKeeper;
import org.apache.zookeeper.data.ACL;
import org.junit.jupiter.api.Test;

class BrokerListReadFailureTest {

    // Hold a strong reference: java.util.logging keeps loggers only weakly.
    private static final Logger BROKER_LOGS = Logger.getLogger("com.simplekafka.broker");

    // A broker joins while nobody may read /brokers, so the controller's read of the broker list fails. Once the
    // list is readable again, the controller must still learn of the broker.
    @Test
    void controllerSeesABrokerThatJoinedWhileTheBrokerListWasUnreadable() throws Exception {
        AtomicBoolean readFailed = new AtomicBoolean();
        Handler noAuth = new Handler() {
            @Override
            public void publish(LogRecord record) {
                if (record.getThrown() instanceof KeeperException.NoAuthException) {
                    readFailed.set(true);
                }
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        BROKER_LOGS.addHandler(noAuth);
        try (TestCluster cluster = TestCluster.start(1);
                ZooKeeper zk = cluster.openZooKeeper()) {
            zk.setACL("/brokers", Collections.singletonList(
                    new ACL(ZooDefs.Perms.ALL & ~ZooDefs.Perms.READ, ZooDefs.Ids.ANYONE_ID_UNSAFE)), -1);
            try (RecordingBroker joining = new RecordingBroker().register(zk, 2)) {
                TestCluster.await("the controller to fail to read /brokers", readFailed::get);
                zk.setACL("/brokers", ZooDefs.Ids.OPEN_ACL_UNSAFE, -1);

                TestCluster.await("broker 1 to list broker 2", () -> {
                    try {
                        return cluster.client(1).getBrokers().containsKey(2);
                    } catch (IOException e) {
                        return false;
                    }
                });
            }
        } finally {
            BROKER_LOGS.removeHandler(noAuth);
        }
    }
}
