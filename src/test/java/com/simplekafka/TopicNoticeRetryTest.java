package com.simplekafka;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import org.apache.zookeeper.ZooKeeper;
import org.junit.jupiter.api.Test;

/**
 * The controller sends every topic to a broker that joins. Each test registers a stand-in broker after the topics
 * exist, so every connection the controller makes to it carries that sync.
 */
class TopicNoticeRetryTest {

    @Test
    void brokerThatDropsTheFirstNoticeStillGetsEveryTopic() throws Exception {
        try (TestCluster cluster = TestCluster.start(1);
                ZooKeeper zk = cluster.openZooKeeper()) {
            cluster.client(1).createTopic("first", 1, (short) 1);
            cluster.client(1).createTopic("second", 1, (short) 1);
            try (RecordingBroker joining = new RecordingBroker().dropFirstConnections(1).register(zk, 9)) {
                TestCluster.await("broker 9 to acknowledge both topics",
                        () -> joining.topicsAcknowledged().equals(Set.of("first", "second")));
            }
        }
    }

    // Takes about 11 s: the controller gives up on an unanswered notice after 10 s.
    @Test
    void brokerThatNeverAnswersIsAskedAgain() throws Exception {
        try (TestCluster cluster = TestCluster.start(1);
                ZooKeeper zk = cluster.openZooKeeper()) {
            cluster.client(1).createTopic("first", 1, (short) 1);
            try (RecordingBroker joining = new RecordingBroker().ignoreFirstConnections(1).register(zk, 9)) {
                TestCluster.await("broker 9 to acknowledge first",
                        () -> joining.topicsAcknowledged().equals(Set.of("first")));
            }
        }
    }

    @Test
    void controllerSendsOneBrokerItsTopicsOverOneConnectionAtATime() throws Exception {
        try (TestCluster cluster = TestCluster.start(1);
                ZooKeeper zk = cluster.openZooKeeper()) {
            Set<String> topics = new HashSet<>();
            for (int i = 0; i < 30; i++) {
                cluster.client(1).createTopic("t" + i, 1, (short) 1);
                topics.add("t" + i);
            }
            try (RecordingBroker joining = new RecordingBroker().answerAfter(20).register(zk, 9)) {
                TestCluster.await("broker 9 to acknowledge all 30 topics",
                        () -> joining.topicsAcknowledged().equals(topics));
                assertEquals(1, joining.mostConnectionsOpenAtOnce(), "most connections open to broker 9 at once");
            }
        }
    }

    // Hold a strong reference: java.util.logging keeps loggers only weakly.
    private static final Logger BROKER_LOGS = Logger.getLogger("com.simplekafka.broker");

    // Each create's notice to the failing broker fails too. However many notices it missed, the controller keeps
    // one full sync scheduled for it at a time, so in the 3 s after the creates it schedules at most the retries
    // 1 s and 2 s apart, not one per missed create.
    @Test
    void brokerThatKeepsFailingGetsOneRetryAtATime() throws Exception {
        AtomicInteger scheduled = new AtomicInteger();
        Handler retries = new Handler() {
            @Override
            public void publish(LogRecord record) {
                if (record.getMessage().startsWith("Broker 9 missed a topic notice")) {
                    scheduled.incrementAndGet();
                }
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        BROKER_LOGS.addHandler(retries);
        try (TestCluster cluster = TestCluster.start(1);
                ZooKeeper zk = cluster.openZooKeeper();
                RecordingBroker failing = new RecordingBroker().dropFirstConnections(Integer.MAX_VALUE).register(zk, 9)) {
            cluster.awaitBrokersListed(1, 2);
            for (int i = 0; i < 10; i++) {
                TestCluster.assertCreated(cluster.createAsync(1, "t" + i, 1, (short) 1));
            }
            Thread.sleep(3000);
            int count = scheduled.get();
            assertTrue(count >= 1 && count <= 4, count + " full syncs scheduled for broker 9");
        } finally {
            BROKER_LOGS.removeHandler(retries);
        }
    }
}
