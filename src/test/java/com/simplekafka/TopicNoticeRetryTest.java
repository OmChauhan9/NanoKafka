package com.simplekafka;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.HashSet;
import java.util.Set;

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
}
