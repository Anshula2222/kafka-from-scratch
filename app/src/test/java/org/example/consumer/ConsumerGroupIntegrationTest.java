package org.example.consumer;

import org.example.broker.BrokerServer;
import org.example.replication.BrokerConfig;
import org.example.replication.ClusterClient;
import org.example.replication.ClusterPeer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ConsumerGroupIntegrationTest {

    @TempDir
    Path tempDir;

    @Test
    void commitsOffsetsAndResumesWithoutReplayingConsumedMessages() throws Exception {
        RunningBroker broker = startSingleBroker();
        List<String> bootstrap = List.of("localhost:" + broker.port());

        try {
            ClusterClient.produce(bootstrap, "orders", 0, "p0-0");
            ClusterClient.produce(bootstrap, "orders", 0, "p0-1");
            ClusterClient.produce(bootstrap, "orders", 1, "p1-0");

            List<String> firstRun = new ArrayList<>();
            try (GroupConsumer c1 = new GroupConsumer(bootstrap, "g1", "orders", "c1")) {
                int delivered = c1.pollOnce(10, (p, off, msg) -> firstRun.add(p + ":" + off + ":" + msg));
                assertEquals(3, delivered);
                assertEquals(List.of("0:0:p0-0", "0:1:p0-1", "1:0:p1-0"), firstRun);
            }

            // Produce one new message while no consumer is running.
            ClusterClient.produce(bootstrap, "orders", 0, "p0-2");

            List<String> secondRun = new ArrayList<>();
            try (GroupConsumer c2 = new GroupConsumer(bootstrap, "g1", "orders", "c1-new")) {
                int delivered = c2.pollOnce(10, (p, off, msg) -> secondRun.add(p + ":" + off + ":" + msg));
                assertEquals(1, delivered);
                assertEquals(List.of("0:2:p0-2"), secondRun);
            }
        } finally {
            broker.close();
        }
    }

    @Test
    void splitsPartitionsAcrossMembersAndRebalancesOnLeaveAndTimeout() throws Exception {
        RunningBroker broker = startSingleBroker(300L);
        List<String> bootstrap = List.of("localhost:" + broker.port());

        try {
            GroupConsumer c1 = new GroupConsumer(bootstrap, "g2", "orders", "alpha");
            c1.joinAndLoadOffsets();
            assertEquals(List.of(0, 1), c1.getAssignedPartitions());

            GroupConsumer c2 = new GroupConsumer(bootstrap, "g2", "orders", "beta");
            c2.joinAndLoadOffsets();
            assertEquals(List.of(1), c2.getAssignedPartitions());

            ClusterClient.produce(bootstrap, "orders", 0, "for-0");
            ClusterClient.produce(bootstrap, "orders", 1, "for-1");

            List<String> c1Msgs = new ArrayList<>();
            List<String> c2Msgs = new ArrayList<>();

            // c1 heartbeat sees REBALANCE_REQUIRED, re-joins and drops partition 1.
            c1.pollOnce(10, (p, off, msg) -> c1Msgs.add(p + ":" + msg));
            c2.pollOnce(10, (p, off, msg) -> c2Msgs.add(p + ":" + msg));

            assertEquals(List.of(0), c1.getAssignedPartitions());
            assertEquals(List.of("0:for-0"), c1Msgs);
            assertEquals(List.of("1:for-1"), c2Msgs);

            // Graceful leave by c2 immediately returns both partitions to c1.
            c2.close();
            ClusterClient.produce(bootstrap, "orders", 1, "after-leave");
            c1.pollOnce(10, (p, off, msg) -> c1Msgs.add(p + ":" + msg));
            assertEquals(List.of(0, 1), c1.getAssignedPartitions());
            assertEquals(List.of("0:for-0", "1:after-leave"), c1Msgs);

            // Now simulate c3 crashing without calling leaveGroup() -> session timeout.
            GroupConsumer c3 = new GroupConsumer(bootstrap, "g2", "orders", "zeta");
            c3.joinAndLoadOffsets();
            assertEquals(List.of(1), c3.getAssignedPartitions());

            c1.pollOnce(10, (p, off, msg) -> {});
            assertEquals(List.of(0), c1.getAssignedPartitions());

            Thread.sleep(450);

            ClusterClient.produce(bootstrap, "orders", 1, "after-timeout");
            c1.pollOnce(10, (p, off, msg) -> c1Msgs.add(p + ":" + msg));
            assertEquals(List.of(0, 1), c1.getAssignedPartitions());
            assertEquals(
                List.of("0:for-0", "1:after-leave", "1:after-timeout"),
                c1Msgs
            );
            c1.close();
        } finally {
            broker.close();
        }
    }

    @Test
    void preservesCommittedOffsetsAcrossLeaderFailover() throws Exception {
        int[] ports = allocatePorts(3);
        List<ClusterPeer> peers = List.of(
            new ClusterPeer(1, "localhost", ports[0]),
            new ClusterPeer(2, "localhost", ports[1]),
            new ClusterPeer(3, "localhost", ports[2])
        );
        List<String> bootstrap = peers.stream().map(ClusterPeer::address).toList();

        Map<Integer, RunningBroker> brokers = new HashMap<>();
        try {
            for (ClusterPeer peer : peers) {
                brokers.put(peer.brokerId(), startElectionBroker(peer, peers));
            }

            ClusterClient.BrokerAddress firstLeader = ClusterClient.discoverLeader(bootstrap);
            int firstLeaderId = brokers.entrySet().stream()
                .filter(e -> e.getValue().port() == firstLeader.port())
                .map(Map.Entry::getKey)
                .findFirst()
                .orElseThrow();

            ClusterClient.produce(bootstrap, "payments", 0, "pay-0");
            ClusterClient.produce(bootstrap, "payments", 0, "pay-1");

            List<String> consumed = new ArrayList<>();
            try (GroupConsumer consumer = new GroupConsumer(bootstrap, "billing", "payments", "worker-1")) {
                assertEquals(2, consumer.pollOnce(10, (p, off, msg) -> consumed.add(off + ":" + msg)));
                assertEquals(List.of("0:pay-0", "1:pay-1"), consumed);

                // Kill the active leader after offsets were committed.
                brokers.remove(firstLeaderId).close();
                awaitNewLeader(bootstrap, firstLeader.port(), 5000);

                ClusterClient.produce(bootstrap, "payments", 0, "pay-2");

                int more = consumer.pollOnce(10, (p, off, msg) -> consumed.add(off + ":" + msg));
                assertEquals(1, more);
                assertEquals(List.of("0:pay-0", "1:pay-1", "2:pay-2"), consumed);
                assertTrue(ClusterClient.fetchOffset(bootstrap, "billing", "payments", 0) == 3L);
            }
        } finally {
            for (RunningBroker broker : brokers.values()) {
                broker.close();
            }
        }
    }

    private RunningBroker startSingleBroker() throws Exception {
        return startSingleBroker(5000L);
    }

    private RunningBroker startSingleBroker(long sessionTimeoutMs) throws Exception {
        BrokerConfig config = BrokerConfig.singleBroker(
            0, tempDir.resolve("single-" + sessionTimeoutMs).toString()
        ).withGroupSessionTimeoutMs(sessionTimeoutMs);
        return startBroker(config, "single");
    }

    private RunningBroker startElectionBroker(
            ClusterPeer self, List<ClusterPeer> peers
    ) throws Exception {
        BrokerConfig config = BrokerConfig.withElection(
            self.brokerId(),
            self.host(),
            self.port(),
            peers,
            tempDir.resolve("broker-" + self.brokerId()).toString()
        );
        return startBroker(config, "broker-" + self.brokerId());
    }

    private static RunningBroker startBroker(BrokerConfig config, String name) throws Exception {
        BrokerServer server = new BrokerServer(config);
        Thread thread = new Thread(() -> {
            try {
                server.start();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }, name);
        thread.setDaemon(true);
        thread.start();
        server.awaitReady(5, TimeUnit.SECONDS);
        return new RunningBroker(server, thread);
    }

    private static ClusterClient.BrokerAddress awaitNewLeader(
            List<String> bootstrap, int oldPort, long timeoutMs
    ) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            try {
                ClusterClient.BrokerAddress candidate = ClusterClient.discoverLeader(bootstrap);
                if (candidate.port() != oldPort) {
                    return candidate;
                }
            } catch (IOException ignored) {
                // Keep polling during election transition.
            }
            Thread.sleep(50);
        }
        throw new AssertionError("Timed out waiting for new leader");
    }

    private static int[] allocatePorts(int count) throws IOException {
        int[] ports = new int[count];
        List<ServerSocket> sockets = new ArrayList<>();
        try {
            for (int i = 0; i < count; i++) {
                ServerSocket s = new ServerSocket(0);
                sockets.add(s);
                ports[i] = s.getLocalPort();
            }
        } finally {
            for (ServerSocket s : sockets) {
                s.close();
            }
        }
        return ports;
    }

    private record RunningBroker(BrokerServer server, Thread thread) implements AutoCloseable {
        int port() {
            return server.getPort();
        }

        @Override
        public void close() throws Exception {
            server.close();
            thread.join(2000);
        }
    }
}
