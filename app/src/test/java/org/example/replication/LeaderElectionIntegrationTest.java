package org.example.replication;

import org.example.broker.BrokerServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class LeaderElectionIntegrationTest {

    @TempDir
    Path tempDir;

    @Test
    void electsLeaderRoutesClientsAndFailsOverOnLeaderCrash() throws Exception {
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
            int firstLeaderId = findBrokerIdByPort(brokers, firstLeader.port());

            assertEquals("ACK: offset=0", ClusterClient.produce(bootstrap, "orders", 0, "m0"));
            ClusterClient.BatchAck batchAck = ClusterClient.produceBatch(
                bootstrap, "orders", 0, List.of("m1", "m2")
            );
            assertEquals(1L, batchAck.firstOffset());
            assertEquals(2, batchAck.count());
            assertEquals(
                List.of("m0", "m1", "m2"),
                ClusterClient.fetchBatch(bootstrap, "orders", 0, 0, 10)
            );

            // Crash the active leader.
            brokers.remove(firstLeaderId).close();

            ClusterClient.BrokerAddress newLeader = awaitNewLeader(
                bootstrap, firstLeader.port(), 5000
            );
            assertNotEquals(firstLeader.port(), newLeader.port());

            assertEquals("ACK: offset=3", ClusterClient.produce(bootstrap, "orders", 0, "m3"));
            assertEquals("m3", ClusterClient.fetch(bootstrap, "orders", 0, 3));
            assertEquals(
                List.of("m0", "m1", "m2", "m3"),
                ClusterClient.fetchBatch(bootstrap, "orders", 0, 0, 10)
            );
        } finally {
            for (RunningBroker broker : brokers.values()) {
                broker.close();
            }
        }
    }

    @Test
    void reconcilesOldLeaderDivergentTailAfterFailoverAndRestart() throws Exception {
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

            ClusterClient.BrokerAddress leaderAddr = ClusterClient.discoverLeader(bootstrap);
            int oldLeaderId = findBrokerIdByPort(brokers, leaderAddr.port());

            assertEquals("ACK: offset=0", ClusterClient.produce(bootstrap, "events", 0, "m0"));

            // Stop both followers so the old leader gets an uncommitted write at offset 1.
            List<Integer> followerIds = brokers.keySet().stream()
                .filter(id -> id != oldLeaderId)
                .toList();
            for (int fid : followerIds) {
                brokers.remove(fid).close();
            }

            String failed = sendRawProduce(leaderAddr.host(), leaderAddr.port(), "events", 0, "stale");
            assertTrue(failed.startsWith("ERROR: Replication failed"), "Got: " + failed);

            // Crash the old leader and bring the two clean followers back up.
            brokers.remove(oldLeaderId).close();
            for (ClusterPeer peer : peers) {
                if (peer.brokerId() != oldLeaderId) {
                    brokers.put(peer.brokerId(), startElectionBroker(peer, peers));
                }
            }

            awaitNewLeader(bootstrap, leaderAddr.port(), 5000);
            assertEquals(
                "ACK: offset=1",
                ClusterClient.produce(bootstrap, "events", 0, "committed-v2")
            );

            // Restart the old leader as a follower and produce offset 2 to trigger catch-up.
            ClusterPeer oldLeaderPeer = peers.stream()
                .filter(p -> p.brokerId() == oldLeaderId)
                .findFirst()
                .orElseThrow();
            RunningBroker restartedOldLeader = startElectionBroker(oldLeaderPeer, peers);
            brokers.put(oldLeaderId, restartedOldLeader);

            awaitRole(restartedOldLeader.server(), BrokerServer.Role.FOLLOWER, 3000);

            assertEquals(
                "ACK: offset=2",
                ClusterClient.produce(bootstrap, "events", 0, "committed-v3")
            );

            List<String> expected = List.of("m0", "committed-v2", "committed-v3");
            assertEquals(expected, ClusterClient.fetchBatch(bootstrap, "events", 0, 0, 10));
            assertEquals(
                expected,
                fetchDirectBatch(oldLeaderPeer.host(), oldLeaderPeer.port(), "events", 0, 0, 10)
            );
        } finally {
            for (RunningBroker broker : brokers.values()) {
                broker.close();
            }
        }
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
        BrokerServer server = new BrokerServer(config);
        Thread thread = new Thread(() -> {
            try {
                server.start();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }, "election-broker-" + self.brokerId());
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

    private static void awaitRole(
            BrokerServer server, BrokerServer.Role expected, long timeoutMs
    ) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (server.getRole() == expected && server.getLeaderId() > 0) {
                return;
            }
            Thread.sleep(50);
        }
        throw new AssertionError("Timed out waiting for role " + expected);
    }

    private static int findBrokerIdByPort(Map<Integer, RunningBroker> brokers, int port) {
        return brokers.entrySet().stream()
            .filter(e -> e.getValue().server().getPort() == port)
            .map(Map.Entry::getKey)
            .findFirst()
            .orElseThrow();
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

    private static String sendRawProduce(
            String host, int port, String topic, int partition, String message
    ) throws IOException {
        try (
            Socket socket = new Socket(host, port);
            DataOutputStream out = new DataOutputStream(socket.getOutputStream());
            DataInputStream in = new DataInputStream(socket.getInputStream())
        ) {
            out.writeUTF("PRODUCE");
            out.writeUTF(topic);
            out.writeInt(partition);
            out.writeUTF(message);
            out.flush();
            return in.readUTF();
        }
    }

    private static List<String> fetchDirectBatch(
            String host, int port, String topic, int partition, long startOffset, int max
    ) throws IOException {
        try (
            Socket socket = new Socket(host, port);
            DataOutputStream out = new DataOutputStream(socket.getOutputStream());
            DataInputStream in = new DataInputStream(socket.getInputStream())
        ) {
            out.writeUTF("FETCH_BATCH");
            out.writeUTF(topic);
            out.writeInt(partition);
            out.writeLong(startOffset);
            out.writeInt(max);
            out.flush();
            String status = in.readUTF();
            if (!"BATCH".equals(status)) {
                return List.of(status);
            }
            int count = in.readInt();
            List<String> results = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                results.add(in.readUTF());
            }
            return results;
        }
    }

    private record RunningBroker(BrokerServer server, Thread thread) implements AutoCloseable {
        @Override
        public void close() throws Exception {
            server.close();
            thread.join(2000);
        }
    }
}
