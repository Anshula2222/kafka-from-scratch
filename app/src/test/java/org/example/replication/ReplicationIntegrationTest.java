package org.example.replication;

import org.example.broker.BrokerServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ReplicationIntegrationTest {

    @TempDir
    Path tempDir;

    @Test
    void replicatesSingleAndBatchAndRejectsFollowerWrites() throws Exception {
        RunningBroker follower1 = startBroker(2, 0, List.of(), tempDir.resolve("b2"));
        RunningBroker follower2 = startBroker(3, 0, List.of(), tempDir.resolve("b3"));
        RunningBroker leader = startBroker(
            1, 0,
            List.of("localhost:" + follower1.port(), "localhost:" + follower2.port()),
            tempDir.resolve("b1")
        );

        try {
            assertEquals(
                "ACK: offset=0",
                produce(leader.port(), "orders", 0, "order-0")
            );
            assertEquals(
                List.of("ACK_BATCH", "1", "2"),
                produceBatch(leader.port(), "orders", 0, List.of("order-1", "order-2"))
            );

            assertEquals(
                "ERROR: Writes must go to the leader",
                produce(follower1.port(), "orders", 0, "bad-write")
            );

            List<String> expected = List.of("order-0", "order-1", "order-2");
            assertEquals(expected, fetchBatch(leader.port(), "orders", 0, 0, 10));
            assertEquals(expected, fetchBatch(follower1.port(), "orders", 0, 0, 10));
            assertEquals(expected, fetchBatch(follower2.port(), "orders", 0, 0, 10));
        } finally {
            leader.close();
            follower1.close();
            follower2.close();
        }
    }

    @Test
    void allowsQuorumWritesAndCatchesUpRestartedFollower() throws Exception {
        Path f2Dir = tempDir.resolve("b3");
        RunningBroker follower1 = startBroker(2, 0, List.of(), tempDir.resolve("b2"));
        RunningBroker follower2 = startBroker(3, 0, List.of(), f2Dir);
        int follower2Port = follower2.port();

        RunningBroker leader = startBroker(
            1, 0,
            List.of("localhost:" + follower1.port(), "localhost:" + follower2Port),
            tempDir.resolve("b1")
        );

        try {
            assertEquals("ACK: offset=0", produce(leader.port(), "payments", 0, "p0"));

            // Stop follower2; quorum (leader + follower1 = 2/3) still allows writes.
            follower2.close();

            assertEquals("ACK: offset=1", produce(leader.port(), "payments", 0, "p1"));
            assertEquals(
                List.of("ACK_BATCH", "2", "2"),
                produceBatch(leader.port(), "payments", 0, List.of("p2", "p3"))
            );

            // Restart follower2 on the same port and directory.
            follower2 = startBroker(3, follower2Port, List.of(), f2Dir);

            // Next produce triggers automatic catch-up on follower2.
            assertEquals("ACK: offset=4", produce(leader.port(), "payments", 0, "p4"));

            List<String> all = List.of("p0", "p1", "p2", "p3", "p4");
            assertEquals(all, fetchBatch(leader.port(), "payments", 0, 0, 10));
            assertEquals(all, fetchBatch(follower1.port(), "payments", 0, 0, 10));
            assertEquals(all, fetchBatch(follower2.port(), "payments", 0, 0, 10));
        } finally {
            leader.close();
            follower1.close();
            follower2.close();
        }
    }

    @Test
    void hidesUncommittedWritesWhenQuorumIsLost() throws Exception {
        Path f1Dir = tempDir.resolve("b2");
        RunningBroker follower1 = startBroker(2, 0, List.of(), f1Dir);
        RunningBroker follower2 = startBroker(3, 0, List.of(), tempDir.resolve("b3"));
        int follower1Port = follower1.port();

        RunningBroker leader = startBroker(
            1, 0,
            List.of("localhost:" + follower1Port, "localhost:" + follower2.port()),
            tempDir.resolve("b1")
        );

        try {
            assertEquals("ACK: offset=0", produce(leader.port(), "events", 1, "committed"));

            // Lose both followers -> quorum lost.
            follower1.close();
            follower2.close();

            String failed = produce(leader.port(), "events", 1, "uncommitted");
            assertTrue(failed.startsWith("ERROR: Replication failed"), "Got: " + failed);

            // Consumers must not observe the uncommitted offset 1.
            assertEquals("NOT_FOUND", fetch(leader.port(), "events", 1, 1));
            assertEquals(List.of("committed"), fetchBatch(leader.port(), "events", 1, 0, 10));

            // Bring follower1 back; next write catches up offset 1 and commits both.
            follower1 = startBroker(2, follower1Port, List.of(), f1Dir);
            assertEquals("ACK: offset=2", produce(leader.port(), "events", 1, "recovered"));

            assertEquals(
                List.of("committed", "uncommitted", "recovered"),
                fetchBatch(leader.port(), "events", 1, 0, 10)
            );
            assertEquals(
                List.of("committed", "uncommitted", "recovered"),
                fetchBatch(follower1.port(), "events", 1, 0, 10)
            );
        } finally {
            leader.close();
            follower1.close();
            follower2.close();
        }
    }

    private static RunningBroker startBroker(
            int id, int port, List<String> followers, Path dataDir
    ) throws Exception {
        BrokerConfig config = new BrokerConfig(
            id, port, 1, followers, dataDir.toString()
        );
        BrokerServer server = new BrokerServer(config);
        Thread thread = new Thread(() -> {
            try {
                server.start();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }, "broker-" + id);
        thread.setDaemon(true);
        thread.start();
        server.awaitReady(5, TimeUnit.SECONDS);
        return new RunningBroker(server, thread);
    }

    private static String produce(
            int port, String topic, int partition, String message
    ) throws IOException {
        try (
            Socket socket = new Socket("localhost", port);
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

    private static List<String> produceBatch(
            int port, String topic, int partition, List<String> messages
    ) throws IOException {
        try (
            Socket socket = new Socket("localhost", port);
            DataOutputStream out = new DataOutputStream(socket.getOutputStream());
            DataInputStream in = new DataInputStream(socket.getInputStream())
        ) {
            out.writeUTF("PRODUCE_BATCH");
            out.writeUTF(topic);
            out.writeInt(partition);
            out.writeInt(messages.size());
            for (String msg : messages) {
                out.writeUTF(msg);
            }
            out.flush();
            String status = in.readUTF();
            if (!"ACK_BATCH".equals(status)) {
                return List.of(status);
            }
            return List.of(
                status,
                Long.toString(in.readLong()),
                Integer.toString(in.readInt())
            );
        }
    }

    private static String fetch(
            int port, String topic, int partition, long offset
    ) throws IOException {
        try (
            Socket socket = new Socket("localhost", port);
            DataOutputStream out = new DataOutputStream(socket.getOutputStream());
            DataInputStream in = new DataInputStream(socket.getInputStream())
        ) {
            out.writeUTF("FETCH");
            out.writeUTF(topic);
            out.writeInt(partition);
            out.writeLong(offset);
            out.flush();
            String status = in.readUTF();
            if ("FOUND".equals(status)) {
                return in.readUTF();
            }
            return status;
        }
    }

    private static List<String> fetchBatch(
            int port, String topic, int partition, long startOffset, int maxMessages
    ) throws IOException {
        try (
            Socket socket = new Socket("localhost", port);
            DataOutputStream out = new DataOutputStream(socket.getOutputStream());
            DataInputStream in = new DataInputStream(socket.getInputStream())
        ) {
            out.writeUTF("FETCH_BATCH");
            out.writeUTF(topic);
            out.writeInt(partition);
            out.writeLong(startOffset);
            out.writeInt(maxMessages);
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
