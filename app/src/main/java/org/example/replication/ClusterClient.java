package org.example.replication;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

public class ClusterClient {

    private static final int CONNECT_TIMEOUT_MS = 2000;
    private static final int READ_TIMEOUT_MS = 5000;
    private static final int MAX_DISCOVERY_ATTEMPTS = 15;
    private static final long DISCOVERY_BACKOFF_MS = 150;
    private static final int MAX_REQUEST_RETRIES = 3;

    public record BrokerAddress(String host, int port) {
        public static BrokerAddress parse(String raw) {
            String[] parts = raw.trim().split(":", 2);
            if (parts.length != 2) {
                throw new IllegalArgumentException("Expected <host>:<port>, got: " + raw);
            }
            return new BrokerAddress(parts[0].trim(), Integer.parseInt(parts[1].trim()));
        }
    }

    public record BatchAck(long firstOffset, int count) {}

    public static List<String> defaultBootstrapServers() {
        String raw = System.getProperty(
            "broker.bootstrap", "localhost:9092,localhost:9093,localhost:9094"
        );
        return Arrays.stream(raw.split(","))
            .map(String::trim)
            .filter(s -> !s.isEmpty())
            .toList();
    }

    public static BrokerAddress discoverLeader(List<String> bootstrapServers)
            throws IOException {

        IOException lastError = null;

        for (int attempt = 0; attempt < MAX_DISCOVERY_ATTEMPTS; attempt++) {
            for (String server : bootstrapServers) {
                BrokerAddress addr = BrokerAddress.parse(server);
                try {
                    ReplicationClient.MetadataResponse meta =
                        ReplicationClient.fetchMetadata(addr.host(), addr.port());
                    if (meta.hasLeader()) {
                        return new BrokerAddress(meta.host(), meta.port());
                    }
                } catch (IOException e) {
                    lastError = e;
                }
            }

            if (attempt + 1 < MAX_DISCOVERY_ATTEMPTS) {
                try {
                    Thread.sleep(DISCOVERY_BACKOFF_MS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted during leader discovery", e);
                }
            }
        }

        throw new IOException(
            "No active leader found across " + bootstrapServers, lastError
        );
    }

    public static String produce(
            List<String> bootstrapServers,
            String topic,
            int partition,
            String message
    ) throws IOException {
        return withLeaderRetry(bootstrapServers, leader -> {
            try (
                Socket socket = openSocket(leader);
                DataOutputStream output = new DataOutputStream(socket.getOutputStream());
                DataInputStream input = new DataInputStream(socket.getInputStream())
            ) {
                output.writeUTF("PRODUCE");
                output.writeUTF(topic);
                output.writeInt(partition);
                output.writeUTF(message);
                output.flush();

                String response = input.readUTF();
                if (isNotLeaderError(response)) {
                    throw new NotLeaderException(response);
                }
                return response;
            }
        });
    }

    public static BatchAck produceBatch(
            List<String> bootstrapServers,
            String topic,
            int partition,
            List<String> messages
    ) throws IOException {
        return withLeaderRetry(bootstrapServers, leader -> {
            try (
                Socket socket = openSocket(leader);
                DataOutputStream output = new DataOutputStream(socket.getOutputStream());
                DataInputStream input = new DataInputStream(socket.getInputStream())
            ) {
                output.writeUTF("PRODUCE_BATCH");
                output.writeUTF(topic);
                output.writeInt(partition);
                output.writeInt(messages.size());
                for (String message : messages) {
                    output.writeUTF(message);
                }
                output.flush();

                String response = input.readUTF();
                if (isNotLeaderError(response)) {
                    throw new NotLeaderException(response);
                }
                if (!"ACK_BATCH".equals(response)) {
                    throw new IOException(response);
                }
                long firstOffset = input.readLong();
                int written = input.readInt();
                return new BatchAck(firstOffset, written);
            }
        });
    }

    public static String fetch(
            List<String> bootstrapServers,
            String topic,
            int partition,
            long offset
    ) throws IOException {
        return withLeaderRetry(bootstrapServers, leader -> {
            try (
                Socket socket = openSocket(leader);
                DataOutputStream output = new DataOutputStream(socket.getOutputStream());
                DataInputStream input = new DataInputStream(socket.getInputStream())
            ) {
                output.writeUTF("FETCH");
                output.writeUTF(topic);
                output.writeInt(partition);
                output.writeLong(offset);
                output.flush();

                String status = input.readUTF();
                if ("FOUND".equals(status)) {
                    return input.readUTF();
                }
                return null;
            }
        });
    }

    public static List<String> fetchBatch(
            List<String> bootstrapServers,
            String topic,
            int partition,
            long startOffset,
            int maxMessages
    ) throws IOException {
        return withLeaderRetry(bootstrapServers, leader -> {
            try (
                Socket socket = openSocket(leader);
                DataOutputStream output = new DataOutputStream(socket.getOutputStream());
                DataInputStream input = new DataInputStream(socket.getInputStream())
            ) {
                output.writeUTF("FETCH_BATCH");
                output.writeUTF(topic);
                output.writeInt(partition);
                output.writeLong(startOffset);
                output.writeInt(maxMessages);
                output.flush();

                String status = input.readUTF();
                if (!"BATCH".equals(status)) {
                    throw new IOException(status);
                }
                int count = input.readInt();
                List<String> results = new ArrayList<>(count);
                for (int i = 0; i < count; i++) {
                    results.add(input.readUTF());
                }
                return results;
            }
        });
    }

    @FunctionalInterface
    private interface LeaderAction<T> {
        T execute(BrokerAddress leader) throws IOException;
    }

    private static <T> T withLeaderRetry(
            List<String> bootstrapServers,
            LeaderAction<T> action
    ) throws IOException {

        IOException lastFailure = null;
        for (int attempt = 0; attempt < MAX_REQUEST_RETRIES; attempt++) {
            BrokerAddress leader = discoverLeader(bootstrapServers);
            try {
                return action.execute(leader);
            } catch (NotLeaderException e) {
                lastFailure = e;
            } catch (IOException e) {
                lastFailure = e;
                // Only retry if connection/transport failed, not application ERRORs.
                if (e.getMessage() != null && e.getMessage().startsWith("ERROR:")) {
                    throw e;
                }
            }
        }
        throw lastFailure != null ? lastFailure : new IOException("Request failed");
    }

    private static Socket openSocket(BrokerAddress address) throws IOException {
        Socket socket = new Socket();
        socket.connect(new InetSocketAddress(address.host(), address.port()), CONNECT_TIMEOUT_MS);
        socket.setSoTimeout(READ_TIMEOUT_MS);
        return socket;
    }

    private static boolean isNotLeaderError(String response) {
        return "ERROR: Writes must go to the leader".equals(response);
    }

    private static class NotLeaderException extends IOException {
        NotLeaderException(String message) {
            super(message);
        }
    }
}
