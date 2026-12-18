package org.example.replication;

import org.example.storage.CrashSafeLog;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.List;

public class ReplicationClient {

    private static final int CONNECT_TIMEOUT_MS = 2000;
    private static final int READ_TIMEOUT_MS = 5000;
    private static final int CONTROL_CONNECT_TIMEOUT_MS = 400;
    private static final int CONTROL_READ_TIMEOUT_MS = 800;

    public record VoteResponse(boolean granted, long term) {}

    public record HeartbeatResponse(boolean accepted, long term) {}

    public record MetadataResponse(
            boolean hasLeader,
            int leaderId,
            String host,
            int port
    ) {}

    public static void replicate(
            String host,
            int port,
            String topic,
            int partition,
            long offset,
            String message
    ) throws IOException {
        replicateBatch(host, port, topic, partition, offset, List.of(message));
    }

    public static void replicateBatch(
            String host,
            int port,
            String topic,
            int partition,
            long firstOffset,
            List<String> messages
    ) throws IOException {
        replicateBatch(host, port, topic, partition, firstOffset, false, 0, messages);
    }

    public static void replicateBatch(
            String host,
            int port,
            String topic,
            int partition,
            long firstOffset,
            boolean hasPrevCrc,
            int prevCrc,
            List<String> messages
    ) throws IOException {

        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(host, port), CONNECT_TIMEOUT_MS);
            socket.setSoTimeout(READ_TIMEOUT_MS);

            try (
                DataOutputStream output =
                    new DataOutputStream(socket.getOutputStream());
                DataInputStream input =
                    new DataInputStream(socket.getInputStream())
            ) {
                if (messages.size() == 1) {
                    output.writeUTF("REPLICATE");
                    output.writeUTF(topic);
                    output.writeInt(partition);
                    output.writeLong(firstOffset);
                    output.writeBoolean(hasPrevCrc);
                    output.writeInt(prevCrc);
                    output.writeUTF(messages.get(0));
                } else {
                    output.writeUTF("REPLICATE_BATCH");
                    output.writeUTF(topic);
                    output.writeInt(partition);
                    output.writeLong(firstOffset);
                    output.writeBoolean(hasPrevCrc);
                    output.writeInt(prevCrc);
                    output.writeInt(messages.size());
                    for (String message : messages) {
                        output.writeUTF(message);
                    }
                }
                output.flush();

                String response = input.readUTF();

                if ("REPLICA_ACK".equals(response)) {
                    return;
                }

                if ("REPLICA_GAP".equals(response)) {
                    long expectedOffset = input.readLong();
                    throw new CrashSafeLog.ReplicaGapException(
                        expectedOffset, firstOffset
                    );
                }

                throw new IOException(
                    "Follower rejected replication: " + response
                );
            }
        }
    }

    public static VoteResponse requestVote(
            String host,
            int port,
            long term,
            int candidateId,
            long totalLogOffsets
    ) throws IOException {

        try (Socket socket = new Socket()) {
            socket.connect(
                new InetSocketAddress(host, port), CONTROL_CONNECT_TIMEOUT_MS
            );
            socket.setSoTimeout(CONTROL_READ_TIMEOUT_MS);

            try (
                DataOutputStream output =
                    new DataOutputStream(socket.getOutputStream());
                DataInputStream input =
                    new DataInputStream(socket.getInputStream())
            ) {
                output.writeUTF("VOTE_REQUEST");
                output.writeLong(term);
                output.writeInt(candidateId);
                output.writeLong(totalLogOffsets);
                output.flush();

                String status = input.readUTF();
                long peerTerm = input.readLong();
                return new VoteResponse("VOTE_GRANTED".equals(status), peerTerm);
            }
        }
    }

    public static HeartbeatResponse sendHeartbeat(
            String host,
            int port,
            long term,
            int leaderId,
            String leaderHost,
            int leaderPort
    ) throws IOException {

        try (Socket socket = new Socket()) {
            socket.connect(
                new InetSocketAddress(host, port), CONTROL_CONNECT_TIMEOUT_MS
            );
            socket.setSoTimeout(CONTROL_READ_TIMEOUT_MS);

            try (
                DataOutputStream output =
                    new DataOutputStream(socket.getOutputStream());
                DataInputStream input =
                    new DataInputStream(socket.getInputStream())
            ) {
                output.writeUTF("HEARTBEAT");
                output.writeLong(term);
                output.writeInt(leaderId);
                output.writeUTF(leaderHost);
                output.writeInt(leaderPort);
                output.flush();

                String status = input.readUTF();
                long peerTerm = input.readLong();
                return new HeartbeatResponse(
                    "HEARTBEAT_ACK".equals(status), peerTerm
                );
            }
        }
    }

    public static MetadataResponse fetchMetadata(
            String host,
            int port
    ) throws IOException {

        try (Socket socket = new Socket()) {
            socket.connect(
                new InetSocketAddress(host, port), CONTROL_CONNECT_TIMEOUT_MS
            );
            socket.setSoTimeout(CONTROL_READ_TIMEOUT_MS);

            try (
                DataOutputStream output =
                    new DataOutputStream(socket.getOutputStream());
                DataInputStream input =
                    new DataInputStream(socket.getInputStream())
            ) {
                output.writeUTF("METADATA");
                output.flush();

                String status = input.readUTF();
                if (!"LEADER".equals(status)) {
                    return new MetadataResponse(false, -1, "", -1);
                }

                int leaderId = input.readInt();
                String leaderHost = input.readUTF();
                int leaderPort = input.readInt();
                return new MetadataResponse(true, leaderId, leaderHost, leaderPort);
            }
        }
    }
}
