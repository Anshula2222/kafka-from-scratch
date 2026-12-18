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
                    output.writeUTF(messages.get(0));
                } else {
                    output.writeUTF("REPLICATE_BATCH");
                    output.writeUTF(topic);
                    output.writeInt(partition);
                    output.writeLong(firstOffset);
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
}
