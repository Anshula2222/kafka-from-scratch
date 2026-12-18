package org.example.consumer;

import org.example.replication.ClusterClient;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

public class GroupConsumer implements AutoCloseable {

    @FunctionalInterface
    public interface MessageHandler {
        void onMessage(int partition, long offset, String message);
    }

    private final List<String> bootstrapServers;
    private final String groupId;
    private final String topic;
    private final String memberId;
    private final Map<Integer, Long> partitionOffsets = new HashMap<>();

    private int generation = -1;
    private List<Integer> assignedPartitions = List.of();

    public GroupConsumer(
            List<String> bootstrapServers,
            String groupId,
            String topic,
            String memberId
    ) {
        this.bootstrapServers = List.copyOf(bootstrapServers);
        this.groupId = groupId;
        this.topic = topic;
        this.memberId = memberId;
    }

    public synchronized void joinAndLoadOffsets() throws IOException {
        ClusterClient.GroupAssignment assignment = ClusterClient.joinGroup(
            bootstrapServers, groupId, topic, memberId
        );
        this.generation = assignment.generation();
        this.assignedPartitions = assignment.partitions();

        partitionOffsets.clear();
        for (int partition : assignedPartitions) {
            long committed = ClusterClient.fetchOffset(
                bootstrapServers, groupId, topic, partition
            );
            partitionOffsets.put(partition, committed >= 0 ? committed : 0L);
        }
    }

    public synchronized int pollOnce(
            int maxMessagesPerPartition,
            MessageHandler handler
    ) throws IOException {
        if (generation < 0) {
            joinAndLoadOffsets();
        } else if (!ClusterClient.groupHeartbeat(
                bootstrapServers, groupId, topic, memberId, generation)) {
            joinAndLoadOffsets();
        }

        int totalDelivered = 0;

        for (int partition : assignedPartitions) {
            long nextOffset = partitionOffsets.getOrDefault(partition, 0L);
            List<String> messages = ClusterClient.fetchBatch(
                bootstrapServers, topic, partition, nextOffset, maxMessagesPerPartition
            );
            if (messages.isEmpty()) {
                continue;
            }

            for (int i = 0; i < messages.size(); i++) {
                handler.onMessage(partition, nextOffset + i, messages.get(i));
            }

            long updatedOffset = nextOffset + messages.size();
            ClusterClient.commitOffset(
                bootstrapServers, groupId, topic, partition, updatedOffset
            );
            partitionOffsets.put(partition, updatedOffset);
            totalDelivered += messages.size();
        }

        return totalDelivered;
    }

    public synchronized int getGeneration() {
        return generation;
    }

    public synchronized List<Integer> getAssignedPartitions() {
        return assignedPartitions;
    }

    public String getMemberId() {
        return memberId;
    }

    @Override
    public synchronized void close() {
        if (generation < 0) {
            return;
        }
        try {
            ClusterClient.leaveGroup(bootstrapServers, groupId, topic, memberId);
        } catch (IOException ignored) {
            // Best-effort leave on shutdown; session timeout will clean up otherwise.
        } finally {
            generation = -1;
            assignedPartitions = List.of();
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.out.println(
                "Usage: GroupConsumer <groupId> <topic> [memberId]"
            );
            return;
        }

        String groupId = args[0];
        String topic = args[1];
        String memberId = args.length >= 3
            ? args[2]
            : "consumer-" + UUID.randomUUID().toString().substring(0, 8);

        try (GroupConsumer consumer = new GroupConsumer(
                ClusterClient.defaultBootstrapServers(), groupId, topic, memberId)) {
            Runtime.getRuntime().addShutdownHook(new Thread(consumer::close));

            consumer.joinAndLoadOffsets();
            System.out.println(
                "[" + memberId + "] joined group=" + groupId +
                " topic=" + topic +
                " partitions=" + consumer.getAssignedPartitions()
            );

            while (!Thread.currentThread().isInterrupted()) {
                int count = consumer.pollOnce(100, (partition, offset, message) ->
                    System.out.println(
                        "[" + memberId + "] partition=" + partition +
                        " offset=" + offset + ": " + message
                    )
                );
                if (count == 0) {
                    Thread.sleep(250);
                }
            }
        }
    }
}
