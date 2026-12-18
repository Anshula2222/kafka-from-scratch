package org.example.broker;

import org.example.storage.CrashSafeLog;
import org.example.storage.LogManager;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class OffsetStore {

    public static final String OFFSETS_TOPIC = "__consumer_offsets";
    public static final int OFFSETS_PARTITION = 0;
    private static final int REPLAY_BATCH_SIZE = 500;

    private final Map<String, Long> cache = new ConcurrentHashMap<>();
    private long replayedUntilOffset = 0;

    public static String encodeRecord(
            String groupId, String topic, int partition, long offset
    ) {
        validateIdentifier(groupId, "groupId");
        validateIdentifier(topic, "topic");
        if (offset < 0) {
            throw new IllegalArgumentException("Offset must be >= 0");
        }
        return groupId + "|" + topic + "|" + partition + "|" + offset;
    }

    public synchronized void recordCommit(
            String groupId, String topic, int partition, long offset
    ) {
        cache.put(key(groupId, topic, partition), offset);
    }

    public synchronized long fetchOffset(
            String groupId,
            String topic,
            int partition,
            LogManager logManager,
            long readableLimit
    ) throws IOException {
        validateIdentifier(groupId, "groupId");
        validateIdentifier(topic, "topic");

        CrashSafeLog log = logManager.getLog(OFFSETS_TOPIC, OFFSETS_PARTITION);
        long limit = Math.min(readableLimit, log.getNextOffset());

        if (replayedUntilOffset > limit) {
            cache.clear();
            replayedUntilOffset = 0;
        }

        while (replayedUntilOffset < limit) {
            int batchSize = (int) Math.min(REPLAY_BATCH_SIZE, limit - replayedUntilOffset);
            List<String> records = log.readBatch(replayedUntilOffset, batchSize);
            if (records.isEmpty()) {
                break;
            }
            for (String record : records) {
                applyRecord(record);
            }
            replayedUntilOffset += records.size();
        }

        return cache.getOrDefault(key(groupId, topic, partition), -1L);
    }

    private void applyRecord(String record) {
        String[] parts = record.split("\\|", 4);
        if (parts.length != 4) {
            return;
        }
        String key = parts[0] + "|" + parts[1] + "|" + Integer.parseInt(parts[2]);
        long offset = Long.parseLong(parts[3]);
        cache.put(key, offset);
    }

    private static void validateIdentifier(String value, String field) {
        if (value == null || !value.matches("[a-zA-Z0-9_.-]+")) {
            throw new IllegalArgumentException("Invalid " + field);
        }
    }

    private static String key(String groupId, String topic, int partition) {
        return groupId + "|" + topic + "|" + partition;
    }
}
