package org.example.broker;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

public class ConsumerGroupCoordinator {

    private static final int NUM_PARTITIONS = 2;

    public record JoinResult(int generation, List<Integer> partitions) {}

    private static final class MemberState {
        long lastHeartbeatMs;
        List<Integer> assignedPartitions = List.of();

        MemberState(long now) {
            this.lastHeartbeatMs = now;
        }
    }

    private static final class GroupState {
        int generation = 0;
        final Map<String, MemberState> members = new HashMap<>();
    }

    private final long sessionTimeoutMs;
    private final Map<String, GroupState> groups = new HashMap<>();

    public ConsumerGroupCoordinator(long sessionTimeoutMs) {
        this.sessionTimeoutMs = sessionTimeoutMs;
    }

    public synchronized JoinResult join(
            String groupId, String topic, String memberId
    ) {
        validateInputs(groupId, topic, memberId);
        long now = System.currentTimeMillis();

        GroupState group = groups.computeIfAbsent(
            groupKey(groupId, topic), k -> new GroupState()
        );
        boolean expired = evictExpired(group, now);
        boolean isNew = !group.members.containsKey(memberId);

        MemberState member = group.members.computeIfAbsent(
            memberId, k -> new MemberState(now)
        );
        member.lastHeartbeatMs = now;

        if (isNew || expired) {
            rebalance(group);
        }

        return new JoinResult(group.generation, member.assignedPartitions);
    }

    public synchronized boolean heartbeat(
            String groupId, String topic, String memberId, int generation
    ) {
        validateInputs(groupId, topic, memberId);
        long now = System.currentTimeMillis();

        GroupState group = groups.get(groupKey(groupId, topic));
        if (group == null) {
            return false;
        }

        if (evictExpired(group, now)) {
            rebalance(group);
        }

        MemberState member = group.members.get(memberId);
        if (member == null || group.generation != generation) {
            return false;
        }

        member.lastHeartbeatMs = now;
        return true;
    }

    public synchronized void leave(String groupId, String topic, String memberId) {
        validateInputs(groupId, topic, memberId);
        String key = groupKey(groupId, topic);
        GroupState group = groups.get(key);
        if (group == null) {
            return;
        }

        if (group.members.remove(memberId) != null) {
            if (group.members.isEmpty()) {
                groups.remove(key);
            } else {
                rebalance(group);
            }
        }
    }

    private boolean evictExpired(GroupState group, long now) {
        boolean removed = false;
        Iterator<Map.Entry<String, MemberState>> it = group.members.entrySet().iterator();
        while (it.hasNext()) {
            Map.Entry<String, MemberState> entry = it.next();
            if (now - entry.getValue().lastHeartbeatMs > sessionTimeoutMs) {
                it.remove();
                removed = true;
            }
        }
        return removed;
    }

    private void rebalance(GroupState group) {
        group.generation++;
        if (group.members.isEmpty()) {
            return;
        }

        List<String> sortedMembers = new ArrayList<>(group.members.keySet());
        Collections.sort(sortedMembers);

        Map<String, List<Integer>> assignment = new HashMap<>();
        for (String memberId : sortedMembers) {
            assignment.put(memberId, new ArrayList<>());
        }

        for (int partition = 0; partition < NUM_PARTITIONS; partition++) {
            String owner = sortedMembers.get(partition % sortedMembers.size());
            assignment.get(owner).add(partition);
        }

        for (Map.Entry<String, MemberState> entry : group.members.entrySet()) {
            entry.getValue().assignedPartitions = List.copyOf(
                assignment.get(entry.getKey())
            );
        }
    }

    private static void validateInputs(String groupId, String topic, String memberId) {
        if (groupId == null || groupId.isBlank()
                || topic == null || !topic.matches("[a-zA-Z0-9_-]+")
                || memberId == null || memberId.isBlank()) {
            throw new IllegalArgumentException("Invalid consumer group parameters");
        }
    }

    private static String groupKey(String groupId, String topic) {
        return groupId + "|" + topic;
    }
}
