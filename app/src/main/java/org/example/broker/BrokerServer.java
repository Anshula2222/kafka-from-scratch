package org.example.broker;

import org.example.replication.BrokerConfig;
import org.example.replication.ClusterPeer;
import org.example.replication.ReplicationClient;
import org.example.storage.CrashSafeLog;
import org.example.storage.LogManager;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

public class BrokerServer implements AutoCloseable {

    public enum Role {
        FOLLOWER,
        CANDIDATE,
        LEADER
    }

    private static final int MAX_BATCH_SIZE = 1000;
    private static final long HEARTBEAT_INTERVAL_MS = 100;
    private static final long ELECTION_CHECK_INTERVAL_MS = 50;
    private static final long ELECTION_TIMEOUT_MIN_MS = 350;
    private static final long ELECTION_TIMEOUT_MAX_MS = 650;

    private final BrokerConfig config;
    private final Map<String, Object> partitionWriteLocks = new ConcurrentHashMap<>();
    private final Map<String, Long> highWatermarks = new ConcurrentHashMap<>();
    private final CountDownLatch readyLatch = new CountDownLatch(1);
    private final Object electionLock = new Object();
    private final OffsetStore offsetStore = new OffsetStore();
    private final ConsumerGroupCoordinator groupCoordinator;

    private volatile boolean closed = false;
    private volatile ServerSocket serverSocket;
    private volatile int boundPort = -1;
    private volatile ExecutorService threadPool;
    private volatile ScheduledExecutorService scheduler;

    private Role role;
    private long currentTerm = 0;
    private Integer votedFor = null;
    private int currentLeaderId = -1;
    private String currentLeaderHost = "";
    private int currentLeaderPort = -1;
    private long lastHeartbeatMs = System.currentTimeMillis();
    private long electionTimeoutMs = randomElectionTimeout();

    public BrokerServer(int port) {
        this(BrokerConfig.singleBroker(port, "data-v2"));
    }

    public BrokerServer(BrokerConfig config) {
        this.config = config;
        this.groupCoordinator = new ConsumerGroupCoordinator(
            config.getGroupSessionTimeoutMs()
        );
        if (config.isElectionEnabled()) {
            this.role = Role.FOLLOWER;
        } else {
            this.role = config.isLeaderBroker() ? Role.LEADER : Role.FOLLOWER;
            if (config.isLeaderBroker()) {
                this.currentLeaderId = config.getBrokerId();
                this.currentLeaderHost = config.getHost();
                this.currentLeaderPort = config.getPort();
            }
        }
    }

    public void start() throws IOException {
        ExecutorService pool = Executors.newCachedThreadPool();
        this.threadPool = pool;

        try (
            LogManager logManager = new LogManager(Path.of(config.getDataDir()));
            ServerSocket socket = new ServerSocket(config.getPort())
        ) {
            this.serverSocket = socket;
            this.boundPort = socket.getLocalPort();

            synchronized (electionLock) {
                if (!config.isElectionEnabled() && config.isLeaderBroker()) {
                    this.currentLeaderPort = this.boundPort;
                }
                this.lastHeartbeatMs = System.currentTimeMillis();
                this.electionTimeoutMs = randomElectionTimeout();
            }

            if (config.isElectionEnabled()) {
                startElectionScheduler(logManager, pool);
            }

            readyLatch.countDown();

            System.out.println(
                "Broker " + config.getBrokerId() +
                " started on port " + boundPort +
                " (role=" + getRole() +
                ", dataDir=" + config.getDataDir() + ")"
            );

            while (!closed && !socket.isClosed()) {
                try {
                    Socket clientSocket = socket.accept();
                    pool.submit(() -> handleClient(clientSocket, logManager));
                } catch (SocketException e) {
                    if (closed || socket.isClosed()) {
                        break;
                    }
                    throw e;
                }
            }
        } finally {
            readyLatch.countDown();
            stopElectionScheduler();
            pool.shutdown();
        }
    }

    public void awaitReady(long timeout, TimeUnit unit) throws InterruptedException {
        if (!readyLatch.await(timeout, unit)) {
            throw new IllegalStateException("Broker did not become ready in time");
        }
    }

    public int getPort() {
        return boundPort;
    }

    public Role getRole() {
        synchronized (electionLock) {
            return role;
        }
    }

    public long getCurrentTerm() {
        synchronized (electionLock) {
            return currentTerm;
        }
    }

    public int getLeaderId() {
        synchronized (electionLock) {
            return currentLeaderId;
        }
    }

    public long getHighWatermark(String topic, int partition) {
        return highWatermarks.getOrDefault(partitionKey(topic, partition), 0L);
    }

    @Override
    public void close() throws IOException {
        closed = true;
        stopElectionScheduler();
        ServerSocket socket = this.serverSocket;
        if (socket != null && !socket.isClosed()) {
            socket.close();
        }
        ExecutorService pool = this.threadPool;
        if (pool != null) {
            pool.shutdownNow();
        }
    }

    private void startElectionScheduler(LogManager logManager, ExecutorService pool) {
        ScheduledExecutorService sched = Executors.newScheduledThreadPool(2);
        this.scheduler = sched;

        sched.scheduleAtFixedRate(
            () -> runElectionTick(logManager, pool),
            ELECTION_CHECK_INTERVAL_MS,
            ELECTION_CHECK_INTERVAL_MS,
            TimeUnit.MILLISECONDS
        );

        sched.scheduleAtFixedRate(
            () -> runHeartbeatTick(pool),
            HEARTBEAT_INTERVAL_MS,
            HEARTBEAT_INTERVAL_MS,
            TimeUnit.MILLISECONDS
        );
    }

    private void stopElectionScheduler() {
        ScheduledExecutorService sched = this.scheduler;
        if (sched != null) {
            sched.shutdownNow();
        }
    }

    private void runElectionTick(LogManager logManager, ExecutorService pool) {
        if (closed) {
            return;
        }

        long electionTerm;
        int candidateId = config.getBrokerId();
        List<ClusterPeer> peersToQuery;

        synchronized (electionLock) {
            if (role == Role.LEADER) {
                return;
            }
            long now = System.currentTimeMillis();
            if (now - lastHeartbeatMs < electionTimeoutMs) {
                return;
            }

            currentTerm++;
            role = Role.CANDIDATE;
            votedFor = candidateId;
            currentLeaderId = -1;
            currentLeaderHost = "";
            currentLeaderPort = -1;
            lastHeartbeatMs = now;
            electionTimeoutMs = randomElectionTimeout();
            electionTerm = currentTerm;

            peersToQuery = config.getPeers().stream()
                .filter(p -> p.brokerId() != candidateId)
                .toList();
        }

        long myTotalOffsets = totalLogOffsets(logManager);
        int clusterSize = Math.max(1, config.getPeers().size());
        int majority = (clusterSize / 2) + 1;

        if (majority == 1) {
            becomeLeader(electionTerm, pool);
            return;
        }

        List<CompletableFuture<ReplicationClient.VoteResponse>> futures = peersToQuery.stream()
            .map(peer -> CompletableFuture.supplyAsync(() -> {
                try {
                    return ReplicationClient.requestVote(
                        peer.host(), peer.port(), electionTerm, candidateId, myTotalOffsets
                    );
                } catch (IOException e) {
                    return new ReplicationClient.VoteResponse(false, electionTerm);
                }
            }, pool))
            .toList();

        int votes = 1; // Self vote.
        long highestTermSeen = electionTerm;

        for (CompletableFuture<ReplicationClient.VoteResponse> future : futures) {
            try {
                ReplicationClient.VoteResponse response = future.get(
                    1, TimeUnit.SECONDS
                );
                if (response.term() > highestTermSeen) {
                    highestTermSeen = response.term();
                }
                if (response.granted()) {
                    votes++;
                }
            } catch (Exception ignored) {
                // Treat timed-out/failed RPCs as no vote.
            }
        }

        synchronized (electionLock) {
            if (highestTermSeen > currentTerm) {
                stepDownLocked(highestTermSeen, -1, "", -1);
                return;
            }
            if (role != Role.CANDIDATE || currentTerm != electionTerm) {
                return;
            }
        }

        if (votes >= majority) {
            becomeLeader(electionTerm, pool);
        }
    }

    private void becomeLeader(long expectedTerm, ExecutorService pool) {
        synchronized (electionLock) {
            if (closed || currentTerm != expectedTerm) {
                return;
            }
            if (role != Role.CANDIDATE && config.getPeers().size() > 1) {
                return;
            }
            role = Role.LEADER;
            currentLeaderId = config.getBrokerId();
            currentLeaderHost = config.getHost();
            currentLeaderPort = boundPort;
            lastHeartbeatMs = System.currentTimeMillis();
        }

        System.out.println(
            "Broker " + config.getBrokerId() +
            " elected LEADER for term " + expectedTerm +
            " on port " + boundPort
        );

        runHeartbeatTick(pool);
    }

    private void runHeartbeatTick(ExecutorService pool) {
        if (closed) {
            return;
        }

        long term;
        int leaderId = config.getBrokerId();
        int leaderPort = boundPort;
        if (leaderPort <= 0) {
            return;
        }

        synchronized (electionLock) {
            if (role != Role.LEADER) {
                return;
            }
            term = currentTerm;
        }

        List<ClusterPeer> followers = config.getPeers().stream()
            .filter(p -> p.brokerId() != leaderId)
            .toList();

        List<CompletableFuture<ReplicationClient.HeartbeatResponse>> futures = followers.stream()
            .map(peer -> CompletableFuture.supplyAsync(() -> {
                try {
                    return ReplicationClient.sendHeartbeat(
                        peer.host(), peer.port(),
                        term, leaderId, config.getHost(), leaderPort
                    );
                } catch (IOException e) {
                    return new ReplicationClient.HeartbeatResponse(false, term);
                }
            }, pool))
            .toList();

        for (CompletableFuture<ReplicationClient.HeartbeatResponse> future : futures) {
            try {
                ReplicationClient.HeartbeatResponse response = future.get(
                    1, TimeUnit.SECONDS
                );
                if (response.term() > term) {
                    synchronized (electionLock) {
                        if (response.term() > currentTerm) {
                            stepDownLocked(response.term(), -1, "", -1);
                        }
                    }
                    return;
                }
            } catch (Exception ignored) {
                // Follower unreachable; continue heartbeating remaining peers.
            }
        }
    }

    private void stepDownLocked(long newTerm, int leaderId, String leaderHost, int leaderPort) {
        currentTerm = newTerm;
        role = Role.FOLLOWER;
        votedFor = null;
        currentLeaderId = leaderId;
        currentLeaderHost = leaderHost;
        currentLeaderPort = leaderPort;
        lastHeartbeatMs = System.currentTimeMillis();
        electionTimeoutMs = randomElectionTimeout();
    }

    private boolean isCurrentlyLeader() {
        if (!config.isElectionEnabled()) {
            return config.isLeaderBroker();
        }
        synchronized (electionLock) {
            return role == Role.LEADER;
        }
    }

    private void handleClient(Socket clientSocket, LogManager logManager) {
        try (
            Socket socket = clientSocket;
            DataInputStream input = new DataInputStream(socket.getInputStream());
            DataOutputStream output = new DataOutputStream(socket.getOutputStream())
        ) {
            String command = input.readUTF();

            try {
                dispatchCommand(command, input, output, logManager);
            } catch (CrashSafeLog.ReplicaGapException gap) {
                output.writeUTF("REPLICA_GAP");
                output.writeLong(gap.getExpectedOffset());
            } catch (IOException | IllegalArgumentException e) {
                output.writeUTF("ERROR: " + e.getMessage());
            }

            output.flush();

        } catch (IOException e) {
            if (!closed) {
                System.err.println("Client error: " + e.getMessage());
            }
        }
    }

    private void dispatchCommand(
            String command,
            DataInputStream input,
            DataOutputStream output,
            LogManager logManager
    ) throws IOException {

        switch (command) {
            case "PRODUCE" -> handleProduce(input, output, logManager);
            case "FETCH" -> handleFetch(input, output, logManager);
            case "PRODUCE_BATCH" -> handleProduceBatch(input, output, logManager);
            case "FETCH_BATCH" -> handleFetchBatch(input, output, logManager);
            case "REPLICATE" -> handleReplicate(input, output, logManager);
            case "REPLICATE_BATCH" -> handleReplicateBatch(input, output, logManager);
            case "VOTE_REQUEST" -> handleVoteRequest(input, output, logManager);
            case "HEARTBEAT" -> handleHeartbeat(input, output);
            case "METADATA" -> handleMetadata(output);
            case "COMMIT_OFFSET" -> handleCommitOffset(input, output, logManager);
            case "FETCH_OFFSET" -> handleFetchOffset(input, output, logManager);
            case "JOIN_GROUP" -> handleJoinGroup(input, output);
            case "GROUP_HEARTBEAT" -> handleGroupHeartbeat(input, output);
            case "LEAVE_GROUP" -> handleLeaveGroup(input, output);
            default -> output.writeUTF("ERROR: Unknown command");
        }
    }

    private void handleVoteRequest(
            DataInputStream input,
            DataOutputStream output,
            LogManager logManager
    ) throws IOException {

        long candidateTerm = input.readLong();
        int candidateId = input.readInt();
        long candidateTotalOffsets = input.readLong();

        long myTotalOffsets = totalLogOffsets(logManager);
        boolean grant = false;
        long responseTerm;

        synchronized (electionLock) {
            if (candidateTerm > currentTerm) {
                stepDownLocked(candidateTerm, -1, "", -1);
            }

            if (candidateTerm == currentTerm
                    && (votedFor == null || votedFor == candidateId)
                    && candidateTotalOffsets >= myTotalOffsets) {
                votedFor = candidateId;
                lastHeartbeatMs = System.currentTimeMillis();
                grant = true;
            }
            responseTerm = currentTerm;
        }

        output.writeUTF(grant ? "VOTE_GRANTED" : "VOTE_DENIED");
        output.writeLong(responseTerm);
    }

    private void handleHeartbeat(
            DataInputStream input,
            DataOutputStream output
    ) throws IOException {

        long leaderTerm = input.readLong();
        int leaderId = input.readInt();
        String leaderHost = input.readUTF();
        int leaderPort = input.readInt();

        boolean accepted = false;
        long responseTerm;

        synchronized (electionLock) {
            if (leaderTerm >= currentTerm) {
                if (leaderTerm > currentTerm || role != Role.FOLLOWER) {
                    stepDownLocked(leaderTerm, leaderId, leaderHost, leaderPort);
                } else {
                    currentLeaderId = leaderId;
                    currentLeaderHost = leaderHost;
                    currentLeaderPort = leaderPort;
                    lastHeartbeatMs = System.currentTimeMillis();
                }
                accepted = true;
            }
            responseTerm = currentTerm;
        }

        output.writeUTF(accepted ? "HEARTBEAT_ACK" : "HEARTBEAT_NACK");
        output.writeLong(responseTerm);
    }

    private void handleMetadata(DataOutputStream output) throws IOException {
        int id;
        String host;
        int port;

        synchronized (electionLock) {
            id = currentLeaderId;
            host = currentLeaderHost;
            port = currentLeaderPort;
        }

        if (id > 0 && port > 0 && !host.isEmpty()) {
            output.writeUTF("LEADER");
            output.writeInt(id);
            output.writeUTF(host);
            output.writeInt(port);
        } else {
            output.writeUTF("NO_LEADER");
        }
    }

    private void handleCommitOffset(
            DataInputStream input,
            DataOutputStream output,
            LogManager logManager
    ) throws IOException {

        String groupId = input.readUTF();
        String topic = input.readUTF();
        int partition = input.readInt();
        long offset = input.readLong();

        if (!isCurrentlyLeader()) {
            output.writeUTF("ERROR: Not leader");
            return;
        }

        String encoded = OffsetStore.encodeRecord(groupId, topic, partition, offset);
        appendAndReplicate(
            OffsetStore.OFFSETS_TOPIC,
            OffsetStore.OFFSETS_PARTITION,
            List.of(encoded),
            logManager
        );
        offsetStore.recordCommit(groupId, topic, partition, offset);

        output.writeUTF("OFFSET_COMMITTED");
    }

    private void handleFetchOffset(
            DataInputStream input,
            DataOutputStream output,
            LogManager logManager
    ) throws IOException {

        String groupId = input.readUTF();
        String topic = input.readUTF();
        int partition = input.readInt();

        if (!isCurrentlyLeader()) {
            output.writeUTF("ERROR: Not leader");
            return;
        }

        CrashSafeLog offsetsLog = logManager.getLog(
            OffsetStore.OFFSETS_TOPIC, OffsetStore.OFFSETS_PARTITION
        );
        long readableLimit = readableOffsetLimit(
            OffsetStore.OFFSETS_TOPIC, OffsetStore.OFFSETS_PARTITION, offsetsLog
        );
        long committed = offsetStore.fetchOffset(
            groupId, topic, partition, logManager, readableLimit
        );

        output.writeUTF("OFFSET");
        output.writeLong(committed);
    }

    private void handleJoinGroup(
            DataInputStream input,
            DataOutputStream output
    ) throws IOException {

        String groupId = input.readUTF();
        String topic = input.readUTF();
        String memberId = input.readUTF();

        if (!isCurrentlyLeader()) {
            output.writeUTF("ERROR: Not leader");
            return;
        }

        ConsumerGroupCoordinator.JoinResult result =
            groupCoordinator.join(groupId, topic, memberId);

        output.writeUTF("GROUP_JOINED");
        output.writeInt(result.generation());
        output.writeInt(result.partitions().size());
        for (int partition : result.partitions()) {
            output.writeInt(partition);
        }
    }

    private void handleGroupHeartbeat(
            DataInputStream input,
            DataOutputStream output
    ) throws IOException {

        String groupId = input.readUTF();
        String topic = input.readUTF();
        String memberId = input.readUTF();
        int generation = input.readInt();

        if (!isCurrentlyLeader()) {
            output.writeUTF("ERROR: Not leader");
            return;
        }

        boolean ok = groupCoordinator.heartbeat(groupId, topic, memberId, generation);
        output.writeUTF(ok ? "HEARTBEAT_OK" : "REBALANCE_REQUIRED");
    }

    private void handleLeaveGroup(
            DataInputStream input,
            DataOutputStream output
    ) throws IOException {

        String groupId = input.readUTF();
        String topic = input.readUTF();
        String memberId = input.readUTF();

        if (!isCurrentlyLeader()) {
            output.writeUTF("ERROR: Not leader");
            return;
        }

        groupCoordinator.leave(groupId, topic, memberId);
        output.writeUTF("LEFT_GROUP");
    }

    private long appendAndReplicate(
            String topic,
            int partition,
            List<String> messages,
            LogManager logManager
    ) throws IOException {

        Object lock = partitionWriteLocks.computeIfAbsent(
            partitionKey(topic, partition), k -> new Object()
        );

        synchronized (lock) {
            CrashSafeLog log = logManager.getLog(topic, partition);
            initHighWatermarkIfAbsent(topic, partition, log);

            long firstOffset = log.appendBatch(messages);

            replicateBatchToFollowers(
                topic, partition, firstOffset, messages, log
            );
            advanceHighWatermark(topic, partition, firstOffset + messages.size());
            return firstOffset;
        }
    }

    private void handleProduce(
            DataInputStream input,
            DataOutputStream output,
            LogManager logManager
    ) throws IOException {

        String topic = input.readUTF();
        int partition = input.readInt();
        String message = input.readUTF();

        if (!isCurrentlyLeader()) {
            output.writeUTF("ERROR: Writes must go to the leader");
            return;
        }

        long offset = appendAndReplicate(
            topic, partition, List.of(message), logManager
        );

        System.out.println(
            topic + "-" + partition +
            " offset=" + offset +
            " message=" + message
        );

        output.writeUTF("ACK: offset=" + offset);
    }

    private void handleProduceBatch(
            DataInputStream input,
            DataOutputStream output,
            LogManager logManager
    ) throws IOException {

        String topic = input.readUTF();
        int partition = input.readInt();
        int count = input.readInt();

        if (count <= 0 || count > MAX_BATCH_SIZE) {
            output.writeUTF("ERROR: Invalid batch size");
            return;
        }

        if (!isCurrentlyLeader()) {
            output.writeUTF("ERROR: Writes must go to the leader");
            return;
        }

        List<String> messages = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            messages.add(input.readUTF());
        }

        long firstOffset = appendAndReplicate(
            topic, partition, messages, logManager
        );

        output.writeUTF("ACK_BATCH");
        output.writeLong(firstOffset);
        output.writeInt(count);

        System.out.println(
            "Replicated batch of " + count +
            " messages in " + topic + "-" + partition
        );
    }

    private void handleFetch(
            DataInputStream input,
            DataOutputStream output,
            LogManager logManager
    ) throws IOException {

        String topic = input.readUTF();
        int partition = input.readInt();
        long offset = input.readLong();

        CrashSafeLog log = logManager.getLog(topic, partition);
        long readableLimit = readableOffsetLimit(topic, partition, log);

        if (offset < 0 || offset >= readableLimit) {
            output.writeUTF("NOT_FOUND");
            return;
        }

        String message = log.read(offset);

        if (message != null) {
            output.writeUTF("FOUND");
            output.writeUTF(message);
        } else {
            output.writeUTF("NOT_FOUND");
        }
    }

    private void handleFetchBatch(
            DataInputStream input,
            DataOutputStream output,
            LogManager logManager
    ) throws IOException {

        String topic = input.readUTF();
        int partition = input.readInt();
        long startOffset = input.readLong();
        int maxMessages = input.readInt();

        if (maxMessages <= 0 || maxMessages > MAX_BATCH_SIZE || startOffset < 0) {
            output.writeUTF("ERROR: Invalid fetch parameters");
            return;
        }

        CrashSafeLog log = logManager.getLog(topic, partition);
        long readableLimit = readableOffsetLimit(topic, partition, log);

        List<String> messages;
        if (startOffset >= readableLimit) {
            messages = List.of();
        } else {
            int allowed = (int) Math.min(maxMessages, readableLimit - startOffset);
            messages = log.readBatch(startOffset, allowed);
        }

        output.writeUTF("BATCH");
        output.writeInt(messages.size());

        for (String message : messages) {
            output.writeUTF(message);
        }
    }

    private void handleReplicate(
            DataInputStream input,
            DataOutputStream output,
            LogManager logManager
    ) throws IOException {

        String topic = input.readUTF();
        int partition = input.readInt();
        long offset = input.readLong();
        boolean hasPrevCrc = input.readBoolean();
        int prevCrc = input.readInt();
        String message = input.readUTF();

        if (isCurrentlyLeader()) {
            output.writeUTF("ERROR: Leader cannot accept replica writes");
            return;
        }

        synchronized (electionLock) {
            lastHeartbeatMs = System.currentTimeMillis();
        }

        CrashSafeLog log = logManager.getLog(topic, partition);
        log.appendReplicaBatch(offset, prevCrc, hasPrevCrc, List.of(message));

        System.out.println(
            "Replicated " + topic + "-" + partition + " offset=" + offset
        );

        output.writeUTF("REPLICA_ACK");
    }

    private void handleReplicateBatch(
            DataInputStream input,
            DataOutputStream output,
            LogManager logManager
    ) throws IOException {

        String topic = input.readUTF();
        int partition = input.readInt();
        long firstOffset = input.readLong();
        boolean hasPrevCrc = input.readBoolean();
        int prevCrc = input.readInt();
        int count = input.readInt();

        if (count <= 0 || count > MAX_BATCH_SIZE) {
            output.writeUTF("ERROR: Invalid batch size");
            return;
        }

        if (isCurrentlyLeader()) {
            output.writeUTF("ERROR: Leader cannot accept replica writes");
            return;
        }

        synchronized (electionLock) {
            lastHeartbeatMs = System.currentTimeMillis();
        }

        List<String> messages = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            messages.add(input.readUTF());
        }

        CrashSafeLog log = logManager.getLog(topic, partition);
        log.appendReplicaBatch(firstOffset, prevCrc, hasPrevCrc, messages);

        System.out.println(
            "Replicated batch of " + count +
            " messages in " + topic + "-" + partition +
            " starting at offset " + firstOffset
        );

        output.writeUTF("REPLICA_ACK");
    }

    private void replicateBatchToFollowers(
            String topic,
            int partition,
            long firstOffset,
            List<String> messages,
            CrashSafeLog log
    ) throws IOException {

        List<String> followers = config.getFollowers();
        if (followers.isEmpty()) {
            return;
        }

        int totalNodes = 1 + followers.size();
        int requiredFollowerAcks = totalNodes / 2;
        int followerAcks = 0;

        for (String follower : followers) {
            String[] address = follower.split(":");
            String host = address[0];
            int followerPort = Integer.parseInt(address[1]);

            try {
                replicateFollowerWithCatchUp(
                    host, followerPort, topic, partition, firstOffset, messages, log
                );
                followerAcks++;
            } catch (IOException e) {
                System.err.println(
                    "Replication to follower " + follower +
                    " failed: " + e.getMessage()
                );
            }
        }

        if (followerAcks < requiredFollowerAcks) {
            throw new IOException(
                "Replication failed: received " + followerAcks +
                " follower acks, required " + requiredFollowerAcks
            );
        }
    }

    private void replicateFollowerWithCatchUp(
            String host,
            int followerPort,
            String topic,
            int partition,
            long firstOffset,
            List<String> messages,
            CrashSafeLog log
    ) throws IOException {

        long maxAttempts = firstOffset + 3;
        for (long attempt = 0; attempt < maxAttempts; attempt++) {
            try {
                boolean hasPrevCrc = firstOffset > 0;
                int prevCrc = hasPrevCrc ? log.crcAt(firstOffset - 1) : 0;
                ReplicationClient.replicateBatch(
                    host, followerPort, topic, partition,
                    firstOffset, hasPrevCrc, prevCrc, messages
                );
                return;
            } catch (CrashSafeLog.ReplicaGapException gap) {
                long cursor = gap.getExpectedOffset();

                while (cursor < firstOffset) {
                    int toRead = (int) Math.min(MAX_BATCH_SIZE, firstOffset - cursor);
                    List<String> missing = log.readBatch(cursor, toRead);
                    if (missing.isEmpty()) {
                        throw new IOException(
                            "Cannot catch up follower; missing offset " + cursor
                        );
                    }

                    try {
                        boolean chunkHasPrev = cursor > 0;
                        int chunkPrevCrc = chunkHasPrev ? log.crcAt(cursor - 1) : 0;
                        ReplicationClient.replicateBatch(
                            host, followerPort, topic, partition,
                            cursor, chunkHasPrev, chunkPrevCrc, missing
                        );
                        cursor += missing.size();
                    } catch (CrashSafeLog.ReplicaGapException deeperGap) {
                        if (deeperGap.getExpectedOffset() >= cursor) {
                            throw deeperGap;
                        }
                        cursor = deeperGap.getExpectedOffset();
                    }
                }
            }
        }

        throw new IOException(
            "Follower failed to catch up within " + maxAttempts + " attempts"
        );
    }

    private void initHighWatermarkIfAbsent(
            String topic,
            int partition,
            CrashSafeLog log
    ) {
        highWatermarks.putIfAbsent(
            partitionKey(topic, partition),
            log.getNextOffset()
        );
    }

    private void advanceHighWatermark(
            String topic,
            int partition,
            long newHighWatermark
    ) {
        highWatermarks.merge(
            partitionKey(topic, partition),
            newHighWatermark,
            Math::max
        );
    }

    private long readableOffsetLimit(
            String topic,
            int partition,
            CrashSafeLog log
    ) {
        if (!isCurrentlyLeader()) {
            return log.getNextOffset();
        }
        return highWatermarks.computeIfAbsent(
            partitionKey(topic, partition),
            k -> log.getNextOffset()
        );
    }

    private static long totalLogOffsets(LogManager logManager) {
        long sum = 0;
        for (long next : logManager.getLogOffsets().values()) {
            sum += next;
        }
        return sum;
    }

    private static long randomElectionTimeout() {
        return ThreadLocalRandom.current().nextLong(
            ELECTION_TIMEOUT_MIN_MS, ELECTION_TIMEOUT_MAX_MS + 1
        );
    }

    private static String partitionKey(String topic, int partition) {
        return topic + "-" + partition;
    }
}
