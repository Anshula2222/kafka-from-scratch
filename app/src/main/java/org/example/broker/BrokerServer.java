package org.example.broker;

import org.example.replication.BrokerConfig;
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
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public class BrokerServer implements AutoCloseable {

    private static final int MAX_BATCH_SIZE = 1000;

    private final BrokerConfig config;
    private final Map<String, Object> partitionWriteLocks = new ConcurrentHashMap<>();
    private final Map<String, Long> highWatermarks = new ConcurrentHashMap<>();
    private final CountDownLatch readyLatch = new CountDownLatch(1);

    private volatile boolean closed = false;
    private volatile ServerSocket serverSocket;
    private volatile int boundPort = -1;
    private volatile ExecutorService threadPool;

    public BrokerServer(int port) {
        this(BrokerConfig.singleBroker(port, "data-v2"));
    }

    public BrokerServer(BrokerConfig config) {
        this.config = config;
    }

    public void start() throws IOException {
        ExecutorService pool = Executors.newFixedThreadPool(10);
        this.threadPool = pool;

        try (
            LogManager logManager = new LogManager(Path.of(config.getDataDir()));
            ServerSocket socket = new ServerSocket(config.getPort())
        ) {
            this.serverSocket = socket;
            this.boundPort = socket.getLocalPort();
            readyLatch.countDown();

            System.out.println(
                "Broker " + config.getBrokerId() +
                " started on port " + boundPort +
                " (dataDir=" + config.getDataDir() + ")"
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

    public long getHighWatermark(String topic, int partition) {
        return highWatermarks.getOrDefault(partitionKey(topic, partition), 0L);
    }

    @Override
    public void close() throws IOException {
        closed = true;
        ServerSocket socket = this.serverSocket;
        if (socket != null && !socket.isClosed()) {
            socket.close();
        }
        ExecutorService pool = this.threadPool;
        if (pool != null) {
            pool.shutdownNow();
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
            default -> output.writeUTF("ERROR: Unknown command");
        }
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

        if (!config.isLeaderBroker()) {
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

        if (!config.isLeaderBroker()) {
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
        String message = input.readUTF();

        if (config.isLeaderBroker()) {
            output.writeUTF("ERROR: Leader cannot accept replica writes");
            return;
        }

        CrashSafeLog log = logManager.getLog(topic, partition);
        log.appendReplica(offset, message);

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
        int count = input.readInt();

        if (count <= 0 || count > MAX_BATCH_SIZE) {
            output.writeUTF("ERROR: Invalid batch size");
            return;
        }

        if (config.isLeaderBroker()) {
            output.writeUTF("ERROR: Leader cannot accept replica writes");
            return;
        }

        List<String> messages = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            messages.add(input.readUTF());
        }

        CrashSafeLog log = logManager.getLog(topic, partition);
        log.appendReplicaBatch(firstOffset, messages);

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

        try {
            ReplicationClient.replicateBatch(
                host, followerPort, topic, partition, firstOffset, messages
            );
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

                ReplicationClient.replicateBatch(
                    host, followerPort, topic, partition, cursor, missing
                );
                cursor += missing.size();
            }

            ReplicationClient.replicateBatch(
                host, followerPort, topic, partition, firstOffset, messages
            );
        }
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
        if (!config.isLeaderBroker()) {
            return log.getNextOffset();
        }
        return highWatermarks.computeIfAbsent(
            partitionKey(topic, partition),
            k -> log.getNextOffset()
        );
    }

    private static String partitionKey(String topic, int partition) {
        return topic + "-" + partition;
    }
}
