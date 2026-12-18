package org.example.storage;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

public class LogManager implements AutoCloseable {

    private static final Pattern PARTITION_FILE = Pattern.compile("partition-(\\d+)\\.log");

    private final Path baseDir;
    private final Map<String, CrashSafeLog> logs = new HashMap<>();

    public LogManager() throws IOException {
        this(Path.of("data-v2"));
    }

    public LogManager(Path baseDir) throws IOException {
        this.baseDir = baseDir;
        loadExistingLogs();
    }

    public synchronized CrashSafeLog getLog(
            String topic, int partition) throws IOException {

        if (!topic.matches("[a-zA-Z0-9_-]+")) {
            throw new IllegalArgumentException("Invalid topic name");
        }

        if (partition < 0 || partition >= 2) {
            throw new IllegalArgumentException("Partition must be 0 or 1");
        }

        String key = topic + "-" + partition;

        if (!logs.containsKey(key)) {
            Path path = baseDir.resolve(topic)
                .resolve("partition-" + partition + ".log");

            logs.put(key, new CrashSafeLog(path));
            System.out.println("Opened crash-safe log: " + path);
        }

        return logs.get(key);
    }

    public synchronized Map<String, Long> getLogOffsets() {
        Map<String, Long> snapshot = new HashMap<>();
        for (Map.Entry<String, CrashSafeLog> entry : logs.entrySet()) {
            snapshot.put(entry.getKey(), entry.getValue().getNextOffset());
        }
        return snapshot;
    }

    private void loadExistingLogs() throws IOException {
        if (!Files.isDirectory(baseDir)) {
            return;
        }

        try (Stream<Path> topics = Files.list(baseDir)) {
            for (Path topicDir : topics.filter(Files::isDirectory).toList()) {
                String topic = topicDir.getFileName().toString();
                if (!topic.matches("[a-zA-Z0-9_-]+")) {
                    continue;
                }
                try (Stream<Path> files = Files.list(topicDir)) {
                    for (Path file : files.filter(Files::isRegularFile).toList()) {
                        Matcher m = PARTITION_FILE.matcher(file.getFileName().toString());
                        if (m.matches()) {
                            int partition = Integer.parseInt(m.group(1));
                            if (partition >= 0 && partition < 2) {
                                getLog(topic, partition);
                            }
                        }
                    }
                }
            }
        }
    }

    @Override
    public synchronized void close() throws IOException {
        IOException failure = null;

        for (CrashSafeLog log : logs.values()) {
            try {
                log.close();
            } catch (IOException e) {
                if (failure == null) failure = e;
                else failure.addSuppressed(e);
            }
        }

        logs.clear();
        if (failure != null) throw failure;
    }
}
