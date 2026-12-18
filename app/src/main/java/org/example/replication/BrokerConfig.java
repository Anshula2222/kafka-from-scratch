package org.example.replication;

import java.util.Arrays;
import java.util.List;

public class BrokerConfig {

    public static final int BROKER_ID = Integer.getInteger("broker.id", 1);

    public static final int PORT = Integer.getInteger("broker.port", 9092);

    public static final List<String> FOLLOWERS = parseFollowers(
        System.getProperty("broker.followers", "localhost:9093,localhost:9094")
    );

    public static final String DATA_DIR = System.getProperty(
        "broker.dataDir",
        "data-v2/broker-" + BROKER_ID
    );

    private final int brokerId;
    private final int port;
    private final int leaderId;
    private final List<String> followers;
    private final String dataDir;

    public BrokerConfig(
            int brokerId,
            int port,
            int leaderId,
            List<String> followers,
            String dataDir
    ) {
        this.brokerId = brokerId;
        this.port = port;
        this.leaderId = leaderId;
        this.followers = List.copyOf(followers);
        this.dataDir = dataDir;
    }

    public static BrokerConfig fromSystemProperties() {
        return new BrokerConfig(
            BROKER_ID,
            PORT,
            Integer.getInteger("broker.leaderId", 1),
            FOLLOWERS,
            DATA_DIR
        );
    }

    public static BrokerConfig singleBroker(int port, String dataDir) {
        return new BrokerConfig(1, port, 1, List.of(), dataDir);
    }

    public int getBrokerId() {
        return brokerId;
    }

    public int getPort() {
        return port;
    }

    public int getLeaderId() {
        return leaderId;
    }

    public List<String> getFollowers() {
        return followers;
    }

    public String getDataDir() {
        return dataDir;
    }

    public boolean isLeaderBroker() {
        return brokerId == leaderId;
    }

    public static boolean isLeader() {
        return BROKER_ID == 1;
    }

    private static List<String> parseFollowers(String raw) {
        if (raw == null || raw.isBlank()) {
            return List.of();
        }
        return Arrays.stream(raw.split(","))
            .map(String::trim)
            .filter(s -> !s.isEmpty())
            .toList();
    }
}
