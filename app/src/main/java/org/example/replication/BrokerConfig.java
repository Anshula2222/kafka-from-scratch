package org.example.replication;

import java.util.Arrays;
import java.util.List;

public class BrokerConfig {

    public static final int BROKER_ID = Integer.getInteger("broker.id", 1);

    public static final int PORT = Integer.getInteger("broker.port", 9092);

    public static final String HOST = System.getProperty("broker.host", "localhost");

    public static final List<String> FOLLOWERS = parseFollowers(
        System.getProperty("broker.followers", "localhost:9093,localhost:9094")
    );

    public static final String DATA_DIR = System.getProperty(
        "broker.dataDir",
        "data-v2/broker-" + BROKER_ID
    );

    public static final long GROUP_SESSION_TIMEOUT_MS = Long.getLong(
        "broker.groupSessionTimeoutMs",
        5000L
    );

    private final int brokerId;
    private final String host;
    private final int port;
    private final int leaderId;
    private final List<String> followers;
    private final List<ClusterPeer> peers;
    private final boolean electionEnabled;
    private final String dataDir;
    private final long groupSessionTimeoutMs;

    public BrokerConfig(
            int brokerId,
            int port,
            int leaderId,
            List<String> followers,
            String dataDir
    ) {
        this(
            brokerId, "localhost", port, leaderId,
            followers, List.of(), false, dataDir, GROUP_SESSION_TIMEOUT_MS
        );
    }

    private BrokerConfig(
            int brokerId,
            String host,
            int port,
            int leaderId,
            List<String> followers,
            List<ClusterPeer> peers,
            boolean electionEnabled,
            String dataDir,
            long groupSessionTimeoutMs
    ) {
        this.brokerId = brokerId;
        this.host = host;
        this.port = port;
        this.leaderId = leaderId;
        this.followers = List.copyOf(followers);
        this.peers = List.copyOf(peers);
        this.electionEnabled = electionEnabled;
        this.dataDir = dataDir;
        this.groupSessionTimeoutMs = groupSessionTimeoutMs;
    }

    public static BrokerConfig withElection(
            int brokerId,
            String host,
            int port,
            List<ClusterPeer> peers,
            String dataDir
    ) {
        List<String> followerAddresses = peers.stream()
            .filter(p -> p.brokerId() != brokerId)
            .map(ClusterPeer::address)
            .toList();
        return new BrokerConfig(
            brokerId,
            host,
            port,
            -1,
            followerAddresses,
            peers,
            true,
            dataDir,
            GROUP_SESSION_TIMEOUT_MS
        );
    }

    public BrokerConfig withGroupSessionTimeoutMs(long timeoutMs) {
        return new BrokerConfig(
            brokerId, host, port, leaderId, followers,
            peers, electionEnabled, dataDir, timeoutMs
        );
    }

    public static BrokerConfig fromSystemProperties() {
        String rawPeers = System.getProperty("broker.peers", "");
        if (!rawPeers.isBlank()) {
            List<ClusterPeer> peers = parsePeers(rawPeers);
            return withElection(BROKER_ID, HOST, PORT, peers, DATA_DIR);
        }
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

    public String getHost() {
        return host;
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

    public List<ClusterPeer> getPeers() {
        return peers;
    }

    public boolean isElectionEnabled() {
        return electionEnabled;
    }

    public String getDataDir() {
        return dataDir;
    }

    public long getGroupSessionTimeoutMs() {
        return groupSessionTimeoutMs;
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

    private static List<ClusterPeer> parsePeers(String raw) {
        return Arrays.stream(raw.split(","))
            .map(String::trim)
            .filter(s -> !s.isEmpty())
            .map(ClusterPeer::parse)
            .toList();
    }
}
