package org.example.replication;

public record ClusterPeer(int brokerId, String host, int port) {

    public String address() {
        return host + ":" + port;
    }

    public static ClusterPeer parse(String spec) {
        String[] idAndAddr = spec.trim().split("@", 2);
        if (idAndAddr.length != 2) {
            throw new IllegalArgumentException(
                "Peer must be <id>@<host>:<port>, got: " + spec
            );
        }
        int id = Integer.parseInt(idAndAddr[0].trim());
        String[] hostPort = idAndAddr[1].trim().split(":", 2);
        if (hostPort.length != 2) {
            throw new IllegalArgumentException(
                "Peer address must be <host>:<port>, got: " + spec
            );
        }
        return new ClusterPeer(
            id,
            hostPort[0].trim(),
            Integer.parseInt(hostPort[1].trim())
        );
    }
}
