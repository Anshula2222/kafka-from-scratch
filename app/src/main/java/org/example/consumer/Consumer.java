package org.example.consumer;

import org.example.replication.ClusterClient;

import java.io.IOException;

public class Consumer {

    public static void main(String[] args) throws IOException {

        if (args.length < 3) {
            System.out.println(
                "Usage: Consumer <topic> <partition> <offset>"
            );
            return;
        }

        String topic = args[0];
        int partition = Integer.parseInt(args[1]);
        long offset = Long.parseLong(args[2]);

        String message = ClusterClient.fetch(
            ClusterClient.defaultBootstrapServers(),
            topic,
            partition,
            offset
        );

        if (message != null) {
            System.out.println("Message: " + message);
        } else {
            System.out.println("NOT_FOUND");
        }
    }
}
