package org.example.consumer;

import org.example.replication.ClusterClient;

import java.io.IOException;
import java.util.List;

public class BatchConsumer {

    public static void main(String[] args) throws IOException {

        if (args.length < 4) {
            System.out.println(
                "Usage: BatchConsumer <topic> <partition> " +
                "<startOffset> <maxMessages>"
            );
            return;
        }

        String topic = args[0];
        int partition = Integer.parseInt(args[1]);
        long startOffset = Long.parseLong(args[2]);
        int maxMessages = Integer.parseInt(args[3]);

        try {
            List<String> messages = ClusterClient.fetchBatch(
                ClusterClient.defaultBootstrapServers(),
                topic,
                partition,
                startOffset,
                maxMessages
            );

            for (int i = 0; i < messages.size(); i++) {
                System.out.println(
                    "Offset " + (startOffset + i) +
                    ": " + messages.get(i)
                );
            }
        } catch (IOException e) {
            System.out.println(e.getMessage());
        }
    }
}
