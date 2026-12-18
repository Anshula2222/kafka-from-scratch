package org.example.producer;

import org.example.replication.ClusterClient;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

public class BatchProducer {

    public static void main(String[] args) throws IOException {

        if (args.length < 3) {
            System.out.println(
                "Usage: BatchProducer <topic> <partition> <count>"
            );
            return;
        }

        String topic = args[0];
        int partition = Integer.parseInt(args[1]);
        int count = Integer.parseInt(args[2]);

        if (count <= 0 || count > 1000) {
            throw new IllegalArgumentException(
                "Count must be between 1 and 1000"
            );
        }

        List<String> messages = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            messages.add("Batch message " + i);
        }

        try {
            ClusterClient.BatchAck ack = ClusterClient.produceBatch(
                ClusterClient.defaultBootstrapServers(),
                topic,
                partition,
                messages
            );
            System.out.println(
                "Stored " + ack.count() +
                " messages at offsets " +
                ack.firstOffset() + " to " +
                (ack.firstOffset() + ack.count() - 1)
            );
        } catch (IOException e) {
            System.out.println(e.getMessage());
        }
    }
}
