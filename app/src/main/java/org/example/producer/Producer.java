package org.example.producer;

import org.example.replication.ClusterClient;

import java.io.IOException;

public class Producer {

    public static void main(String[] args) throws IOException {

        if (args.length < 3) {
            System.out.println(
                "Usage: Producer <topic> <partition> <message>"
            );
            return;
        }

        String topic = args[0];
        int partition = Integer.parseInt(args[1]);
        String message = String.join(
            " ", java.util.Arrays.copyOfRange(args, 2, args.length)
        );

        String response = ClusterClient.produce(
            ClusterClient.defaultBootstrapServers(),
            topic,
            partition,
            message
        );
        System.out.println(response);
    }
}
