package org.example;

import org.example.broker.BrokerServer;
import org.example.replication.BrokerConfig;

public class App {

    public static void main(String[] args) throws Exception {
        BrokerServer broker =
            new BrokerServer(BrokerConfig.fromSystemProperties());

        broker.start();
    }
}
