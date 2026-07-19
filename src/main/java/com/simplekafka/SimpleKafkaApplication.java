package com.simplekafka;
import com.simplekafka.broker.Broker;

public class SimpleKafkaApplication {
    public static void main(String[] args) throws Exception {
        System.out.println("Starting Simple Kafka...");
        Broker broker = new Broker();
        broker.start();
    }
}
