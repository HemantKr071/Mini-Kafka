package com.simplekafka.broker;

import com.simplekafka.model.Message;
import com.simplekafka.network.TcpServer;
import com.simplekafka.topic.Topic;
import com.simplekafka.topic.TopicManager;

import java.io.IOException;

public class Broker implements MessageHandler {
    private static final String DEFAULT_TOPIC = "default";

    private final TopicManager topicManager;
    private final TcpServer tcpServer;

    public Broker() {
        this.topicManager = new TopicManager();
        this.tcpServer = new TcpServer(9092, this);
    }

    @Override
    public void handle(Message message) {
        Topic topic = topicManager.getOrCreateTopic(message.getTopic());
        topic.publish(message);
         System.out.println(
            "Broker stored message in topic: " + topic.getName()
        );
    }

    public void start() throws IOException {
        System.out.println("Starting Broker...");
        tcpServer.start();
    }
}