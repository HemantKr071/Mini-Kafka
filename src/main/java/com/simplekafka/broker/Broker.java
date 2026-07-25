package com.simplekafka.broker;

import com.simplekafka.model.Message;
import com.simplekafka.network.TcpServer;
import com.simplekafka.topic.Topic;
import com.simplekafka.topic.TopicManager;

import java.io.IOException;
import java.util.List;

public class Broker implements BrokerService {

    private final TopicManager topicManager;
    private final TcpServer tcpServer;

    public Broker() {
        this.topicManager = new TopicManager();
        this.tcpServer = new TcpServer(9092, this);
    }

    @Override
    public void produce(Message message) {
        Topic topic = topicManager.getOrCreateTopic(message.getTopic());
        topic.publish(message);
        System.out.println(
            "Broker stored message in topic: " + topic.getName()
        );
    }

    @Override
    public List<Message> fetch(String topicName, int partitionId, long offset) {
        Topic topic = topicManager.getOrCreateTopic(topicName);
        return topic.fetch(partitionId, offset);
    }

    public void start() throws IOException {
        System.out.println("Starting Broker...");
        tcpServer.start();
    }
}