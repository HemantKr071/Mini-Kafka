package com.simplekafka.broker;

import com.simplekafka.model.Message;
import com.simplekafka.network.RequestProcessor;
import com.simplekafka.network.RequestQueue;
import com.simplekafka.network.TcpServer;
import com.simplekafka.topic.Topic;
import com.simplekafka.topic.TopicManager;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

public class Broker implements BrokerService {

    private final TopicManager topicManager;
    private final TcpServer tcpServer;

    public Broker() {
        this.topicManager = new TopicManager();
        RequestQueue requestQueue = new RequestQueue();
        RequestProcessor requestProcessor = new RequestProcessor(requestQueue, this);
        this.tcpServer = new TcpServer(9092, requestQueue);
        AtomicInteger workerId = new AtomicInteger(1);
        ExecutorService executor = Executors.newFixedThreadPool(
       4,
                runnable -> {
                    Thread thread = new Thread(runnable);
                    thread.setName("Worker-" + workerId.getAndIncrement());
                    return thread;
                }
        );
    
        for (int i = 0; i < 4; i++) {
            executor.submit(requestProcessor);
        }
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