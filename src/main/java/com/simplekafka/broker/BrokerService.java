package com.simplekafka.broker;

import com.simplekafka.model.Message;

import java.util.List;

public interface BrokerService {

    void produce(Message message);

    List<Message> fetch(String topic, int partition, long offset);
}