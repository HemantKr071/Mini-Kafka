package com.simplekafka.topic;

import java.util.HashMap;
import java.util.Map;

public class TopicManager {

    private final Map<String, Topic> topics = new HashMap<>();

    public Topic getOrCreateTopic(String name) {
        if (!topics.containsKey(name)) {
            topics.put(name, new Topic(name));
        }
        return topics.get(name);
    }
}