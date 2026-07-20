package com.simplekafka.model;

public class Message {
    private final String topic;
    private final String key;
    private final String payload;

    private int offset;

    public Message(String topic, String key, String payload) {
        this.topic = topic;
        this.key = key;
        this.payload = payload;
    }
    public String getTopic() {
        return topic;
    }
    public String getKey() {
        return key;
    }
    public String getPayload() {
        return payload;
    }
    public int getOffset() {
        return offset;
    }
    public void setOffset(int offset) {
        this.offset = offset;
    }
}
