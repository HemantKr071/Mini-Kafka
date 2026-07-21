package com.simplekafka.model;

public class Message {
    private final String topic;
    private final String key;
    private final String payload;

    private long offset;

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
    public long getOffset() {
        return offset;
    }
    public void setOffset(long offset) {
        this.offset = offset;
    }
}
