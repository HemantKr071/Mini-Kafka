package com.simplekafka.partition;

import java.util.List;

import com.simplekafka.model.Message;
import com.simplekafka.storage.MessageStore;

public class Partition {

    private final int partitionId;
    private final MessageStore messageStore;

    private int nextOffset;

    public Partition(int partitionId) {
        this.partitionId = partitionId;
        this.messageStore = new MessageStore();
        this.nextOffset = 0;
    }

    public int getPartitionId() {
        return partitionId;
    }

    public void append(Message message) {
        message.setOffset(nextOffset);
        nextOffset++;
        messageStore.store(message);
    }

    public MessageStore getMessageStore() {
        return messageStore;
    }
    
    public List<Message> readFromOffset(long offset) {
        return messageStore.getMessagesFromOffset(offset);
    }
}