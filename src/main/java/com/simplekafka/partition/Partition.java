package com.simplekafka.partition;

import java.util.List;

import com.simplekafka.model.Message;
import com.simplekafka.storage.MessageStore;

public class Partition {

    private final int partitionId;
    private final MessageStore messageStore;

    private long nextOffset;

    public Partition(int partitionId, String topicName) {
        this.partitionId = partitionId;
        this.messageStore = new MessageStore(partitionId, topicName);
        this.nextOffset = messageStore.getNextOffset();
    }

    public int getPartitionId() {
        return partitionId;
    }

    public synchronized void append(Message message) {
        System.out.println("[Partition] Assigning Offset : " + nextOffset);
        message.setOffset(nextOffset);
        nextOffset++;
        messageStore.store(message);
    }

    public MessageStore getMessageStore() {
        return messageStore;
    }
    
    public synchronized List<Message> readFromOffset(long offset) {
        return messageStore.getMessagesFromOffset(offset);
    }
}