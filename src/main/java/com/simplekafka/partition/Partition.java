package com.simplekafka.partition;

import com.simplekafka.model.Message;
import com.simplekafka.storage.MessageStore;

public class Partition {

    private final int partitionId;
    private final MessageStore messageStore;

    public Partition(int partitionId) {
        this.partitionId = partitionId;
        this.messageStore = new MessageStore();
    }

    public int getPartitionId() {
        return partitionId;
    }

    public void append(Message message) {
        messageStore.store(message);
    }

    public MessageStore getMessageStore() {
        return messageStore;
    }
}