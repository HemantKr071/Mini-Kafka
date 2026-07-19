package com.simplekafka.partition;

import com.simplekafka.model.Message;

import java.util.List;

public class Partitioner {

    public Partition choosePartition(Message message, List<Partition> partitions) {
        String key = message.getKey();
        if (key == null) {
           return partitions.get(0);
        }
        int index = Math.abs(key.hashCode()) % partitions.size();
        return partitions.get(index);
    }

}