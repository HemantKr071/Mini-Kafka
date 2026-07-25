package com.simplekafka.topic;

import java.util.ArrayList;
import java.util.List;

import com.simplekafka.model.Message;
import com.simplekafka.partition.Partition;
import com.simplekafka.partition.Partitioner;


public class Topic {

    private final String name;
    private final Partitioner partitioner;
    private final List<Partition> partitions;

    public Topic(String name) {
        this.name = name;
        this.partitioner = new Partitioner();    
        this.partitions = new ArrayList<>();

        // Create 3 partitions
        partitions.add(new Partition(0, name));
        partitions.add(new Partition(1, name));
        partitions.add(new Partition(2, name));
    }

    public String getName() {
        return name;
    }

    public void publish(Message message) {

        Partition partition = partitioner.choosePartition(message, partitions);
        partition.append(message);

        System.out.println("Stored in Partition " + partition.getPartitionId());
    }

    public List<Message> fetch(int partitionId, long offset) {
        Partition partition = partitions.get(partitionId);
        return partition.readFromOffset(offset);
    }
}