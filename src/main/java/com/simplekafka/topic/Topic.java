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

        Partition partition0 = new Partition(0);
        partitions.add(partition0);

        // Create 3 partitions
        partitions.add(new Partition(0));
        partitions.add(new Partition(1));
        partitions.add(new Partition(2));
    }

    public String getName() {
        return name;
    }

    public void publish(Message message) {

        Partition partition = partitioner.choosePartition(message, partitions);
        partition.append(message);

        System.out.println("Stored in Partition " + partition.getPartitionId());
    }

   
}