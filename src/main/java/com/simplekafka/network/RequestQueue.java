package com.simplekafka.network;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

public class RequestQueue {

    private final BlockingQueue<BrokerRequest> queue;

    public RequestQueue() {
        this.queue = new LinkedBlockingQueue<>();
    }

    public void put(BrokerRequest request) throws InterruptedException {
        queue.put(request);
    }

    public BrokerRequest take() throws InterruptedException {
        return queue.take();
    }

    public int size() {
        return queue.size();
    }
}