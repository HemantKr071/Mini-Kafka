package com.simplekafka.broker;

import com.simplekafka.model.Message;

public interface MessageHandler {
    
    void handle(Message message);
}
