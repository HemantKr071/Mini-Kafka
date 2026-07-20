package com.simplekafka.storage;

import com.simplekafka.model.Message;

import java.util.ArrayList;
import java.util.List;

public class MessageStore {

    private final List<Message> messages = new ArrayList<>();

    public void store(Message message) {
        messages.add(message);
       
        System.out.println("Stored message:");
        System.out.println("  Offset  : " + message.getOffset());
        System.out.println("  Topic   : " + message.getTopic());
        System.out.println("  Key     : " + message.getKey());
        System.out.println("  Payload : " + message.getPayload());
        System.out.println("  Count   : " + messages.size());
    }
    public List<Message> getMessages() {
        return messages;
    }

    
    public List<Message> getMessagesFromOffset(long offset) {

        List<Message> result = new ArrayList<>();

        for (Message message : messages) {
            if (message.getOffset() >= offset) {
                result.add(message);
            }
        }
        return result;
    }
}