package com.simplekafka.storage;

import com.simplekafka.model.Message;

import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;

public class MessageStore {

    private final List<Message> messages = new ArrayList<>();
    private final String topic;
    private final int partitionId;
    private final Path logFile;
    public MessageStore(int partitionId, String topicName) {
        this.partitionId = partitionId;
        this.topic = topicName;
        try {
            Path logDirectory = Paths.get("logs");
            Files.createDirectories(logDirectory);
            this.logFile = logDirectory.resolve(topic + "-" + partitionId + ".log");

            if (!Files.exists(logFile)) {
                Files.createFile(logFile);
            }
            loadMessages();

        } catch (IOException e) {
            throw new RuntimeException("Unable to initialize log file",e);
        }
    }
    public synchronized void store(Message message) {
        messages.add(message);
        try {
            String record = message.getOffset() + "|" + message.getTopic() + "|" + message.getKey() + "|" + message.getPayload() +
                System.lineSeparator();

            Files.writeString(logFile, record, StandardOpenOption.APPEND);

        } catch (IOException e) {
            throw new RuntimeException("Unable to write message",e);
        }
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

    
    public synchronized List<Message> getMessagesFromOffset(long offset) {

        List<Message> result = new ArrayList<>();

        for (Message message : messages) {
            if (message.getOffset() >= offset) {
                result.add(message);
            }
        }
        return result;
    }
    public long getNextOffset() {
        if (messages.isEmpty()) {
            return 0;
        }
        Message lastMessage = messages.get(messages.size() - 1);
        return lastMessage.getOffset() + 1;
    }

    private synchronized void loadMessages() {

        try {
            List<String> lines = Files.readAllLines(logFile);

            for (String line : lines) {
                if (line.isBlank()) {
                    continue;
                }
                String[] parts = line.split("\\|", 4);
                long offset = Long.parseLong(parts[0]);
                Message message = new Message(parts[1], parts[2], parts[3]);

                message.setOffset(offset);
                messages.add(message);
            }
            System.out.println("Recovered " +  messages.size() + " messages from " + logFile.getFileName());


        } catch (IOException e) {
            throw new RuntimeException("Unable to load messages",e);
        }

    }
}