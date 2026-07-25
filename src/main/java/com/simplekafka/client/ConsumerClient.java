package com.simplekafka.client;

import com.simplekafka.model.Message;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;

public class ConsumerClient {

    private final String host;
    private final int port;

    public ConsumerClient(String host, int port) {
        this.host = host;
        this.port = port;
    }

    public List<Message> fetch(String topic, int partition, long offset) throws Exception {

        Socket socket = new Socket(host, port);
        OutputStream outputStream = socket.getOutputStream();

        String request = "FETCH|" + topic + "|" + partition + "|" + offset;

        outputStream.write(request.getBytes());
        outputStream.flush();

        BufferedReader reader = new BufferedReader(new InputStreamReader( socket.getInputStream()));
        List<Message> messages = new ArrayList<>();
        String line;

        while ((line = reader.readLine()) != null) {
            if (line.isBlank()) {
                continue;
            }
            String[] parts = line.split("\\|", 3);
            Message message = new Message(topic, parts[1], parts[2]);
            message.setOffset(Long.parseLong(parts[0]));
            messages.add(message);
        }

        socket.close();
        return messages;
    }

}