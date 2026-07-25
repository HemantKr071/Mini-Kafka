package com.simplekafka.client;

import java.io.IOException;
import java.io.OutputStream;
import java.net.Socket;

public class ProducerClient {

    private final String host;
    private final int port;

    public ProducerClient(String host, int port) {
        this.host = host;
        this.port = port;
    }

    public void send(String topic, String key, String payload) throws IOException {

        Socket socket = new Socket(host, port);
        OutputStream outputStream = socket.getOutputStream();

        String request = "PRODUCE|" + topic + "|" + key + "|" + payload;

        outputStream.write(request.getBytes());
        outputStream.flush();

        socket.close();
    }
}