package com.simplekafka.network;
import java.io.IOException;
import java.io.InputStream;
import java.net.ServerSocket;
import java.net.Socket;

import com.simplekafka.model.Message;
import com.simplekafka.broker.MessageHandler;


public class TcpServer {
    private final int port;
    private final MessageHandler messageHandler;

    public TcpServer(int port, MessageHandler messageHandler) {
        this.port = port;
        this.messageHandler = messageHandler;
    }

    public void start() throws IOException {
        ServerSocket serverSocket = new ServerSocket(port);
        System.out.println("TCP Server started on port: " + port);

        while (true) {
            try {
                Socket clientSocket = serverSocket.accept();
                System.out.println("Client connected from: " + clientSocket.getInetAddress());
               
                InputStream inputStream = clientSocket.getInputStream();

                byte[] buffer = new byte[1024];
                int bytesRead = inputStream.read(buffer);
                System.out.println("Received " + bytesRead + " bytes");

                String payload = new String(buffer, 0, bytesRead);
                String[] parts = payload.split("\\|", 3);
                if (parts.length != 3) {
                    System.out.println("Invalid message format.");
                    clientSocket.close();
                    continue;
                }
                Message message = new Message(parts[0], parts[1], parts[2]);
                messageHandler.handle(message);

                clientSocket.close();
            } catch (IOException e) {
                System.err.println("Error accepting connection: " + e.getMessage());
            }
        }
    }
}
