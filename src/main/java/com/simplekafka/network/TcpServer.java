package com.simplekafka.network;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;

import com.simplekafka.model.Message;
import com.simplekafka.broker.BrokerService;


public class TcpServer {
    private final int port;
    private final BrokerService brokerService;

    public TcpServer(int port, BrokerService brokerService) {
        this.port = port;
        this.brokerService = brokerService;
    }

    public void start() throws IOException {

        ServerSocket serverSocket = new ServerSocket(port);
        System.out.println("TCP Server started on port: " + port);

        while (true) {
            Socket clientSocket = serverSocket.accept();
            System.out.println("Client connected from: " + clientSocket.getInetAddress());
            Thread clientThread = new Thread(() -> handleClient(clientSocket));
            clientThread.start();
        }
    }

    private void handleClient(Socket clientSocket) {

        try {

            InputStream inputStream = clientSocket.getInputStream();

            byte[] buffer = new byte[1024];

            int bytesRead = inputStream.read(buffer);

            System.out.println("Received " + bytesRead + " bytes");

            String payload = new String(buffer, 0, bytesRead).trim();

            String[] parts = payload.split("\\|", 4);

            String command = parts[0];

            if (command.equalsIgnoreCase("PRODUCE")) {

                if (parts.length != 4) {
                    System.out.println("Invalid PRODUCE request.");
                    clientSocket.close();
                    return;
                }

                Message message = new Message(
                        parts[1],
                        parts[2],
                        parts[3]
                );

                brokerService.produce(message);

            } else if (command.equalsIgnoreCase("FETCH")) {

                if (parts.length != 4) {
                    System.out.println("Invalid FETCH request.");
                    clientSocket.close();
                    return;
                }

                String topic = parts[1];

                int partition = Integer.parseInt(parts[2]);

                long offset = Long.parseLong(parts[3]);

                List<Message> messages = brokerService.fetch(topic, partition, offset);

                OutputStream outputStream = clientSocket.getOutputStream();

                StringBuilder response = new StringBuilder();

                for (Message message : messages) {

                    response.append(message.getOffset())
                            .append("|")
                            .append(message.getKey())
                            .append("|")
                            .append(message.getPayload())
                            .append("\n");

                }

                outputStream.write(response.toString().getBytes());

                outputStream.flush();

            } else {

                System.out.println("Unknown command : " + command);

            }

            clientSocket.close();

        } catch (IOException e) {

            e.printStackTrace();

        }

    }
}

