package com.simplekafka.network;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;

import com.simplekafka.model.Message;
import com.simplekafka.network.RequestQueue;


public class TcpServer {
    private final int port;
    private final RequestQueue requestQueue;

    public TcpServer(int port, RequestQueue requestQueue) {
        this.port = port;
        this.requestQueue = requestQueue;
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
            String request = new String(buffer, 0, bytesRead).trim();
            System.out.println("[TcpServer] Received: " + request);
            BrokerRequest brokerRequest = new BrokerRequest(request, clientSocket);
            requestQueue.put(brokerRequest);
            System.out.println("[TcpServer] Added request to queue");

        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}

