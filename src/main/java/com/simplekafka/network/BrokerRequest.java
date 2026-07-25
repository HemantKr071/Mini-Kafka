package com.simplekafka.network;
import java.net.Socket;

public class BrokerRequest {

    private final String request;
    private final Socket socket;

    public BrokerRequest(String request, Socket socket) {
        this.request = request;
        this.socket = socket;
    }

    public String getRequest() {
        return request;
    }

    public Socket getSocket() {
        return socket;
    }
}