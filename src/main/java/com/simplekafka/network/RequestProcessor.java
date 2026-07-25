package com.simplekafka.network;

import java.io.IOException;
import java.io.OutputStream;
import java.net.Socket;
import java.util.List;

import com.simplekafka.broker.BrokerService;
import com.simplekafka.model.Message;

public class RequestProcessor implements Runnable {

    private final RequestQueue requestQueue;
    private final BrokerService brokerService;

    public RequestProcessor(RequestQueue requestQueue,BrokerService brokerService) {
        this.requestQueue = requestQueue;
        this.brokerService = brokerService;
    }

    @Override
    public void run() {

        while (true) {
            try {
               BrokerRequest request = requestQueue.take();
               System.out.println("[" + Thread.currentThread().getName() + "] Took request from queue");
               processRequest(request);
               System.out.println("[" + Thread.currentThread().getName() + "] Finished processing");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                e.printStackTrace();
            }
        }
    }

   private void processRequest(BrokerRequest brokerRequest) {
        Socket clientSocket = brokerRequest.getSocket();
        String request = brokerRequest.getRequest();
        System.out.println("[" + Thread.currentThread().getName() + "] Processing: " + request);
        try {
            String[] parts = request.split("\\|", 4);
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

                OutputStream outputStream = clientSocket.getOutputStream();
                outputStream.write("ACK\n".getBytes());
                outputStream.flush();

            }
            else if (command.equalsIgnoreCase("FETCH")) {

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

            }
            else {
                OutputStream outputStream = clientSocket.getOutputStream();
                outputStream.write("Unknown Command\n".getBytes());
                outputStream.flush();
            }

        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            try {
                clientSocket.close();
            } catch (IOException ignored) {
            }
        }
    }

}