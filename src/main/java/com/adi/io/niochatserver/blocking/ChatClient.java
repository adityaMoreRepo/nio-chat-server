package com.adi.io.niochatserver.blocking;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Socket;
import java.util.Scanner;

public class ChatClient {
    // localhost
    private static final String SERVER_ADDRESS = "127.0.0.1";
    private static final int SERVER_PORT = 8080;

    public static void main(String[] args) {
        // Open a connection to the server
        try (Socket socket = new Socket(SERVER_ADDRESS, SERVER_PORT)) {
            System.out.println("✅ Connected to the chat server at " + SERVER_ADDRESS + ":" + SERVER_PORT);

            // 1. We need a separate thread just to LISTEN for messages from the server.
            // If we don't do this, reading from the server would block us from typing!
            Thread readThread = new Thread(() -> {
                try {
                    BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
                    String serverMessage;
                    
                    // 🛑 BLOCKS here waiting for the server to send something
                    while ((serverMessage = in.readLine()) != null) {
                        System.out.println(">> " + serverMessage);
                    }
                } catch (IOException e) {
                    System.out.println("Server disconnected.");
                }
            });
            readThread.start();

            // 2. The main thread will be used to READ user input from the console and SEND it.
            PrintWriter out = new PrintWriter(socket.getOutputStream(), true);
            Scanner scanner = new Scanner(System.in);
            
            System.out.println("Type your messages below (type 'exit' to quit):");
            while (scanner.hasNextLine()) {
                String message = scanner.nextLine();
                if ("exit".equalsIgnoreCase(message)) {
                    break;
                }
                out.println(message); // Send to server
            }
            
        } catch (IOException e) {
            System.err.println("❌ Could not connect to the server: " + e.getMessage());
        }
    }
}
