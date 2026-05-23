package com.adi.io.niochatserver.blocking;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public class BlockingChatServer {
    private static final int PORT = 8080;
    
    // A thread-safe set to hold the PrintWriter for all connected clients.
    // We use this to broadcast messages to everyone.
    private static final Set<PrintWriter> clientWriters = ConcurrentHashMap.newKeySet();

    public static void main(String[] args) throws IOException {
        System.out.println("🚀 Starting Blocking Chat Server on port " + PORT + "...");
        
        // ServerSocket listens for incoming connections
        try (ServerSocket serverSocket = new ServerSocket(PORT)) {
            while (true) {
                // 🛑 BLOCKS here until a new client connects!
                Socket clientSocket = serverSocket.accept();
                System.out.println("✅ New client connected: " + clientSocket.getRemoteSocketAddress());
                
                // ⚠️ THE PROBLEM: We must spawn a new Thread for EVERY single client!
                // If 10,000 clients connect, we create 10,000 threads. This will crash the server.
                new Thread(new ClientHandler(clientSocket)).start();
            }
        }
    }

    // Handles the connection for a single client
    private static class ClientHandler implements Runnable {
        private final Socket socket;
        private PrintWriter out;
        private BufferedReader in;

        public ClientHandler(Socket socket) {
            this.socket = socket;
        }

        @Override
        public void run() {
            try {
                // 💡 The Decorator Pattern in Action:
                // Raw bytes (InputStream) -> Characters (InputStreamReader) -> Buffered text (BufferedReader)
                in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
                
                // true = autoflush, meaning it sends the message immediately without waiting for the buffer to fill
                out = new PrintWriter(socket.getOutputStream(), true);
                
                // Register this client
                clientWriters.add(out);

                String message;
                
                // 🛑 BLOCKS here waiting for the client to send a line of text!
                // While waiting, this entire Thread does absolutely nothing.
                while ((message = in.readLine()) != null) {
                    System.out.println("Received: " + message);
                    broadcastMessage(socket.getPort() + ": " + message);
                }
            } catch (IOException e) {
                System.err.println("❌ Client error: " + e.getMessage());
            } finally {
                // Cleanup on disconnect
                if (out != null) {
                    clientWriters.remove(out);
                }
                try {
                    socket.close();
                } catch (IOException e) {
                    e.printStackTrace();
                }
                System.out.println("👋 Client disconnected.");
            }
        }

        private void broadcastMessage(String message) {
            for (PrintWriter writer : clientWriters) {
                // We broadcast the message to everyone EXCEPT the sender
                if (writer != out) {
                    writer.println(message);
                }
            }
        }
    }
}
