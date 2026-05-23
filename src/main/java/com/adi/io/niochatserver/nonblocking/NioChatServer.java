package com.adi.io.niochatserver.nonblocking;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.Iterator;
import java.util.Set;

public class NioChatServer {
    private static final int PORT = 8080;

    public static void main(String[] args) throws IOException {
        // 1. Open the "Watcher" (Selector)
        Selector selector = Selector.open();

        // 2. Open the Server Channel (This replaces ServerSocket)
        ServerSocketChannel serverSocketChannel = ServerSocketChannel.open();

        // 3. Bind it to port 8080
        serverSocketChannel.bind(new InetSocketAddress(PORT));

        // 4. CRITICAL STEP: Make it NON-BLOCKING!
        serverSocketChannel.configureBlocking(false);

        // 5. Register the Server Channel with the Selector.
        // We are telling the Selector: "Wake me up when someone tries to CONNECT
        // (ACCEPT)"
        serverSocketChannel.register(selector, SelectionKey.OP_ACCEPT);

        System.out.println("🚀 NIO Server started on port " + PORT);

        // Next step will be our Event Loop...

        // The Event Loop
        while (true) {
            // 1. Ask the OS (kqueue/epoll): "Are any of my registered sockets ready?"
            // 🛑 This blocks! But it is blocking on ONE thread for ALL clients, not
            // 1-thread-per-client.
            selector.select();

            // 2. Get the list of "keys" (events) that are ready
            Set<SelectionKey> selectedKeys = selector.selectedKeys();
            Iterator<SelectionKey> keyIterator = selectedKeys.iterator();

            while (keyIterator.hasNext()) {
                SelectionKey key = keyIterator.next();

                // 3. CRITICAL: Remove the key from the iterator!
                // If we don't, the selector will think we haven't handled it and give it to us
                // again next loop.
                keyIterator.remove();

                // 4. Check what kind of event happened
                if (key.isAcceptable()) {
                    // A new client is trying to connect to port 8080!
                    handleAccept(serverSocketChannel, selector);
                } else if (key.isReadable()) {
                    // An existing client sent some data!
                    handleRead(key);
                }
            }
        }
    }

    private static void handleAccept(ServerSocketChannel serverChannel, Selector selector) throws IOException {
        // 1. Accept the connection!
        // Because the selector told us a connection is ready, this accept() call
        // returns INSTANTLY.
        SocketChannel clientChannel = serverChannel.accept();
        // let's run a quick experiment to prove that it is actually running on a single
        // thread.
        System.out.println("[" + Thread.currentThread().getName() + "] ✅ Accepted connection from: "
                + clientChannel.getRemoteAddress());

        // 2. CRITICAL: Make the new client socket non-blocking too!
        clientChannel.configureBlocking(false);

        // 3. Register this client channel with our selector for READ events.
        // We are telling the Selector: "Wake me up when THIS specific client sends us
        // text"
        clientChannel.register(selector, SelectionKey.OP_READ);

        System.out.println("✅ Accepted connection from: " + clientChannel.getRemoteAddress());
    }

    private static void handleRead(SelectionKey key) throws IOException {
        // 1. Get the channel that has data ready to read
        SocketChannel clientChannel = (SocketChannel) key.channel();

        // 2. Allocate a buffer to hold the incoming bytes (1KB)
        ByteBuffer buffer = ByteBuffer.allocate(1024);

        // 3. Read from the channel INTO the buffer
        int bytesRead = clientChannel.read(buffer);

        // 4. Check if the client disconnected
        if (bytesRead == -1) {
            System.out.println("👋 Client disconnected: " + clientChannel.getRemoteAddress());
            key.cancel(); // Tell Selector to stop watching this key
            clientChannel.close(); // Close the socket
            return;
        }

        if (bytesRead > 0) {
            // 5. Flip the buffer to prepare it for reading
            buffer.flip();

            // 6. Convert bytes in buffer to a String
            byte[] data = new byte[buffer.remaining()];
            buffer.get(data);
            String message = new String(data).trim();

            System.out.println("[" + Thread.currentThread().getName() + "] Received from "
                    + clientChannel.getRemoteAddress() + ": " + message);

            // Get the selector from the key
            Selector selector = key.selector();

            // 7. Broadcast the message to all other connected clients
            broadcastMessage(selector, clientChannel, message);
        }
    }

    private static void broadcastMessage(Selector selector, SocketChannel senderChannel, String message) {
        // Create a buffer from the string message, adding a newline for readability
        ByteBuffer buffer = ByteBuffer.wrap((message + "\n").getBytes());

        // Loop through all channels registered with this selector
        for (SelectionKey key : selector.keys()) {
            // Check if the channel is open and is a client socket (SocketChannel)
            if (key.isValid() && key.channel() instanceof SocketChannel targetChannel) {

                // Do not send the message back to the sender
                if (targetChannel != senderChannel) {
                    try {
                        // Rewind the buffer's pointers so we can read it from the start again for the
                        // next client
                        buffer.rewind();

                        // Write to the channel (sends the bytes over the network)
                        targetChannel.write(buffer);
                    } catch (IOException e) {
                        System.err.println("Error writing to client: " + e.getMessage());
                        // If writing fails, close the connection
                        try {
                            targetChannel.close();
                            key.cancel();
                        } catch (IOException ex) {
                            ex.printStackTrace();
                        }
                    }
                }
            }
        }
    }
}