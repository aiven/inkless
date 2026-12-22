/*
 * Inkless
 * Copyright (C) 2024 - 2026 Aiven OY
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */
package io.aiven.inkless.control_plane.postgres;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Minimal TCP proxy bound to an ephemeral local port. Tests stop and restart it on the same
 * port to simulate a PostgreSQL outage and recovery against Testcontainers.
 */
final class LocalTcpProxy implements Closeable {
    private final String targetHost;
    private final int targetPort;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final List<Socket> activeSockets = new CopyOnWriteArrayList<>();
    private int listenPort;
    private ServerSocket serverSocket;
    private Thread acceptThread;

    LocalTcpProxy(final String targetHost, final int targetPort) {
        this.targetHost = targetHost;
        this.targetPort = targetPort;
    }

    int port() {
        return listenPort;
    }

    synchronized void start() throws IOException {
        if (running.get()) {
            return;
        }
        serverSocket = new ServerSocket(listenPort, 50, InetAddress.getLoopbackAddress());
        serverSocket.setReuseAddress(true);
        listenPort = serverSocket.getLocalPort();
        running.set(true);
        acceptThread = new Thread(this::acceptLoop, "test-pg-proxy-accept-" + listenPort);
        acceptThread.setDaemon(true);
        acceptThread.start();
    }

    synchronized void stop() throws IOException {
        running.set(false);
        if (serverSocket != null) {
            serverSocket.close();
            serverSocket = null;
        }
        for (final Socket socket : activeSockets) {
            closeQuietly(socket);
        }
        activeSockets.clear();
        if (acceptThread != null) {
            try {
                acceptThread.join(2_000L);
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            acceptThread = null;
        }
    }

    private void acceptLoop() {
        final ServerSocket listener = serverSocket;
        while (running.get() && listener != null && !listener.isClosed()) {
            try {
                final Socket client = listener.accept();
                final Socket upstream = new Socket(targetHost, targetPort);
                activeSockets.add(client);
                activeSockets.add(upstream);
                startPipe(client, upstream);
                startPipe(upstream, client);
            } catch (final IOException ignored) {
                if (!running.get()) {
                    return;
                }
            }
        }
    }

    private void startPipe(final Socket from, final Socket to) {
        final Thread pipe = new Thread(() -> {
            try (InputStream in = from.getInputStream(); OutputStream out = to.getOutputStream()) {
                final byte[] buffer = new byte[8192];
                int read;
                while ((read = in.read(buffer)) != -1) {
                    out.write(buffer, 0, read);
                    out.flush();
                }
            } catch (final IOException ignored) {
                // Expected when either side closes or proxy stops.
            } finally {
                closeQuietly(from);
                closeQuietly(to);
                activeSockets.remove(from);
                activeSockets.remove(to);
            }
        }, "test-pg-proxy-pipe");
        pipe.setDaemon(true);
        pipe.start();
    }

    private static void closeQuietly(final Socket socket) {
        try {
            socket.close();
        } catch (final IOException ignored) {
            // Ignore close errors during simulated outage.
        }
    }

    @Override
    public void close() throws IOException {
        stop();
    }
}
