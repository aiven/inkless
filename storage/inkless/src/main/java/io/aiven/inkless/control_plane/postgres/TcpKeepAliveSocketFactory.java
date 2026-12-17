/*
 * Inkless
 * Copyright (C) 2024 - 2025 Aiven OY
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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketOption;
import java.net.StandardSocketOptions;
import java.util.concurrent.atomic.AtomicBoolean;

import javax.net.SocketFactory;

import jdk.net.ExtendedSocketOptions;

/**
 * Creates control-plane sockets that detect a silent peer within seconds instead of hours.
 *
 * <p>A database host that is replaced, rather than shut down, stops answering without closing its
 * connections. A commit waiting on such a connection blocks until {@code socket.timeout.ms}, and
 * it holds the single commit thread for that whole time. A live database answers keepalive probes
 * even while it holds a commit back for a synchronous standby, so short probe timing ends only the
 * wait on a peer that is gone.
 *
 * <p>pgjdbc instantiates this class by name through the {@code socketFactory} connection property,
 * calls {@link #createSocket()}, and connects the socket itself, so the options go on the
 * unconnected socket.
 */
public class TcpKeepAliveSocketFactory extends SocketFactory {
    private static final Logger LOGGER = LoggerFactory.getLogger(TcpKeepAliveSocketFactory.class);

    // A silent peer is declared dead about 25 s after the last traffic: 10 s idle, then three
    // unanswered probes 5 s apart.
    static final int KEEPALIVE_IDLE_SECONDS = 10;
    static final int KEEPALIVE_INTERVAL_SECONDS = 5;
    static final int KEEPALIVE_COUNT = 3;

    private static final AtomicBoolean UNSUPPORTED_WARNED = new AtomicBoolean();

    private final SocketFactory delegate = SocketFactory.getDefault();

    @Override
    public Socket createSocket() throws IOException {
        final Socket socket = delegate.createSocket();
        try {
            socket.setOption(StandardSocketOptions.SO_KEEPALIVE, true);
            setIfSupported(socket, ExtendedSocketOptions.TCP_KEEPIDLE, KEEPALIVE_IDLE_SECONDS);
            setIfSupported(socket, ExtendedSocketOptions.TCP_KEEPINTERVAL, KEEPALIVE_INTERVAL_SECONDS);
            setIfSupported(socket, ExtendedSocketOptions.TCP_KEEPCOUNT, KEEPALIVE_COUNT);
            return socket;
        } catch (final IOException | RuntimeException e) {
            closeSuppressing(socket, e);
            throw e;
        }
    }

    @Override
    public Socket createSocket(final String host, final int port) throws IOException {
        return connect(new InetSocketAddress(host, port), null);
    }

    @Override
    public Socket createSocket(final String host, final int port,
                               final InetAddress localHost, final int localPort) throws IOException {
        return connect(new InetSocketAddress(host, port), new InetSocketAddress(localHost, localPort));
    }

    @Override
    public Socket createSocket(final InetAddress host, final int port) throws IOException {
        return connect(new InetSocketAddress(host, port), null);
    }

    @Override
    public Socket createSocket(final InetAddress address, final int port,
                               final InetAddress localAddress, final int localPort) throws IOException {
        return connect(new InetSocketAddress(address, port), new InetSocketAddress(localAddress, localPort));
    }

    private Socket connect(final InetSocketAddress remote, final InetSocketAddress local) throws IOException {
        final Socket socket = createSocket();
        try {
            if (local != null) {
                socket.bind(local);
            }
            socket.connect(remote);
            return socket;
        } catch (final IOException | RuntimeException e) {
            closeSuppressing(socket, e);
            throw e;
        }
    }

    // Keeps the original failure as the thrown exception; a close error would otherwise replace it.
    private static void closeSuppressing(final Socket socket, final Throwable failure) {
        try {
            socket.close();
        } catch (final IOException closeException) {
            failure.addSuppressed(closeException);
        }
    }

    private static void setIfSupported(final Socket socket, final SocketOption<Integer> option,
                                       final int value) throws IOException {
        if (socket.supportedOptions().contains(option)) {
            socket.setOption(option, value);
        } else if (UNSUPPORTED_WARNED.compareAndSet(false, true)) {
            LOGGER.warn("This platform doesn't support {}; control-plane connections fall back to the "
                + "operating system's keepalive timing and may take hours to notice a vanished database host",
                option.name());
        }
    }
}
