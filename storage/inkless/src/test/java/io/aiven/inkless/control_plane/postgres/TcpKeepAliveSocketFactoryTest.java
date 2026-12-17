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

import com.zaxxer.hikari.HikariConfig;

import org.junit.jupiter.api.Test;
import org.postgresql.core.SocketFactoryFactory;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.StandardSocketOptions;
import java.util.Map;
import java.util.Properties;

import jdk.net.ExtendedSocketOptions;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

class TcpKeepAliveSocketFactoryTest {
    private final TcpKeepAliveSocketFactory factory = new TcpKeepAliveSocketFactory();

    @Test
    void createsUnconnectedSocketWithKeepAliveTiming() throws IOException {
        try (Socket socket = factory.createSocket()) {
            assertThat(socket.isConnected()).isFalse();
            assertKeepAliveTiming(socket);
        }
    }

    @Test
    void keepAliveTimingSurvivesConnecting() throws IOException {
        try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
             Socket socket = factory.createSocket(InetAddress.getLoopbackAddress(), server.getLocalPort())) {
            assertThat(socket.isConnected()).isTrue();
            assertKeepAliveTiming(socket);
        }
    }

    @Test
    void pgjdbcInstantiatesFactoryByName() throws Exception {
        final Properties properties = new Properties();
        properties.setProperty("socketFactory", TcpKeepAliveSocketFactory.class.getName());

        assertThat(SocketFactoryFactory.getSocketFactory(properties)).isInstanceOf(TcpKeepAliveSocketFactory.class);
    }

    @Test
    void poolConnectionsUseFactory() {
        final HikariConfig config = PostgresControlPlane.dataSourceConfig("test", new PostgresControlPlaneConfig(Map.of(
            "connection.string", "jdbc:postgresql://127.0.0.1:5432/inkless",
            "username", "username")));

        assertThat(config.getDataSourceProperties())
            .containsEntry("tcpKeepAlive", "true")
            .containsEntry("socketFactory", TcpKeepAliveSocketFactory.class.getName());
    }

    private static void assertKeepAliveTiming(final Socket socket) throws IOException {
        assertThat(socket.getOption(StandardSocketOptions.SO_KEEPALIVE)).isTrue();
        assumeTrue(socket.supportedOptions().contains(ExtendedSocketOptions.TCP_KEEPIDLE),
            "platform doesn't support TCP keepalive timing options");
        assertThat(socket.getOption(ExtendedSocketOptions.TCP_KEEPIDLE))
            .isEqualTo(TcpKeepAliveSocketFactory.KEEPALIVE_IDLE_SECONDS);
        assertThat(socket.getOption(ExtendedSocketOptions.TCP_KEEPINTERVAL))
            .isEqualTo(TcpKeepAliveSocketFactory.KEEPALIVE_INTERVAL_SECONDS);
        assertThat(socket.getOption(ExtendedSocketOptions.TCP_KEEPCOUNT))
            .isEqualTo(TcpKeepAliveSocketFactory.KEEPALIVE_COUNT);
    }
}
