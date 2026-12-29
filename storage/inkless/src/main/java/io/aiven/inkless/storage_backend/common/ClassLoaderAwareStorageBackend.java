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
package io.aiven.inkless.storage_backend.common;

import org.apache.kafka.common.metrics.Metrics;

import java.io.IOException;
import java.io.InputStream;
import java.net.URLClassLoader;
import java.nio.channels.ReadableByteChannel;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import io.aiven.inkless.common.ByteRange;
import io.aiven.inkless.common.ObjectKey;

/**
 * Wraps a {@link StorageBackend} loaded in an isolated plugin classloader and sets the thread
 * context classloader around every backend call.
 */
public final class ClassLoaderAwareStorageBackend extends StorageBackend {

    @FunctionalInterface
    private interface Action<T, E extends Exception> {
        T execute() throws E;
    }

    private final StorageBackend delegate;
    private final URLClassLoader classLoader;

    public ClassLoaderAwareStorageBackend(
        final Metrics metrics,
        final StorageBackend delegate,
        final URLClassLoader classLoader
    ) {
        super(metrics);
        this.delegate = Objects.requireNonNull(delegate, "delegate must not be null");
        this.classLoader = Objects.requireNonNull(classLoader, "classLoader must not be null");
    }

    @Override
    public void configure(final Map<String, ?> configs) {
        withClassLoader(() -> {
            delegate.configure(configs);
            return null;
        });
    }

    @Override
    public void upload(final ObjectKey key, final InputStream inputStream, final long length)
        throws StorageBackendException {
        withClassLoader(() -> {
            delegate.upload(key, inputStream, length);
            return null;
        });
    }

    @Override
    public ReadableByteChannel fetch(final ObjectKey key, final ByteRange range)
        throws StorageBackendException, IOException {
        final ClassLoader original = Thread.currentThread().getContextClassLoader();
        Thread.currentThread().setContextClassLoader(classLoader);
        try {
            return delegate.fetch(key, range);
        } finally {
            Thread.currentThread().setContextClassLoader(original);
        }
    }

    @Override
    public void delete(final ObjectKey key) throws StorageBackendException {
        withClassLoader(() -> {
            delegate.delete(key);
            return null;
        });
    }

    @Override
    public Set<ObjectKey> delete(final Set<ObjectKey> keys) throws StorageBackendException {
        return withClassLoader(() -> delegate.delete(keys));
    }

    @Override
    public void close() throws IOException {
        try {
            withClassLoader(() -> {
                delegate.close();
                return null;
            });
        } finally {
            classLoader.close();
        }
    }

    private <T, E extends Exception> T withClassLoader(final Action<T, E> action) throws E {
        final ClassLoader original = Thread.currentThread().getContextClassLoader();
        Thread.currentThread().setContextClassLoader(classLoader);
        try {
            return action.execute();
        } finally {
            Thread.currentThread().setContextClassLoader(original);
        }
    }
}
