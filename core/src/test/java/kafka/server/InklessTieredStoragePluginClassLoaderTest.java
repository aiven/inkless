/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package kafka.server;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Verifies that the broker's runtime classpath isolates Inkless's AWS SDK so that
 * {@code tiered-storage-for-apache-kafka} with S3 storage initializes cleanly when loaded
 * via {@code ChildFirstClassLoader}, while Inkless's own {@code S3Storage} continues to work.
 */
public class InklessTieredStoragePluginClassLoaderTest {

    private static final String BROKER_CLASSPATH_PROP = "inkless.broker.runtime.classpath";
    private static final String PLUGIN_CLASSPATH_PROP = "inkless.tiered.storage.plugin.classpath";
    private static final String INKLESS_S3_PLUGIN_CLASSPATH_PROP = "inkless.storage.s3.plugin.classpath";
    private static final String CHILD_FIRST_CLASS_LOADER =
        "org.apache.kafka.common.utils.internals.ChildFirstClassLoader";
    private static final String REMOTE_STORAGE_MANAGER_INTERFACE =
        "org.apache.kafka.server.log.remote.storage.RemoteStorageManager";
    private static final String CLASS_LOADER_AWARE_RSM =
        "org.apache.kafka.server.log.remote.storage.ClassLoaderAwareRemoteStorageManager";
    private static final String AIVEN_RSM =
        "io.aiven.kafka.tieredstorage.RemoteStorageManager";
    private static final String INKLESS_CONFIG =
        "io.aiven.inkless.config.InklessConfig";
    private static final String INKLESS_S3_STORAGE =
        "io.aiven.inkless.storage_backend.s3.S3Storage";
    private static final String KAFKA_METRICS =
        "org.apache.kafka.common.metrics.Metrics";

    @Test
    public void testS3TieredStoragePluginInitializesWithBrokerRuntimeClasspath(@TempDir Path tempDir) throws Throwable {
        String pluginClasspath = requireSystemProperty(PLUGIN_CLASSPATH_PROP);
        Path chunkCacheDir = Files.createDirectories(tempDir.resolve("chunk-cache"));

        try (URLClassLoader brokerClassLoader = createBrokerClassLoader()) {
            Class<?> childFirstClassLoaderClass = brokerClassLoader.loadClass(CHILD_FIRST_CLASS_LOADER);
            Constructor<?> childFirstCtor =
                childFirstClassLoaderClass.getConstructor(String.class, ClassLoader.class);

            try (URLClassLoader pluginClassLoader =
                     (URLClassLoader) childFirstCtor.newInstance(pluginClasspath, brokerClassLoader)) {
                Object delegate = pluginClassLoader.loadClass(AIVEN_RSM)
                    .getDeclaredConstructor()
                    .newInstance();

                Class<?> rsmInterface = brokerClassLoader.loadClass(REMOTE_STORAGE_MANAGER_INTERFACE);
                Class<?> wrapperClass = brokerClassLoader.loadClass(CLASS_LOADER_AWARE_RSM);
                Object rsm = wrapperClass
                    .getConstructor(rsmInterface, ClassLoader.class)
                    .newInstance(delegate, pluginClassLoader);

                Map<String, Object> rsmProps = new HashMap<>();
                rsmProps.put("chunk.size", 1048576);
                rsmProps.put("fetch.chunk.cache.class", "io.aiven.kafka.tieredstorage.fetch.cache.DiskChunkCache");
                rsmProps.put("fetch.chunk.cache.path", chunkCacheDir.toString());
                rsmProps.put("fetch.chunk.cache.size", "10485760");
                rsmProps.put("storage.backend.class", "io.aiven.kafka.tieredstorage.storage.s3.S3Storage");
                rsmProps.put("storage.s3.bucket.name", "test-bucket");
                rsmProps.put("storage.s3.region", "us-east-1");
                rsmProps.put("storage.s3.endpoint.url", "http://localhost:1");
                rsmProps.put("storage.s3.path.style.access.enabled", "true");
                rsmProps.put("storage.aws.access.key.id", "test-access-key");
                rsmProps.put("storage.aws.secret.access.key", "test-secret-key");

                Method configure = wrapperClass.getMethod("configure", Map.class);
                Method close = wrapperClass.getMethod("close");
                try {
                    invokeUnwrapping(configure, rsm, rsmProps);
                } finally {
                    invokeUnwrapping(close, rsm);
                }
            }
        }
    }

    @Test
    public void testInklessS3StorageInitializesOnBrokerRuntimeClasspath() throws Throwable {
        String s3PluginClasspath = requireSystemProperty(INKLESS_S3_PLUGIN_CLASSPATH_PROP);

        try (URLClassLoader brokerClassLoader = createBrokerClassLoader()) {
            ClassLoader previous = Thread.currentThread().getContextClassLoader();
            Thread.currentThread().setContextClassLoader(brokerClassLoader);
            try {
                Class<?> metricsClass = brokerClassLoader.loadClass(KAFKA_METRICS);
                Object metrics = metricsClass.getDeclaredConstructor().newInstance();
                Class<?> inklessConfigClass = brokerClassLoader.loadClass(INKLESS_CONFIG);

                Map<String, Object> props = new HashMap<>();
                props.put("storage.backend.class", INKLESS_S3_STORAGE);
                props.put("storage.backend.class.path", s3PluginClasspath);
                props.put("storage.s3.bucket.name", "test-bucket");
                props.put("storage.s3.region", "us-east-1");
                props.put("storage.s3.endpoint.url", "http://localhost:1");
                props.put("storage.s3.path.style.access.enabled", "true");
                props.put(
                    "storage.aws.credentials.provider.class",
                    "software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider"
                );

                Object inklessConfig = inklessConfigClass.getConstructor(Map.class).newInstance(props);
                Method storageMethod = inklessConfigClass.getMethod("storage", metricsClass, String.class);
                Method closeMetrics = metricsClass.getMethod("close");

                Object storage = invokeUnwrapping(storageMethod, inklessConfig, metrics, null);
                Method closeStorage = storage.getClass().getMethod("close");
                try {
                    assertNotNull(storage);
                } finally {
                    invokeUnwrapping(closeStorage, storage);
                    invokeUnwrapping(closeMetrics, metrics);
                }
            } finally {
                Thread.currentThread().setContextClassLoader(previous);
            }
        }
    }

    @Test
    public void testBrokerRuntimeClasspathExposesNoUnshadedAwsSdk() throws Exception {
        try (URLClassLoader brokerClassLoader = createBrokerClassLoader()) {
            assertNull(
                brokerClassLoader.getResource("META-INF/services/software.amazon.awssdk.http.SdkHttpService"),
                "Broker runtime classpath must not expose unshaded AWS SDK service files"
            );
            assertThrows(
                ClassNotFoundException.class,
                () -> brokerClassLoader.loadClass("software.amazon.awssdk.http.SdkHttpService"),
                "Broker runtime classpath must not expose unshaded AWS SDK classes"
            );
        }
    }

    private static URLClassLoader createBrokerClassLoader() throws Exception {
        String brokerClasspath = requireSystemProperty(BROKER_CLASSPATH_PROP);
        // Uses the platform classloader as parent so test-only dependencies on the JUnit
        // classpath can't alter what the broker exposes at runtime.
        return new URLClassLoader(toUrls(brokerClasspath), ClassLoader.getPlatformClassLoader());
    }

    private static String requireSystemProperty(String key) {
        String value = System.getProperty(key);
        assertNotNull(value, key + " system property must be set");
        assertFalse(value.isBlank(), key + " must not be blank");
        return value;
    }

    private static Object invokeUnwrapping(Method method, Object target, Object... args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

    private static URL[] toUrls(String classpath) throws Exception {
        List<URL> urls = new ArrayList<>();
        for (String entry : classpath.split(File.pathSeparator)) {
            if (!entry.isBlank()) {
                File file = new File(entry);
                if (file.exists()) {
                    urls.add(file.getCanonicalFile().toURI().toURL());
                }
            }
        }
        return urls.toArray(new URL[0]);
    }
}
