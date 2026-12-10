package merak.internal;

import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.runtime.BackendId;
import merak.runtime.RuntimeConfiguration;
import merak.runtime.spi.CellFactory;
import merak.runtime.spi.CellSystem;
import merak.runtime.spi.RuntimeBackendProvider;
import merak.runtime.spi.RuntimeBackendDescriptor;
import merak.runtime.spi.CellCapability;
import merak.store.DurabilityOptions;
import merak.store.RunStore;
import merak.graph.GraphRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class RuntimeAssemblyTest {
    @TempDir Path directory;

    public static class DuplicateProvider implements RuntimeBackendProvider {
        static final AtomicInteger STARTS = new AtomicInteger();

        @Override
        public RuntimeBackendDescriptor descriptor() {
            return new RuntimeBackendDescriptor(
                    BackendId.AKKA, SPI_VERSION, 17, java.util.EnumSet.allOf(CellCapability.class));
        }

        @Override
        public <T> CellSystem<T> start(
                CellFactory<T> factory,
                String name,
                RuntimeConfiguration configuration,
                merak.runtime.control.ControlCapacity controlCapacity) {
            STARTS.incrementAndGet();
            throw new AssertionError("Invalid assembly must fail before a backend starts");
        }
    }

    public static class UnsupportedProvider extends DuplicateProvider {
        @Override
        public RuntimeBackendDescriptor descriptor() {
            return new RuntimeBackendDescriptor(
                    BackendId.AKKA, 100, 17, java.util.EnumSet.allOf(CellCapability.class));
        }
    }

    public static class DisallowedProvider extends UnsupportedProvider {
        @Override
        public RuntimeBackendDescriptor descriptor() {
            return new RuntimeBackendDescriptor(BackendId.EXECUTOR, 100, 100, Set.of());
        }
    }

    public static class FutureJavaProvider extends DuplicateProvider {
        @Override
        public RuntimeBackendDescriptor descriptor() {
            return new RuntimeBackendDescriptor(
                    BackendId.EXECUTOR,
                    SPI_VERSION,
                    Runtime.version().feature() + 1,
                    java.util.EnumSet.allOf(CellCapability.class));
        }
    }

    public static class MissingCapabilityProvider extends DuplicateProvider {
        @Override
        public RuntimeBackendDescriptor descriptor() {
            var capabilities = java.util.EnumSet.allOf(CellCapability.class);
            capabilities.remove(CellCapability.STRUCTURED_TERMINATION);
            return new RuntimeBackendDescriptor(BackendId.EXECUTOR, SPI_VERSION, 17, capabilities);
        }
    }

    public static class NullDescriptorProvider extends DuplicateProvider {
        @Override
        public RuntimeBackendDescriptor descriptor() {
            return null;
        }
    }

    @Test
    void invalidProviderCannotInitializeBorrowedStore() throws Exception {
        for (Class<? extends RuntimeBackendProvider> type :
                java.util.List.of(
                        DuplicateProvider.class,
                        UnsupportedProvider.class,
                        FutureJavaProvider.class,
                        MissingCapabilityProvider.class,
                        NullDescriptorProvider.class)) {
            try (URLClassLoader loader = providerLoader(type)) {
                RunStore store = mock(RunStore.class);
                var runtime =
                        new RuntimeConfiguration(
                                BackendId.AKKA,
                                Set.of(BackendId.AKKA, BackendId.EXECUTOR),
                                2,
                                32,
                                32,
                                8);
                var configuration =
                        MerakConfigurator.builder()
                                .runtime(runtime)
                                .durability(DurabilityOptions.using(store, new GraphRegistry()))
                                .build();
                withLoader(
                        loader,
                        () -> {
                            RuntimeException failure =
                                    assertThrows(
                                            RuntimeException.class,
                                            () -> MerakEngine.createAndStart(configuration));
                            if (type == FutureJavaProvider.class) {
                                assertTrue(failure.getMessage().contains("requires Java"));
                            } else if (type == MissingCapabilityProvider.class) {
                                assertTrue(failure.getMessage().contains("STRUCTURED_TERMINATION"));
                            } else if (type == NullDescriptorProvider.class) {
                                assertEquals("backendDescriptor", failure.getMessage());
                            }
                            verifyNoInteractions(store);
                            assertEquals(0, DuplicateProvider.STARTS.get());
                        });
            }
        }
    }

    @Test
    void invalidConfigurationIsRejectedBeforeProviderDiscovery() throws Exception {
        try (URLClassLoader loader = providerLoader(NullDescriptorProvider.class)) {
            withLoader(
                    loader,
                    () ->
                            assertThrows(
                                    IllegalArgumentException.class,
                                    () ->
                                            MerakEngine.createAndStart(
                                                    MerakConfigurator.builder()
                                                            .workerThreads(0)
                                                            .build())));
        }
    }

    @Test
    void duplicateProviderIdsFailBeforeAnyBackendStarts() throws Exception {
        try (URLClassLoader loader = providerLoader(DuplicateProvider.class)) {
            withLoader(
                    loader,
                    () -> {
                        var failure =
                                assertThrows(
                                        IllegalStateException.class,
                                        () -> MerakEngine.createAndStart());
                        assertTrue(failure.getMessage().contains("Duplicate runtime backend"));
                        assertEquals(0, DuplicateProvider.STARTS.get());
                    });
        }
    }

    @Test
    void unsupportedSpiVersionHasAnExplicitAssemblyError() throws Exception {
        try (URLClassLoader loader = providerLoader(UnsupportedProvider.class)) {
            withLoader(
                    loader,
                    () -> {
                        var failure =
                                assertThrows(
                                        IllegalStateException.class,
                                        () -> MerakEngine.createAndStart());
                        assertTrue(
                                failure.getMessage().contains("Unsupported runtime SPI version"));
                        assertEquals(0, DuplicateProvider.STARTS.get());
                    });
        }
    }

    @Test
    void disallowedBackendDoesNotChangeDefaultAssembly() throws Exception {
        try (URLClassLoader loader = providerLoader(DisallowedProvider.class)) {
            withLoader(
                    loader,
                    () -> {
                        try (var engine = MerakEngine.createAndStart()) {
                            assertEquals(
                                    BackendId.AKKA,
                                    engine.configuration().runtime().defaultBackend());
                            assertEquals(0, DuplicateProvider.STARTS.get());
                        }
                    });
        }
    }

    @Test
    void missingBackendFailsInsteadOfFallingBackToActor() {
        var runtime =
                new RuntimeConfiguration(
                        BackendId.EXECUTOR, Set.of(BackendId.EXECUTOR), 2, 32, 32, 8);
        RunStore store = mock(RunStore.class);
        var configuration =
                MerakConfigurator.builder()
                        .runtime(runtime)
                        .durability(DurabilityOptions.using(store, new GraphRegistry()))
                        .build();
        ClassLoader withoutProviders =
                new ClassLoader(getClass().getClassLoader()) {
                    @Override
                    public java.util.Enumeration<java.net.URL> getResources(String name)
                            throws java.io.IOException {
                        if (name.equals(
                                "META-INF/services/" + RuntimeBackendProvider.class.getName())) {
                            return java.util.Collections.emptyEnumeration();
                        }
                        return super.getResources(name);
                    }
                };
        withLoader(
                withoutProviders,
                () -> {
                    var failure =
                            assertThrows(
                                    IllegalStateException.class,
                                    () -> MerakEngine.createAndStart(configuration));
                    assertTrue(
                            failure.getMessage()
                                    .contains("Runtime backend is not installed: EXECUTOR"));
                    verifyNoInteractions(store);
                });
    }

    private URLClassLoader providerLoader(Class<? extends RuntimeBackendProvider> provider)
            throws Exception {
        Path services = directory.resolve("META-INF/services");
        Files.createDirectories(services);
        Files.writeString(
                services.resolve(RuntimeBackendProvider.class.getName()),
                provider.getName() + "\n");
        return new URLClassLoader(
                new java.net.URL[] {directory.toUri().toURL()}, getClass().getClassLoader());
    }

    private void withLoader(ClassLoader loader, Runnable action) {
        Thread thread = Thread.currentThread();
        ClassLoader previous = thread.getContextClassLoader();
        thread.setContextClassLoader(loader);
        try {
            action.run();
        } finally {
            thread.setContextClassLoader(previous);
        }
    }
}
