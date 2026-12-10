package merak.internal;

import merak.runtime.BackendId;
import merak.runtime.RuntimeConfiguration;
import merak.runtime.spi.CellCapability;
import merak.runtime.spi.RuntimeBackendProvider;

import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Map;
import java.util.Objects;
import java.util.ServiceLoader;

/** 只发现并校验Provider；所有装配错误均在共享服务及存储初始化前拒绝。 */
final class RuntimeBackends {
    private RuntimeBackends() {}

    static Map<BackendId, RuntimeBackendProvider> resolve(RuntimeConfiguration configuration) {
        Objects.requireNonNull(configuration, "configuration");
        Map<BackendId, RuntimeBackendProvider> providers = new EnumMap<>(BackendId.class);
        for (RuntimeBackendProvider provider : ServiceLoader.load(RuntimeBackendProvider.class)) {
            var descriptor = Objects.requireNonNull(provider.descriptor(), "backendDescriptor");
            BackendId id = descriptor.id();
            if (!configuration.allowedBackends().contains(id)) {
                continue;
            }
            if (descriptor.spiVersion() != RuntimeBackendProvider.SPI_VERSION) {
                throw new IllegalStateException("Unsupported runtime SPI version: " + id);
            }
            if (descriptor.minimumJavaFeature() > Runtime.version().feature()) {
                throw new IllegalStateException(
                        "Runtime backend requires Java "
                                + descriptor.minimumJavaFeature()
                                + ": "
                                + id);
            }
            var missing = EnumSet.allOf(CellCapability.class);
            missing.removeAll(descriptor.capabilities());
            if (!missing.isEmpty()) {
                throw new IllegalStateException(
                        "Runtime backend lacks required capabilities: " + id + " " + missing);
            }
            if (providers.putIfAbsent(id, provider) != null) {
                throw new IllegalStateException("Duplicate runtime backend: " + id);
            }
        }
        for (var required : configuration.allowedBackends()) {
            if (!providers.containsKey(required)) {
                throw new IllegalStateException("Runtime backend is not installed: " + required);
            }
        }
        return java.util.Collections.unmodifiableMap(new EnumMap<>(providers));
    }
}
