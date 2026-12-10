package merak.runtime.spi;

import merak.runtime.BackendId;

import java.util.Objects;
import java.util.Set;

/** 不可变Provider声明；启动前校验，声明本身不能代替后端一致性测试。 */
public record RuntimeBackendDescriptor(
        BackendId id, int spiVersion, int minimumJavaFeature, Set<CellCapability> capabilities) {
    public RuntimeBackendDescriptor {
        Objects.requireNonNull(id, "id");
        if (spiVersion < 1 || minimumJavaFeature < 1) {
            throw new IllegalArgumentException("Backend versions must be positive");
        }
        capabilities = Set.copyOf(Objects.requireNonNull(capabilities, "capabilities"));
    }
}
