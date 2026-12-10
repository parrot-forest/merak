package merak.runtime.spi;

import merak.runtime.ExecutionMode;
import merak.runtime.ExecutionProfile;

/** 可选执行资源工厂；发现和能力读取不得创建线程或加载高版本实现。 */
public interface TaskDispatcherProvider {
    int SPI_VERSION = 1;

    record Descriptor(int spiVersion, ExecutionMode mode, int minimumJavaFeature) {
        public Descriptor {
            java.util.Objects.requireNonNull(mode, "mode");
            if (spiVersion < 1 || minimumJavaFeature < 17) {
                throw new IllegalArgumentException("Invalid task dispatcher descriptor");
            }
        }
    }

    Descriptor descriptor();

    TaskDispatcher create(ExecutionProfile profile, String threadName);
}
