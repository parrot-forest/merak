package merak.runtime.spi;

import merak.runtime.RuntimeConfiguration;
import merak.runtime.control.ControlCapacity;

/** 正式协调Provider；构造及descriptor读取不得创建执行资源或触发外部业务。 */
public interface RuntimeBackendProvider {
    int SPI_VERSION = 2;

    RuntimeBackendDescriptor descriptor();

    <T> CellSystem<T> start(
            CellFactory<T> factory,
            String name,
            RuntimeConfiguration configuration,
            ControlCapacity controlCapacity);
}
