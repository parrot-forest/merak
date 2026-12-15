package merak.graph;

import merak.api.Task;
import merak.api.Values;

/**
 * Neutral SPI installed on {@link TaskRegistry} to compile nodes declared with
 * {@link NodePlacement.Mode#REMOTE} into remote-dispatching {@link Task} instances backed by
 * {@code merak-cluster-api} / {@code merak-cluster-parrot} / {@code merak-cluster-akka}.
 */
@FunctionalInterface
public interface RemoteNodeDispatcher {
    Task createRemoteTask(TaskDescriptor descriptor, NodePlacement placement, Values configuration);
}
