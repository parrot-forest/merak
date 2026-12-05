package merak.graph;

import merak.api.Task;
import merak.api.Values;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;

/** 注册解析时固定工厂、配置和合同；实际Task只在运行线程调用get时创建。 */
public final class TaskBinding implements Supplier<Task> {
    private final String type;
    private final TaskDescriptor descriptor;
    private final Values configuration;
    private final Function<Values, ? extends Task> factory;
    private final String configurationHash;
    private final FanOutDefinition composition;
    private final String compositionHash;

    TaskBinding(
            String type,
            TaskDescriptor descriptor,
            Values configuration,
            Function<Values, ? extends Task> factory) {
        this(type, descriptor, configuration, factory, null);
    }

    TaskBinding(
            String type,
            TaskDescriptor descriptor,
            Values configuration,
            Function<Values, ? extends Task> factory,
            FanOutDefinition composition) {
        this.type = type;
        this.descriptor = descriptor;
        this.configuration = configuration;
        this.factory = factory;
        this.composition = composition;
        compositionHash = composition == null ? "" : TaskComposition.hash(composition);
        configurationHash =
                descriptor == null
                        ? ""
                        : merak.internal.JsonConfiguration.fingerprint(configuration);
    }

    public String type() {
        return type;
    }

    public Optional<TaskDescriptor> descriptor() {
        return Optional.ofNullable(descriptor);
    }

    public Values configuration() {
        return configuration;
    }

    public String configurationHash() {
        return configurationHash;
    }

    public Optional<FanOutDefinition> composition() {
        return Optional.ofNullable(composition);
    }

    public String compositionHash() {
        return compositionHash;
    }

    public boolean resumesInFlight() {
        return factory instanceof ResumableTaskFactory;
    }

    public boolean recoversStop() {
        return factory instanceof StopRecoveryTaskFactory;
    }

    public boolean recoversExecutionStop() {
        return factory instanceof ExecutionStopRecoveryTaskFactory;
    }

    public boolean recoversStopping() {
        return factory instanceof StopRecoveryTaskFactory;
    }

    public void validateStopRecovery(merak.api.StopRecoveryRequest request) {
        if (!(factory instanceof StopRecoveryTaskFactory recovery))
            throw new IllegalStateException("Missing versioned stop recovery contract");
        if (request.execution().isPresent() && !recoversExecutionStop())
            throw new IllegalStateException("Missing execution stop recovery contract");
        recovery.validateStopRecovery(configuration, java.util.Objects.requireNonNull(request));
    }

    public java.util.concurrent.CompletionStage<merak.api.StopRecoveryStatus> recoverStop(
            merak.api.StopRecoveryContext context) throws Exception {
        if (!(factory instanceof StopRecoveryTaskFactory recovery))
            throw new IllegalStateException("Missing versioned stop recovery contract");
        if (context.request().execution().isPresent() && !recoversExecutionStop())
            throw new IllegalStateException("Missing execution stop recovery contract");
        return java.util.Objects.requireNonNull(
                recovery.recoverStop(configuration, context), "Stop recovery returned null");
    }

    public String stopRecoveryCategory() {
        if (!(factory instanceof StopRecoveryTaskFactory recovery))
            throw new IllegalStateException("Missing versioned stop recovery contract");
        var category = recovery.stopRecoveryCategory();
        merak.api.AsyncTask.validateOperationCategory(category);
        return category;
    }

    public boolean finalizesCheckpoint() {
        return factory instanceof FinalizingTaskFactory;
    }

    public java.util.Map<String, Values> finalizeCheckpoint(
            merak.api.TaskCheckpointView checkpoint, merak.api.RunState terminalState) {
        if (!terminalState.terminal())
            throw new IllegalArgumentException("Finalization requires a terminal state");
        return factory instanceof FinalizingTaskFactory finalizer
                ? finalizer.finalizeCheckpoint(configuration, checkpoint, terminalState)
                : java.util.Map.of();
    }

    public void validateCheckpoint(merak.api.TaskCheckpointView checkpoint) {
        java.util.Objects.requireNonNull(checkpoint);
        if (factory instanceof CheckpointTaskFactory validator)
            validator.validateCheckpoint(configuration, checkpoint);
    }

    @Override
    public Task get() {
        Task task = factory.apply(configuration);
        if (task == null) throw new merak.internal.NullTaskFactoryResult();
        return task;
    }

    @Override
    public String toString() {
        return "TaskBinding{type=" + type + ", versioned=" + (descriptor != null) + '}';
    }
}
