package merak.api;

import java.util.Objects;

/** 异步任务的局部贡献快照；按流水线顺序合入当前output/result，不包含祖先贡献。 */
public record TaskOutcome(
        Values output,
        Values result,
        java.util.Optional<java.util.Set<String>> selectedBranches,
        java.util.Optional<FanOutRequest> fanOut,
        java.util.Optional<LoopRequest> loop,
        java.util.Optional<WaitRequest> waitForEvent,
        java.util.Optional<GraphEvolutionRequest> evolution) {
    public TaskOutcome(
            Values output,
            Values result,
            java.util.Optional<java.util.Set<String>> selectedBranches,
            java.util.Optional<FanOutRequest> fanOut,
            java.util.Optional<LoopRequest> loop,
            java.util.Optional<WaitRequest> waitForEvent) {
        this(
                output,
                result,
                selectedBranches,
                fanOut,
                loop,
                waitForEvent,
                java.util.Optional.empty());
    }

    public TaskOutcome(
            Values output,
            Values result,
            java.util.Optional<java.util.Set<String>> selectedBranches,
            java.util.Optional<FanOutRequest> fanOut,
            java.util.Optional<LoopRequest> loop) {
        this(output, result, selectedBranches, fanOut, loop, java.util.Optional.empty());
    }

    public TaskOutcome(
            Values output,
            Values result,
            java.util.Optional<java.util.Set<String>> selectedBranches,
            java.util.Optional<FanOutRequest> fanOut) {
        this(output, result, selectedBranches, fanOut, java.util.Optional.empty());
    }

    public TaskOutcome(Values output, Values result) {
        this(output, result, java.util.Optional.empty());
    }

    public TaskOutcome(
            Values output,
            Values result,
            java.util.Optional<java.util.Set<String>> selectedBranches) {
        this(output, result, selectedBranches, java.util.Optional.empty());
    }

    public TaskOutcome {
        Objects.requireNonNull(output, "output");
        Objects.requireNonNull(result, "result");
        selectedBranches =
                Objects.requireNonNull(selectedBranches, "selectedBranches")
                        .map(java.util.Set::copyOf);
        Objects.requireNonNull(fanOut, "fanOut");
        Objects.requireNonNull(loop, "loop");
        Objects.requireNonNull(waitForEvent, "waitForEvent");
        Objects.requireNonNull(evolution, "evolution");
        if (evolution.isPresent() && selectedBranches.isPresent())
            throw new IllegalArgumentException(
                    "Evolution cannot be combined with branch selection");
        if ((fanOut.isPresent() ? 1 : 0)
                        + (loop.isPresent() ? 1 : 0)
                        + (waitForEvent.isPresent() ? 1 : 0)
                        + (evolution.isPresent() ? 1 : 0)
                > 1)
            throw new IllegalArgumentException(
                    "Only one dynamic control action is allowed per attempt");
    }

    public static TaskOutcome routed(Values output, Values result, java.util.Set<String> branches) {
        return new TaskOutcome(output, result, java.util.Optional.of(branches));
    }

    public static TaskOutcome expanding(Values output, Values result, FanOutRequest request) {
        return new TaskOutcome(
                output, result, java.util.Optional.empty(), java.util.Optional.of(request));
    }

    public static TaskOutcome looping(Values output, Values result, LoopRequest request) {
        return new TaskOutcome(
                output,
                result,
                java.util.Optional.empty(),
                java.util.Optional.empty(),
                java.util.Optional.of(request));
    }

    public static TaskOutcome empty() {
        return new TaskOutcome(Values.empty(), Values.empty());
    }

    public static TaskOutcome waiting(Values output, Values result, WaitRequest request) {
        return new TaskOutcome(
                output,
                result,
                java.util.Optional.empty(),
                java.util.Optional.empty(),
                java.util.Optional.empty(),
                java.util.Optional.of(request));
    }

    public static TaskOutcome result(Values result) {
        return new TaskOutcome(Values.empty(), result);
    }

    public static TaskOutcome evolving(
            Values output, Values result, GraphEvolutionRequest request) {
        return new TaskOutcome(
                output,
                result,
                java.util.Optional.empty(),
                java.util.Optional.empty(),
                java.util.Optional.empty(),
                java.util.Optional.empty(),
                java.util.Optional.of(request));
    }
}
