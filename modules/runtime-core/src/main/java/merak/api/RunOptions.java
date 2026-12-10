package merak.api;

import java.util.Objects;
import java.util.Optional;
import merak.runtime.BackendSelection;

/** 单次提交的不可变选项；未指定的后端使用引擎默认值。 */
public final class RunOptions {
    private static final RunOptions DEFAULTS = new RunOptions(null, null, null);

    private final BackendSelection backend;
    private final RunObserver observer;
    private final String executionProfile;

    private RunOptions(BackendSelection backend, RunObserver observer, String executionProfile) {
        this.backend = backend;
        this.observer = observer;
        this.executionProfile = executionProfile;
    }

    public static RunOptions defaults() {
        return DEFAULTS;
    }

    public static Builder builder() {
        return new Builder();
    }

    public Optional<BackendSelection> backend() {
        return Optional.ofNullable(backend);
    }

    public Optional<String> executionProfile() {
        return Optional.ofNullable(executionProfile);
    }

    public Optional<RunObserver> observer() {
        return Optional.ofNullable(observer);
    }

    public static final class Builder {
        private BackendSelection backend;
        private RunObserver observer;
        private String executionProfile;

        private Builder() {}

        public Builder backend(BackendSelection backend) {
            this.backend = Objects.requireNonNull(backend, "backend");
            return this;
        }

        public Builder observer(RunObserver observer) {
            this.observer = Objects.requireNonNull(observer, "observer");
            return this;
        }

        public Builder executionProfile(String id) {
            merak.runtime.ExecutionProfile.validateId(id);
            executionProfile = id;
            return this;
        }

        public RunOptions build() {
            return new RunOptions(backend, observer, executionProfile);
        }
    }
}
