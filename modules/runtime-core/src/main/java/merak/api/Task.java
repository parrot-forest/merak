package merak.api;

/** One synchronous unit of work. Use a factory to create mutable tasks separately for each run. */
@FunctionalInterface
public interface Task {
    void execute(MerakTaskContext context) throws Exception;

    default boolean preExecute(MerakTaskContext context) throws Exception {
        return true;
    }

    /** Runs after a successful preExecute, including when it returns false or execute fails. */
    default void postExecute(MerakTaskContext context) throws Exception {}
}
