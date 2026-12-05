package merak.api;

/** Revision 0 is an absent entry; stored data contains only frozen named JSON values. */
public record TaskStateSnapshot(long revision, Values data) {
    public TaskStateSnapshot {
        if (revision < 0) throw new IllegalArgumentException("Invalid task state revision");
        data = merak.internal.JsonConfiguration.freeze(data);
        if (revision == 0 && data.size() != 0)
            throw new IllegalArgumentException("Absent task state must be empty");
    }

    public static TaskStateSnapshot absent() {
        return new TaskStateSnapshot(0, Values.empty());
    }
}
