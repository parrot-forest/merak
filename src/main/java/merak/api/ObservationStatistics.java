package merak.api;

/** 回调和结果视图的有界执行面；瞬时字段不是事务快照。 */
public record ObservationStatistics(Dispatch callbacks, Dispatch completions, Events observers) {
    public ObservationStatistics(Dispatch callbacks, Dispatch completions) {
        this(callbacks, completions, Events.empty());
    }

    /** Shared bounded-dispatcher load shape, also returned by storageStatistics(). */
    public record Dispatch(
            long accepted,
            long rejected,
            long completed,
            long failed,
            int reserved,
            int running,
            int queued) {
        public static Dispatch empty() {
            return new Dispatch(0, 0, 0, 0, 0, 0, 0);
        }
    }

    public record Events(
            long published,
            long historyDrops,
            long deliveryDrops,
            long failures,
            long rejected,
            int activeObservers,
            int running,
            int queued) {
        public static Events empty() {
            return new Events(0, 0, 0, 0, 0, 0, 0, 0);
        }
    }

    public static ObservationStatistics empty() {
        return new ObservationStatistics(Dispatch.empty(), Dispatch.empty(), Events.empty());
    }
}
